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


package io.questdb.griffin.batch;

import io.questdb.griffin.batch.agg.AggTestHooks;
import io.questdb.griffin.batch.agg.AggregateArguments;
import io.questdb.griffin.batch.agg.BatchAggregateCompiler;
import io.questdb.griffin.batch.expr.NativeExpression;
import io.questdb.griffin.batch.expr.NativeRun;
import io.questdb.griffin.batch.join.FrameReader;
import io.questdb.griffin.batch.join.FrameTable;
import io.questdb.griffin.batch.join.JoinTestHooks;
import io.questdb.griffin.batch.scan.DictionaryConjuncts;
import io.questdb.griffin.batch.scan.LateFilterRows;
import io.questdb.griffin.batch.scan.MorselSource;
import io.questdb.griffin.batch.scan.PhysicalScan;
import io.questdb.griffin.batch.scan.ReadPathPolicy;
import io.questdb.griffin.batch.scan.ScanTestHooks;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.griffin.batch.sort.BatchMerge;
import io.questdb.griffin.batch.sort.PhysicalMerge;
import io.questdb.griffin.batch.sort.SortTestHooks;
import io.questdb.griffin.batch.window.LiveViewWindowKernels;
import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableReaderSnapshot;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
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
import org.jetbrains.annotations.TestOnly;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntConsumer;
import java.util.function.LongConsumer;

/**
 * The test hooks of the batch engine of one {@link CairoEngine}, which tests set to observe the work of its generations
 * and executions or to order it: each is null, or off, until a test sets it, and the test removes it again. Code on a
 * data path, a driver's page wait, the copies of retained rows and the pending injection, reads its hook once as its
 * execution opens, so such a hook applies to the executions that open after the test set it; the rest read theirs at
 * the event. The waits of an ordered gather read theirs as the gather opens for an execution as well.
 */
public final class BatchTestHooks {
    /**
     * The stage {@link PendingInjection#beforeStep} receives before a step of a cursor's open.
     */
    public static final int OPEN_STEP = Integer.MIN_VALUE;
    private volatile @Nullable CompileObserver compileObserver;
    private volatile @Nullable IntConsumer gatherWaitObserver;
    private volatile boolean isDictionaryFilterDeclined;
    private volatile boolean isGroupMergeFusionDeclined;
    private volatile boolean isGroupPushFusionDeclined;
    private volatile boolean isIntervalTemplateDeclined;
    private volatile boolean isLaneOrderReversed;
    private volatile boolean isParallelMergeDeclined;
    private volatile boolean isRuntimeFilterAdaptiveBypassDisabled;
    private volatile boolean isSmallDataShared;
    private volatile boolean isStageRunDeclined;
    private volatile boolean isStreamedWindowSplit;
    private volatile @Nullable MergeObserver mergeObserver;
    private volatile int morselRows = TableScan.MORSEL_ROW_LIMIT;
    private volatile @Nullable Runnable nativeStepObserver;
    private volatile @Nullable Runnable pageWaitObserver;
    private volatile @Nullable PendingInjection pendingInjection;
    private volatile int plannedDrivers;
    private volatile @Nullable Runnable readAheadObserver;
    private volatile int readerBatchLimit;
    private volatile @Nullable LongConsumer retainedCopyObserver;
    private volatile @Nullable LongConsumer runtimeFilterAdaptiveBypassObserver;
    private volatile int runtimeFilterSampleBatches;
    private volatile long runtimeFilterSampleRows;
    private volatile @Nullable Runnable sharedWorkWaitObserver;
    private volatile @Nullable Runnable stopWaitObserver;
    private volatile @Nullable IntConsumer textSlotZeroCopyObserver;
    private volatile long unpartitionedWindowParallelRows;

    /**
     * Whether column {@code col} of {@code record} holds a LONG-wide value at the record's row, which
     * {@link Record#getLong} reads within its data: a test that reads a column of a batch's row as a LONG, such as the
     * row's id, checks it here, as a narrower or variable-size column would read past its values. A record of legacy's
     * holds its values as its own getters read them.
     */
    @TestOnly
    public static boolean isLongWide(Record record, int col) {
        return !(record instanceof BatchRecord batchRecord) || batchRecord.isFixedWidth(col, 3);
    }

    /**
     * Verifies {@link HeldWork} LIFO release order, reference-identity deduplication, and cleanup error folding.
     */
    @TestOnly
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
        final HeldWork prev = HeldWork.enter(held);
        try {
            HeldWork.hold(item1);
            HeldWork.hold(item2);
            HeldWork.hold(item2); // duplicate ignored by identity, preserves order
            HeldWork.hold(item3);
            if (!held.hasHeld()) {
                throw new AssertionError("expected held items");
            }
        } finally {
            HeldWork.enter(prev);
        }
        final Throwable folded = held.letGo(null);
        if (folded == null || !"cleanup-boom".equals(folded.getMessage())) {
            throw new AssertionError("expected cleanup-boom, got " + folded);
        }
        if (held.hasHeld()) {
            throw new AssertionError("expected held to be empty after letGo");
        }
        if (releasedOrder.size() != 3 || releasedOrder.getQuick(0) != 3
                || releasedOrder.getQuick(1) != 2 || releasedOrder.getQuick(2) != 1) {
            throw new AssertionError("expected LIFO order [3, 2, 1], got " + releasedOrder);
        }
    }

    /**
     * Verifies {@code MergeRanges#beforeBorder} and {@code MergeRanges#toOutputTime} across negative pre-1970, zero,
     * and positive mixed {@code TIMESTAMP} / {@code TIMESTAMP_NS} boundaries in both ASC and DESC range layouts.
     * Returns null on success or a diagnostic message on mismatch.
     */
    @TestOnly
    public static @Nullable String verifyMergeRangesNegativeMixedPrecision() {
        return SortTestHooks.verifyMergeRangesNegativeMixedPrecision();
    }

    /**
     * Exposes {@code SpliceInput#planWidth(int, boolean)} for unit tests.
     */
    @TestOnly
    public static int planSpliceWidth(int driverCount, boolean isOrdered) {
        return JoinTestHooks.planSpliceWidth(driverCount, isOrdered);
    }

    /**
     * Exposes {@code SpliceInput#planRangeRows} for unit tests.
     */
    @TestOnly
    public static long planSpliceRangeRows(
            long rowCount,
            int maxRows,
            int width,
            long rowBytes,
            long parquetRowGroupRows,
            long maxParquetFrameRows,
            boolean isOrdered,
            boolean isFixed,
            boolean hasLimit,
            long limitBytes,
            boolean hasCopiedTexts
    ) {
        return JoinTestHooks.planSpliceRangeRows(
                rowCount,
                maxRows,
                width,
                rowBytes,
                parquetRowGroupRows,
                maxParquetFrameRows,
                isOrdered,
                isFixed,
                hasLimit,
                limitBytes,
                hasCopiedTexts
        );
    }

    /**
     * Verifies that {@link ExecutionMemory#end} Phase 3 renews surviving non-operators before surviving operators even
     * when a non-operator was registered before an operator. Returns null on success or a failure message.
     */
    @TestOnly
    public static @Nullable String verifyExecutionMemoryPhase3Order() {
        final int[] sequence = new int[2];
        final int[] count = new int[1];
        final long[] operatorExcess = new long[]{-1};
        final ExecutionMemory memory = new ExecutionMemory(null);
        try {
            memory.setNext();
            memory.begin(null);
            final long blockSize = ExecutionMemory.MAX_IDLE_BYTES - 4096;
            final long[] nonOpAddr = new long[]{memory.calloc(blockSize)};
            final long[] extraAddr = new long[]{memory.calloc(blockSize)};
            // Register non-operator BEFORE operator (index 0 < index 1) so a single reverse pass would visit the
            // operator first while total bytes still exceed MAX_IDLE_BYTES.
            final ExecutionMemory.Kept nonOp = new ExecutionMemory.Kept() {
                @Override
                public void destroy() {
                    if (nonOpAddr[0] != 0) {
                        nonOpAddr[0] = memory.free(nonOpAddr[0], blockSize);
                        memory.remove(this);
                    }
                }

                @Override
                public void renew() {
                    sequence[count[0]++] = 1;
                    if (memory.getExcessBytes() > 0 && nonOpAddr[0] != 0) {
                        nonOpAddr[0] = memory.free(nonOpAddr[0], blockSize);
                    }
                }
            };
            final ExecutionMemory.Kept op = new ExecutionMemory.Kept() {
                @Override
                public void destroy() {
                    if (extraAddr[0] != 0) {
                        extraAddr[0] = memory.free(extraAddr[0], blockSize);
                        memory.remove(this);
                    }
                }

                @Override
                public int getMemoryTag() {
                    return MemoryTag.NATIVE_JOIN_MAP;
                }

                @Override
                public void renew() {
                    sequence[count[0]++] = 2;
                    operatorExcess[0] = memory.getExcessBytes();
                }
            };
            memory.add(nonOp);
            memory.add(op);
            final Throwable failure = memory.end(false, null);
            if (failure != null) {
                return "unexpected end failure: " + failure;
            }
            if (count[0] != 2 || sequence[0] != 1 || sequence[1] != 2) {
                return "expected non-operator (1) before operator (2), got count=" + count[0]
                        + " [" + sequence[0] + ", " + sequence[1] + "]";
            }
            if (operatorExcess[0] != 0) {
                return "expected operator to see 0 excess after non-operator freed excess, got " + operatorExcess[0];
            }
            return null;
        } finally {
            memory.close();
        }
    }

    /**
     * Writes the entries of the rows {@code [0, count)} of {@code values}, a buffer of STRING, VARCHAR or array values,
     * at {@code entries}, as the arguments of an aggregation hand them to its kernels, see {@link AggregateArguments}: a
     * test that calls a kernel of values of variable size directly gives it these.
     */
    @TestOnly
    public static void putEntries(ColumnBuffer values, int count, long entries) {
        AggTestHooks.putEntries(values, count, entries);
    }

    /**
     * Verifies that cross-thread {@link BufferOwner#unpin(Throwable)} detaches the unpinning thread's Resource Group
     * carrier delta before calling {@link MemoryTracker#releaseRetained()}, both while the query tracker is open and
     * when two distinct worker threads unpin after the query owner closes the tracker.
     */
    @TestOnly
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
                // Match QueryRegistry#unregister: the query thread detaches its own Resource Group carrier delta
                // before closing its tracker reference, leaving worker threads responsible for detaching on unpin.
                MemoryTracker.detachResourceMemoryCurrentThread();
                if (scenario == 1) {
                    // Close query owner reference before worker threads unpin.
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
     * Verifies that {@link SharedRows#finish} while {@code isProducing} defers {@code leaveProducer()} and
     * {@code releaseRowsOnce()} to {@code endProducing()} while stopping the producer immediately for the last reader,
     * {@link SharedInput#stop} synchronizes through {@link SharedRows#stopIfIncomplete}, and unopened guarded readers do
     * not leak {@code unfinishedReaders}.
     */
    @TestOnly
    public static void verifySharedRowsFinishWhileProducingAndStopRace(SqlExecutionContext context) throws Exception {
        // Case A: sole reader finishes while producing -> producer.stop() runs immediately; releaseRows runs once in endProducing().
        {
            final CountDownLatch inProduce = new CountDownLatch(1);
            final CountDownLatch allowProduceEnd = new CountDownLatch(1);
            final TestSharedRows rows = new TestSharedRows(() -> {
                inProduce.countDown();
                awaitLatch(allowProduceEnd, "allowProduceEnd");
            });
            final TestSharedInput r1 = new TestSharedInput(rows);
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
                if (rows.producer.stopCount.get() != 1) {
                    throw new AssertionError("expected immediate producer stop, got " + rows.producer.stopCount.get());
                }
                if (rows.releaseRowsCount.get() != 0) {
                    throw new AssertionError("releaseRows ran while isProducing was true");
                }
                allowProduceEnd.countDown();
                producerThread.join(20_000);
                rethrowIfPresent(failure.get());
                if (rows.releaseRowsCount.get() != 1) {
                    throw new AssertionError("expected releaseRows once after endProducing, got " + rows.releaseRowsCount.get());
                }
                CairoException.rethrowCleanupFailure(r1.release(null));
                if (rows.releaseRowsCount.get() != 1) {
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
            final TestSharedRows rows = new TestSharedRows(() -> {
                if (attempts.getAndIncrement() == 0) {
                    inProduce.countDown();
                    awaitLatch(r1Finished, "r1Finished");
                    throw QueryPendingException.INSTANCE;
                }
            });
            final TestSharedInput r1 = new TestSharedInput(rows);
            final TestSharedInput r2 = new TestSharedInput(rows);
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
                if (rows.producer.stopCount.get() != 0) {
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
                if (rows.releaseRowsCount.get() != 0) {
                    throw new AssertionError("rows released while r2 still reads");
                }
                // stop() after complete() must NOT prematurely release rows while r2 still reads
                r2.stop();
                if (rows.releaseRowsCount.get() != 0) {
                    throw new AssertionError("stopIfIncomplete released rows for completed reader");
                }
                r2.finishRead();
                if (rows.releaseRowsCount.get() != 1) {
                    throw new AssertionError("expected releaseRows once after r2 finished, got " + rows.releaseRowsCount.get());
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
            final TestSharedRows rows = new TestSharedRows(() -> {
            });
            final TestSharedInput r1 = new TestSharedInput(rows);
            final TestSharedInput r2 = new TestSharedInput(rows);
            final TestSharedInput r3 = new TestSharedInput(rows);
            try {
                try (BatchOpen open = new BatchOpen(context)) {
                    r1.beginOpen(open);
                    open.finish();
                }
                r1.complete();
                r1.finishRead();
                if (rows.releaseRowsCount.get() != 1) {
                    throw new AssertionError("unopened guarded readers leaked unfinishedReaders [releaseRows=" + rows.releaseRowsCount.get() + ']');
                }
                CairoException.rethrowCleanupFailure(r1.release(null));
            } finally {
                r1.close();
                r2.close();
                r3.close();
            }
        }

        // Case D: r2 waits while r1 produces; r1 completes and finishes; r2 completes and then stops
        // before finishRead() -> r2.isComplete() MUST be true and stop() must NOT free StoredRows prematurely.
        for (int iter = 0; iter < 50; iter++) {
            final CyclicBarrier barrier = new CyclicBarrier(2);
            final CountDownLatch inProduce = new CountDownLatch(1);
            final CountDownLatch allowProduceEnd = new CountDownLatch(1);
            final TestSharedRows rows = new TestSharedRows(() -> {
                inProduce.countDown();
                awaitLatch(allowProduceEnd, "allowProduceEnd caseD");
            });
            final TestSharedInput r1 = new TestSharedInput(rows);
            final TestSharedInput r2 = new TestSharedInput(rows);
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
                if (rows.releaseRowsCount.get() != 0) {
                    throw new AssertionError("rows released while r2 still reads");
                }
                r2.stop();
                if (rows.releaseRowsCount.get() != 0) {
                    throw new AssertionError("stopIfIncomplete released rows while r2 was reading [iter=" + iter + ']');
                }
                r2.finishRead();
                if (rows.releaseRowsCount.get() != 1) {
                    throw new AssertionError("expected releaseRows once after r2 finished, got " + rows.releaseRowsCount.get());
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
     * Verifies that {@link BatchDriver#stopAlone} never races with an active {@link BatchDriver#nextAlone} call,
     * skips half-opened drivers before {@code finishOpen()}, and releases all reserved decode pages once via
     * {@link BatchDriver#nextAlone}'s Dekker exit check when {@link DriverSegment#stop()} runs concurrently.
     */
    @TestOnly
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
        final SegmentRows segRows = new SegmentRows(input, stages, ChainTraits.ofOperators(new ObjList<>(), 0), new SegmentSpec(), null);
        final DriverSegment segment = new DriverSegment(engine.getConfiguration(), segRows, metadata, BatchDelivery.RESULT, false);
        final MemoryTracker prevTracker = context.getMemoryTracker();
        context.setMemoryTracker(limitedTracker);
        try {
            // Half-opened driver: source.beginOpen throws before finishOpen runs, while openDriverCount == 1
            // and pageAccount is already registered -> segment.stop() / stopAlone() must skip forgetPages().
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
                // Concurrent stop() while nextAlone() is running must NOT call forgetPages() concurrently.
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
            if (driver0.getPageAccount().getBytes() != 0 || limitedTracker.getBudget().getDecodePageBytes() != 0) {
                throw new AssertionError("decode pages leaked after concurrent stopAlone [driver="
                        + driver0.getPageAccount().getBytes()
                        + ", budget=" + limitedTracker.getBudget().getDecodePageBytes() + ']');
            }
            CairoException.rethrowCleanupFailure(segment.release(null));
        } finally {
            context.setMemoryTracker(prevTracker);
            segment.close();
        }
    }

    /**
     * Verifies that {@link RuntimeFilter#markEmpty()} and {@link RuntimeFilter#markBypassedIfUnbuilt} do not overwrite
     * terminal states ({@code STATE_EMPTY}, {@code STATE_BYPASSED} with {@code CYCLE}).
     */
    @TestOnly
    public static void verifyRuntimeFilterTerminalGuards() {
        JoinTestHooks.verifyRuntimeFilterTerminalGuards();
    }

    /**
     * Verifies that when a {@link SharedRows} producer suspends on {@link WaitWalFunction} under a stopped outer
     * segment's supplemental cancellation signal, yielding the producer closes the saved wait via {@link HeldWork}
     * so a surviving reader resumes cleanly without throwing a spurious {@code CairoException.queryCancelled()}.
     */
    @TestOnly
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

        final TestSharedRows rows = new TestSharedRows(waitWal::getBool);
        final TestSharedInput r1 = new TestSharedInput(rows);
        final TestSharedInput r2 = new TestSharedInput(rows);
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

            // Reader 1 suspends inside WaitWalFunction under Segment A's supplemental stop signal.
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

            // Segment A stops (cancelling its supplemental stop signal) and r1 yields the producer.
            segmentAStop.cancel();
            captured.set(null);
            r1.stop();

            // Reader 2 resumes under a non-cancelled context: must suspend cleanly (not throw queryCancelled).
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

            // Drain WAL and verify r2 completes without error.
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
     * Verifies that two {@code SpliceInput.SingleDriverStream} sides sharing the same {@code SpliceInput} budget
     * owner do not see each other via {@link QueryBudget#hasOtherDecodeDrivers(Object)}.
     */
    @TestOnly
    public static void verifySpliceSingleDriverBudgetGroup(MemoryTracker tracker) {
        JoinTestHooks.verifySpliceSingleDriverBudgetGroup(tracker);
    }

    /**
     * Verifies that {@link SharedRows#beginProducing} waits while {@code isLettingGo} is true instead of returning
     * {@code BEGIN_COMPLETE} prematurely while nested held resources are still releasing outside the monitor.
     */
    @TestOnly
    public static void verifySharedRowsLettingGoWaits(SqlExecutionContext context) throws Exception {
        final CountDownLatch inLetGo = new CountDownLatch(1);
        final CountDownLatch allowLetGo = new CountDownLatch(1);
        final TestSharedRows rows = new TestSharedRows(() -> HeldWork.hold(failure -> {
            inLetGo.countDown();
            awaitLatch(allowLetGo, "allowLetGo");
            return failure;
        }));
        final TestSharedInput r1 = new TestSharedInput(rows);
        final TestSharedInput r2 = new TestSharedInput(rows);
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
     * Verifies that {@link OrderedGather#release} and {@link ReadyGather#release} wait for a concurrent
     * {@link SegmentDelivery#stop} drainer to finish returning leases outside the monitor so no lease is still being
     * returned after {@code release()} returns.
     */
    @TestOnly
    public static void verifyGatherConcurrentStopAndReleaseDrain(CairoEngine engine, SqlExecutionContext context) throws Exception {
        for (boolean ordered : new boolean[]{true, false}) {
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
            final SegmentRows segRows = new SegmentRows(emptyInput, stages, ChainTraits.ofOperators(new ObjList<>(), 0), new SegmentSpec(), null);
            final DriverSegment segment = new DriverSegment(engine.getConfiguration(), segRows, metadata, BatchDelivery.RESULT, false);
            final MorselScheduler scheduler = new MorselScheduler();
            final SegmentDelivery gather = ordered
                    ? new OrderedGather(scheduler, false, 2, 8, engine.getConfiguration().getNanosecondClock())
                    : new ReadyGather(scheduler, true, 2);
            final BatchLease lease = new BatchLease(segment.getDriverForTesting(0), 1);
            try {
                try (BatchOpen open = new BatchOpen(context)) {
                    segment.beginOpen(open);
                    open.finish();
                }
                if (ordered) {
                    ((OrderedGather) gather).reset(null, null);
                } else {
                    ((ReadyGather) gather).open(null, 2, null);
                }
                scheduler.reset(gather, segRows);
                final CountDownLatch inDrain = new CountDownLatch(1);
                final CountDownLatch allowDrain = new CountDownLatch(1);
                final AtomicInteger freeCount = new AtomicInteger();
                final BufferOwner blockingOwner = new BufferOwner() {
                    @Override
                    public long getCapacity() {
                        return 64;
                    }

                    @Override
                    public @Nullable Throwable free(@Nullable Throwable failure) {
                        freeCount.incrementAndGet();
                        inDrain.countDown();
                        awaitLatch(allowDrain, "allowDrain ordered=" + ordered);
                        return failure;
                    }

                    @Override
                    public @Nullable MemoryTracker getMemoryTracker() {
                        return null;
                    }
                };
                blockingOwner.acquire();
                lease.setOrdinal(0);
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
                final AtomicBoolean releaseReturned = new AtomicBoolean();
                final Thread t1 = new Thread(() -> {
                    try {
                        gather.stop();
                    } catch (Throwable th) {
                        t1Err.compareAndSet(null, th);
                    }
                }, "gather-stop-" + ordered);
                final Thread t2 = new Thread(() -> {
                    try {
                        CairoException.rethrowCleanupFailure(gather.release(null));
                        releaseReturned.set(true);
                    } catch (Throwable th) {
                        t2Err.compareAndSet(null, th);
                    }
                }, "gather-release-" + ordered);
                t1.start();
                awaitLatch(inDrain, "inDrain ordered=" + ordered);
                t2.start();
                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (t2.getState() != Thread.State.WAITING && System.nanoTime() < deadline) {
                    Thread.onSpinWait();
                }
                if (releaseReturned.get()) {
                    throw new AssertionError("gather.release() returned before concurrent stop() drain completed [ordered=" + ordered + ']');
                }
                allowDrain.countDown();
                t1.join(20_000);
                t2.join(20_000);
                rethrowIfPresent(t1Err.get());
                rethrowIfPresent(t2Err.get());
                if (!releaseReturned.get()) {
                    throw new AssertionError("gather.release() did not complete [ordered=" + ordered + ']');
                }
                if (freeCount.get() != 1) {
                    throw new AssertionError("expected owner freed exactly once, got " + freeCount.get());
                }
                final BatchLease back = segment.getDriverForTesting(0).takeFreeLeaseForTesting();
                if (back != lease) {
                    throw new AssertionError("expected lease returned to driver 0 [ordered=" + ordered + ']');
                }
                CairoException.rethrowCleanupFailure(segment.release(null));
            } finally {
                lease.close();
                segment.close();
            }
        }
    }

    /**
     * Verifies that when thread T1 decrements {@code SnapshotPages} references to 0 and pauses inside
     * {@code free()} before releasing the snapshot, thread T2 calling {@code MorselReaderBase#openReader} observes
     * {@code isReusable() == false} and allocates a fresh {@code SnapshotPages} without UAF, leak, or assert failure.
     */
    @TestOnly
    public static void verifySnapshotPagesCrossThreadReuseRace(
            RecordCursorFactory factory1,
            RecordCursorFactory factory2,
            SqlExecutionContext context
    ) throws Exception {
        try (
                RecordCursor c1 = factory1.getCursor(context);
                RecordCursor c2 = factory2.getCursor(context)
        ) {
            final BatchRecordCursorFactory bf1 = (BatchRecordCursorFactory) factory1.getBaseFactory();
            final BatchRecordCursorFactory bf2 = (BatchRecordCursorFactory) factory2.getBaseFactory();
            final TableReaderSnapshot snap1 = bf1.firstExecution.getPipeline().getFrameScan().getSnapshot();
            final TableReaderSnapshot snap2 = bf2.firstExecution.getPipeline().getFrameScan().getSnapshot();
            if (snap1 == null || snap2 == null) {
                throw new AssertionError("expected non-null TableReaderSnapshots");
            }
            ScanTestHooks.verifySnapshotPagesCrossThreadReuseRace(snap1, snap2);
        }
    }

    /**
     * Verifies that throwing {@code clear()} inside {@link BufferPool.LocalCache} never orphans
     * allocations, oversized columns bypass local caching, and OOM during {@link BufferPool#takeColumn} /
     * {@link BufferPool#takeMapping} spent reopen returns allocations to {@code shelf.spent} rather than
     * {@code shelf.free}.
     */
    @TestOnly
    public static void verifyBufferPoolLocalCacheAndSpentReopenFaults() {
        final BufferPool pool = new BufferPool();
        final BufferPool.LocalCache cache = new BufferPool.LocalCache();
        try {
            pool.open((MemoryTracker) null);
            cache.open(null);

            final NativeOutputs outputs = pool.takeOutputs(NativeOutputs.Kind.VALUES);
            final BufferOwner throwingSource = new BufferOwner() {
                @Override
                public long getCapacity() {
                    return 64;
                }

                @Override
                public @Nullable Throwable free(@Nullable Throwable failure) {
                    throw new RuntimeException("injected LocalCache clear failure");
                }

                @Override
                public @Nullable MemoryTracker getMemoryTracker() {
                    return null;
                }
            };
            throwingSource.acquire();
            outputs.setSource(throwingSource);
            outputs.allocation.retain();
            CairoException.rethrowCleanupFailure(outputs.allocation.release(null));
            CairoException.rethrowCleanupFailure(throwingSource.release(null));

            final Throwable err = cache.releaseOutputs(outputs.allocation, null);
            if (err == null || !err.getMessage().contains("injected LocalCache clear failure")) {
                throw new AssertionError("expected injected LocalCache clear failure, got " + err);
            }
            // Oversized column (> 1 MiB) must bypass LocalCache and return directly to BufferPool
            final ColumnBuffer big = pool.takeColumn(ColumnType.LONG, 200_000);
            for (int i = 0; i < 200_000; i++) {
                big.appendLong(i);
            }
            CairoException.rethrowCleanupFailure(cache.releaseColumn(big.allocation, null));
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
                final ColumnBuffer col = pool.takeColumn(ColumnType.LONG, 2048);
                final BatchMapping map = pool.takeMapping(2048);
                CairoException.rethrowCleanupFailure(col.allocation.release(null));
                CairoException.rethrowCleanupFailure(map.allocation.release(null));
                CairoException.rethrowCleanupFailure(pool.release(null));

                pool.open(tiny);
                // 1) Spent BatchMapping reopen throws OOM in setCapacity(rows) and must return to shelf.spent, NOT shelf.free!
                boolean mapOom = false;
                try {
                    pool.takeMapping(2048);
                } catch (CairoException e) {
                    mapOom = e.isOutOfMemory();
                }
                if (!mapOom) {
                    throw new AssertionError("expected OOM on spent BatchMapping reopen");
                }
                // 2) Failed reopen on a spent ColumnAllocation (via markFailedReopen) must likewise return to shelf.spent,
                // NOT shelf.free, and an OOM while growing a reopened column must clean up cleanly with zero leaks.
                final ColumnBuffer reopenedTiny = pool.takeColumn(ColumnType.LONG, 2048);
                boolean colOom = false;
                try {
                    reopenedTiny.appendLong(1L);
                } catch (CairoException e) {
                    colOom = e.isOutOfMemory();
                }
                if (!colOom) {
                    throw new AssertionError("expected OOM growing reopened ColumnBuffer under tiny tracker");
                }
                reopenedTiny.allocation.markFailedReopen();
                CairoException.rethrowCleanupFailure(reopenedTiny.allocation.release(null));
                // Verify a subsequent take under tiny still attempts spent reopen for mapping (proving it landed on spent, not free)
                boolean secondMapOom = false;
                try {
                    pool.takeMapping(2048);
                } catch (CairoException e) {
                    secondMapOom = e.isOutOfMemory();
                }
                if (!secondMapOom) {
                    throw new AssertionError("failed-reopen BatchMapping was recycled onto shelf.free instead of shelf.spent");
                }
                CairoException.rethrowCleanupFailure(pool.release(null));
                pool.open(generous);
                final ColumnBuffer reopenedCol = pool.takeColumn(ColumnType.LONG, 2048);
                final BatchMapping reopenedMap = pool.takeMapping(2048);
                if (reopenedCol.getMemoryTracker() != generous) {
                    throw new AssertionError("reopened column bound to wrong MemoryTracker");
                }
                if (reopenedMap.getCapacity() < 2048) {
                    throw new AssertionError("reopened mapping has insufficient capacity: " + reopenedMap.getCapacity());
                }
                reopenedCol.appendLong(42L);
                CairoException.rethrowCleanupFailure(reopenedCol.allocation.release(null));
                CairoException.rethrowCleanupFailure(reopenedMap.allocation.release(null));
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
     * Verifies that {@code BatchRounds#execute} stops early on any {@code end != Integer.MAX_VALUE}
     * (including non-zero row tokens past {@code 2^32}), and {@code BatchRounds#finish} opens parts lazily
     * instead of calling {@code reader.begin(part + 1)} before returning the current batch.
     */
    @TestOnly
    public static void verifyBatchRoundsEarlyEndAndLazyPart(SqlExecutionContext context) throws Exception {
        AggTestHooks.verifyBatchRoundsEarlyEndAndLazyPart(context);
    }

    /**
     * Verifies that a 1-driver {@code BuildSide.SMALLER} join instantiates {@code SerialJoinSides}
     * directly without any {@link FanOutInput} or {@code JoinSides} segment wrapping.
     */
    @TestOnly
    public static void assertSerialJoinSidesWithoutFanOut(RecordCursorFactory factory) {
        final BatchRecordCursorFactory batchFactory = (BatchRecordCursorFactory) factory.getBaseFactory();
        final BatchPipeline root = batchFactory.firstExecution.getPipeline();
        final AtomicBoolean foundSerialSides = new AtomicBoolean();
        walkSourceForSerialJoinSides(root, foundSerialSides);
        if (!foundSerialSides.get()) {
            throw new AssertionError("expected SerialJoinSides in 1-driver BuildSide.SMALLER plan");
        }
    }

    private static void walkSourceForSerialJoinSides(BatchSource source, AtomicBoolean foundSerialSides) {
        if (source instanceof BatchPipeline pipeline) {
            walkSourceForSerialJoinSides(pipeline.source, foundSerialSides);
        } else if (source instanceof DriverSegment segment) {
            final SegmentInput input = segment.getSegmentRowsForTesting().getInput();
            if (input instanceof FanOutInput) {
                throw new AssertionError("unexpected FanOutInput in 1-driver BuildSide.SMALLER plan");
            }
            if (JoinTestHooks.isJoinSidesInput(input)) {
                throw new AssertionError("unexpected JoinSides in 1-driver BuildSide.SMALLER plan");
            }
        } else if (JoinTestHooks.isSerialJoinSidesSource(source)) {
            foundSerialSides.set(true);
        }
    }

    /**
     * Verifies that {@link GuardedSource} returns {@code null} from {@code getFrameScan()},
     * {@code SCAN_DIRECTION_OTHER} when branches disagree on direction (or shared direction when they agree), and
     * conservative {@code filtered && unfiltered} from {@code retainsNativePages()} before open.
     */
    @TestOnly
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
        final GuardedSource mixed = new GuardedSource(fwdRetaining, bwdNonRetaining, null, false);
        if (mixed.getFrameScan() != null) {
            throw new AssertionError("GuardedSource.getFrameScan() must return null");
        }
        if (mixed.getScanDirection() != RecordCursorFactory.SCAN_DIRECTION_OTHER) {
            throw new AssertionError("expected SCAN_DIRECTION_OTHER for disagreeing branches, got " + mixed.getScanDirection());
        }
        if (mixed.retainsNativePages()) {
            throw new AssertionError("expected conservative retainsNativePages() == false before open");
        }
        final GuardedSource same = new GuardedSource(fwdRetaining, fwdRetaining, null, false);
        if (same.getScanDirection() != RecordCursorFactory.SCAN_DIRECTION_FORWARD) {
            throw new AssertionError("expected SCAN_DIRECTION_FORWARD for matching branches, got " + same.getScanDirection());
        }
        if (!same.retainsNativePages()) {
            throw new AssertionError("expected retainsNativePages() == true when both branches retain");
        }
    }

    /**
     * Verifies that {@link BatchExecution.RowView#resumeOpen} closes {@code reusableOpen} on completion.
     */
    @TestOnly
    public static void assertReusableOpenClosed(RecordCursorFactory factory) {
        final BatchRecordCursorFactory batchFactory = (BatchRecordCursorFactory) factory.getBaseFactory();
        if (!batchFactory.firstExecution.getReusableOpenForTesting().isClosedForTesting()) {
            throw new AssertionError("BatchExecution.reusableOpen was not closed after resumeOpen() completed");
        }
    }

    /**
     * Verifies that {@link MorselScheduler#openPhases} and {@link MorselScheduler#stop} never widen {@code end}
     * past {@code fail()} or {@code endInput(int)}, and {@code claimWaiters} / {@code windowWaiters} wake on
     * {@code endInput()}, {@code fail()}, and phase exhaustion.
     */
    @TestOnly
    public static void verifyMorselSchedulerMonotonicityAndWakeups(CairoEngine engine, SqlExecutionContext context) throws Exception {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        final CountDownLatch inClaim = new CountDownLatch(1);
        final CountDownLatch releaseClaim = new CountDownLatch(1);
        final AtomicBoolean blockClaim = new AtomicBoolean();
        final AtomicBoolean failOnNextClaim = new AtomicBoolean();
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
                        if (blockClaim.compareAndSet(true, false)) {
                            inClaim.countDown();
                            awaitLatch(releaseClaim, "releaseClaim");
                        }
                        if (failOnNextClaim.get()) {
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
        final SegmentRows segRows = new SegmentRows(input, stages, ChainTraits.ofOperators(new ObjList<>(), 0), new SegmentSpec(), null);
        final DriverSegment segment = new DriverSegment(engine.getConfiguration(), segRows, metadata, BatchDelivery.RESULT, false);
        final ObjList<BatchDriver> wakeups = new ObjList<>();
        try {
            try (BatchOpen open = new BatchOpen(context)) {
                segment.beginOpen(open);
                open.finish();
            }
            // Drive MorselScheduler directly without launching background fiber tasks on wakeIfParked().
            segment.unbind();
            final MorselScheduler scheduler = segment.scheduler();
            final ReadyGather delivery = new ReadyGather(scheduler, false, 2);
            final BatchDriver d0 = segment.getDriver(0);
            final BatchDriver d1 = segment.getDriver(1);
            d0.renewTask();
            d1.renewTask();

            // C7a: fail() shrinks end to ordinal+1; openPhases() and stop() must never widen end back to next.
            remainingMorsels.set(4);
            scheduler.reset(delivery, segRows);
            scheduler.openPhases(1, wakeups);
            wakeups.clear();
            final int m0 = scheduler.claim(d0, 2048);
            final int m1 = scheduler.claim(d0, 2048);
            final int m2 = scheduler.claim(d0, 2048);
            if (m0 != 0 || m1 != 1 || m2 != 2) {
                throw new AssertionError("unexpected morsels: " + m0 + ',' + m1 + ',' + m2);
            }
            scheduler.fail(1, new RuntimeException("morsel-1-error"));
            if (scheduler.end() != 2) {
                throw new AssertionError("expected end=2 after fail(1), got " + scheduler.end());
            }
            scheduler.openPhases(scheduler.getPhase(), wakeups);
            if (scheduler.end() != 2) {
                throw new AssertionError("openPhases widened end past fail(): " + scheduler.end());
            }
            scheduler.stop();
            if (scheduler.end() != 2) {
                throw new AssertionError("stop() widened end past fail(): " + scheduler.end());
            }

            // C7b: endInput(1) shrinks end to 1; openPhases() must never widen end back to next=3.
            remainingMorsels.set(4);
            scheduler.reset(delivery, segRows);
            scheduler.openPhases(1, wakeups);
            wakeups.clear();
            scheduler.claim(d0, 2048);
            scheduler.claim(d0, 2048);
            scheduler.claim(d0, 2048);
            scheduler.endInput(1);
            if (scheduler.end() != 1) {
                throw new AssertionError("expected end=1 after endInput(1), got " + scheduler.end());
            }
            scheduler.openPhases(scheduler.getPhase(), wakeups);
            if (scheduler.end() != 1 || scheduler.needsMorsel(1)) {
                throw new AssertionError("openPhases widened end past endInput(1): " + scheduler.end());
            }

            // Verify claimWaiters park while d0 holds claim and wake when d0 exhausts phase or endInput() runs.
            remainingMorsels.set(0);
            failOnNextClaim.set(true);
            blockClaim.set(true);
            scheduler.reset(delivery, segRows);
            scheduler.openPhases(1, wakeups);
            wakeups.clear();
            d0.renewTask();
            d1.renewTask();
            // Put d1 task into RUNNING so park() transitions it to IDLE.
            d1.getTask().wakeIfParked();
            final AtomicInteger d1Outcome = new AtomicInteger(Integer.MIN_VALUE);
            final AtomicReference<Throwable> tErr = new AtomicReference<>();
            final Thread holder = new Thread(() -> {
                try {
                    scheduler.claim(d0, 2048);
                } catch (Throwable th) {
                    tErr.compareAndSet(null, th);
                }
            }, "scheduler-claim-holder");
            final Thread waiter = new Thread(() -> {
                try {
                    awaitLatch(inClaim, "inClaim");
                    d1Outcome.set(scheduler.claim(d1, 2048));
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
            if (d1Outcome.get() != MorselScheduler.WAIT) {
                releaseClaim.countDown();
                throw new AssertionError("expected d1 to park with WAIT, got " + d1Outcome.get());
            }
            if (d1.getTask().isBusy()) {
                releaseClaim.countDown();
                throw new AssertionError("expected d1 task to be IDLE while parked");
            }
            // End input while d0 holds claim, then release d0 -> d1 must be woken!
            scheduler.endInput();
            releaseClaim.countDown();
            holder.join(20_000);
            rethrowIfPresent(tErr.get());
            if (!d1.getTask().isBusy()) {
                throw new AssertionError("claimWaiter d1 was not woken on exhaustion/endInput");
            }
            if (scheduler.claim(d1, 2048) != MorselScheduler.EXHAUSTED) {
                throw new AssertionError("expected EXHAUSTED after wakeup");
            }
            CairoException.rethrowCleanupFailure(segment.release(null));
        } finally {
            segment.close();
        }
    }

    /**
     * Verifies that {@link MorselScheduler#complete(int, ObjList)} drains {@code claimWaiters} when empty-head
     * retirement unblocks the claim window while {@code !isClaiming}, and that {@code claimOnce()} wakes a waiting
     * claimer across {@code PHASE_ENDED} onto an open next phase.
     */
    @TestOnly
    public static void verifyMorselSchedulerCompleteAndPhaseEndedClaimWakeups(CairoEngine engine, SqlExecutionContext context) throws Exception {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        final AtomicReference<CountDownLatch> inClaimRef = new AtomicReference<>();
        final AtomicReference<CountDownLatch> releaseClaimRef = new AtomicReference<>();
        final AtomicReference<CountDownLatch> inPhase1Ref = new AtomicReference<>();
        final AtomicReference<CountDownLatch> releasePhase1Ref = new AtomicReference<>();
        final AtomicBoolean blockClaim = new AtomicBoolean();
        final AtomicBoolean blockPhase1 = new AtomicBoolean();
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
                        if (blockClaim.compareAndSet(true, false)) {
                            inClaimRef.get().countDown();
                            awaitLatch(releaseClaimRef.get(), "releaseClaim");
                        }
                        if (phase == 0) {
                            return phase0Morsels.getAndDecrement() > 0;
                        }
                        if (phase == 1 && blockPhase1.compareAndSet(true, false)) {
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
        final SegmentRows segRows = new SegmentRows(input, stages, ChainTraits.ofOperators(new ObjList<>(), 0), new SegmentSpec(), null);
        final DriverSegment segment = new DriverSegment(engine.getConfiguration(), segRows, metadata, BatchDelivery.RESULT, false);
        final ObjList<BatchDriver> wakeups = new ObjList<>();
        try {
            try (BatchOpen open = new BatchOpen(context)) {
                segment.beginOpen(open);
                open.finish();
            }
            // Drive MorselScheduler directly without launching background fiber tasks on wakeIfParked().
            segment.unbind();
            final MorselScheduler scheduler = segment.scheduler();
            final SegmentDelivery windowOneDelivery = new SegmentDelivery.Headless(scheduler, false) {
                @Override
                public int claimWindow() {
                    return 1;
                }

                @Override
                public int getBatchWriterCount() {
                    return 2;
                }

                @Override
                public boolean isArrivalFailure() {
                    return false;
                }

                @Override
                public boolean isEnded() {
                    return false;
                }

                @Override
                public int publish(BatchLease lease) {
                    return PUBLISH_ACCEPTED;
                }

                @Override
                public @Nullable Throwable release(@Nullable Throwable failure) {
                    return failure;
                }

                @Override
                public void stop() {
                }

                @Override
                public @Nullable BatchLease take(ObjList<BatchDriver> w) {
                    return null;
                }
            };
            final BatchDriver d0 = segment.getDriver(0);
            final BatchDriver d1 = segment.getDriver(1);

            // Case 1: complete(consumed, wakeups) must drain claimWaiters stranded when window filled during claim.
            {
                final CountDownLatch inClaim = new CountDownLatch(1);
                final CountDownLatch releaseClaim = new CountDownLatch(1);
                inClaimRef.set(inClaim);
                releaseClaimRef.set(releaseClaim);
                phase0Morsels.set(2);
                phase1Morsels.set(0);
                blockClaim.set(true);
                scheduler.reset(windowOneDelivery, segRows);
                scheduler.openPhases(2, wakeups);
                wakeups.clear();
                d0.renewTask();
                d1.renewTask();
                d1.getTask().wakeIfParked();
                final AtomicInteger d0Outcome = new AtomicInteger(Integer.MIN_VALUE);
                final AtomicInteger d1Outcome = new AtomicInteger(Integer.MIN_VALUE);
                final AtomicReference<Throwable> tErr = new AtomicReference<>();
                final Thread holder = new Thread(() -> {
                    try {
                        d0Outcome.set(scheduler.claim(d0, 2048));
                    } catch (Throwable th) {
                        tErr.compareAndSet(null, th);
                    }
                }, "scheduler-complete-holder");
                final Thread waiter = new Thread(() -> {
                    try {
                        awaitLatch(inClaim, "inClaim");
                        d1Outcome.set(scheduler.claim(d1, 2048));
                    } catch (Throwable th) {
                        tErr.compareAndSet(null, th);
                    }
                }, "scheduler-complete-waiter");
                holder.start();
                waiter.start();
                waiter.join(20_000);
                if (waiter.isAlive() || d1Outcome.get() != MorselScheduler.WAIT || d1.getTask().isBusy()) {
                    releaseClaim.countDown();
                    throw new AssertionError("expected d1 parked in claimWaiters [outcome=" + d1Outcome.get() + ", busy=" + d1.getTask().isBusy() + ']');
                }
                releaseClaim.countDown();
                holder.join(20_000);
                rethrowIfPresent(tErr.get());
                if (d0Outcome.get() != 0) {
                    throw new AssertionError("expected d0 to claim ordinal 0, got " + d0Outcome.get());
                }
                // Window=1 is now full (next=1, consumed=0), so takeClaimWaiter() could not wake d1 yet.
                if (d1.getTask().isBusy()) {
                    throw new AssertionError("expected d1 still parked while window is full");
                }
                wakeups.clear();
                scheduler.complete(1, wakeups);
                if (wakeups.size() != 1 || wakeups.getQuick(0) != d1) {
                    throw new AssertionError("expected complete(1, wakeups) to drain claimWaiter d1, got size=" + wakeups.size());
                }
                d1.wakeIfParked();
                if (!d1.getTask().isBusy() || scheduler.claim(d1, 2048) != 1) {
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
                blockClaim.set(true);
                blockPhase1.set(true);
                final ReadyGather openWindowDelivery = new ReadyGather(scheduler, false, 2);
                scheduler.reset(openWindowDelivery, segRows);
                scheduler.openPhases(2, wakeups);
                wakeups.clear();
                d0.renewTask();
                d1.renewTask();
                d1.getTask().wakeIfParked();
                final AtomicInteger d0Outcome = new AtomicInteger(Integer.MIN_VALUE);
                final AtomicInteger d1Outcome = new AtomicInteger(Integer.MIN_VALUE);
                final AtomicReference<Throwable> tErr = new AtomicReference<>();
                final Thread holder = new Thread(() -> {
                    try {
                        d0Outcome.set(scheduler.claim(d0, 2048));
                    } catch (Throwable th) {
                        tErr.compareAndSet(null, th);
                    }
                }, "scheduler-phase-ended-holder");
                final Thread waiter = new Thread(() -> {
                    try {
                        awaitLatch(inClaim, "inClaim");
                        d1Outcome.set(scheduler.claim(d1, 2048));
                    } catch (Throwable th) {
                        tErr.compareAndSet(null, th);
                    }
                }, "scheduler-phase-ended-waiter");
                holder.start();
                waiter.start();
                waiter.join(20_000);
                if (waiter.isAlive() || d1Outcome.get() != MorselScheduler.WAIT || d1.getTask().isBusy()) {
                    releaseClaim.countDown();
                    releasePhase1.countDown();
                    throw new AssertionError("expected d1 parked in claimWaiters [outcome=" + d1Outcome.get() + ", busy=" + d1.getTask().isBusy() + ']');
                }
                releaseClaim.countDown();
                // Wait until d0 has crossed PHASE_ENDED and entered phase 1's claim, proving PHASE_ENDED itself woke d1.
                awaitLatch(inPhase1, "inPhase1");
                final boolean isWokenBeforePhase1Claim = d1.getTask().isBusy();
                releasePhase1.countDown();
                holder.join(20_000);
                rethrowIfPresent(tErr.get());
                if (!isWokenBeforePhase1Claim) {
                    throw new AssertionError("expected claimWaiter d1 to be woken on PHASE_ENDED before phase 1 claim completed");
                }
                if (d0Outcome.get() != 0) {
                    throw new AssertionError("expected d0 to cross PHASE_ENDED and claim ordinal 0, got " + d0Outcome.get());
                }
                if (scheduler.claim(d1, 2048) != 1) {
                    throw new AssertionError("expected woken d1 to claim ordinal 1 in phase 1");
                }
            }
            CairoException.rethrowCleanupFailure(segment.release(null));
        } finally {
            segment.close();
        }
    }

    /**
     * Verifies that {@link ExecutionMemory#end(boolean, Throwable)} ({@code leavePinned}) folds exceptions thrown by
     * {@code Kept.destroy()} or {@code Kept.leave()}, continues cleaning up remaining objects, always releases the
     * {@code PinnedMemory}, and does not double-destroy on {@link ExecutionMemory#close()}.
     */
    @TestOnly
    public static void verifyExecutionMemoryLeavePinnedFaults() {
        // Case 1: destroy() throws for one Kept; remaining Kept destroys, pinned Kept receives PinnedMemory, close() is safe.
        {
            final ExecutionMemory memory = new ExecutionMemory(null);
            final AtomicInteger destroyed0 = new AtomicInteger();
            final AtomicInteger destroyed1 = new AtomicInteger();
            final AtomicReference<ExecutionMemory.PinnedMemory> pinnedRef = new AtomicReference<>();
            try {
                memory.setNext();
                memory.begin(null);
                final long[] addr0 = new long[]{memory.calloc(4096)};
                final long[] addr1 = new long[]{memory.calloc(4096)};
                final ExecutionMemory.Kept kept0 = new ExecutionMemory.Kept() {
                    @Override
                    public void destroy() {
                        destroyed0.incrementAndGet();
                        if (addr0[0] != 0) {
                            addr0[0] = memory.free(addr0[0], 4096);
                            memory.remove(this);
                        }
                    }

                    @Override
                    public void renew() {
                    }
                };
                final ExecutionMemory.Kept kept1 = new ExecutionMemory.Kept() {
                    @Override
                    public void destroy() {
                        destroyed1.incrementAndGet();
                        if (addr1[0] != 0) {
                            addr1[0] = memory.free(addr1[0], 4096);
                        }
                        // Deliberately throw before calling memory.remove(this)
                        throw new RuntimeException("injected destroy fault");
                    }

                    @Override
                    public void renew() {
                    }
                };
                final ExecutionMemory.Kept kept2 = new ExecutionMemory.Kept() {
                    @Override
                    public void destroy() {
                        memory.remove(this);
                    }

                    @Override
                    public boolean isPinned() {
                        return true;
                    }

                    @Override
                    public boolean leave(ExecutionMemory.PinnedMemory pinned) {
                        pinned.retain();
                        pinnedRef.set(pinned);
                        return true;
                    }

                    @Override
                    public void renew() {
                    }
                };
                memory.add(kept0);
                memory.add(kept1);
                memory.add(kept2);
                final Throwable failure = memory.end(true, null);
                if (failure == null || !failure.getMessage().contains("injected destroy fault")) {
                    throw new AssertionError("expected injected destroy fault, got " + failure);
                }
                if (destroyed0.get() != 1 || destroyed1.get() != 1) {
                    throw new AssertionError("unexpected destroy counts: " + destroyed0.get() + ", " + destroyed1.get());
                }
                if (pinnedRef.get() == null) {
                    throw new AssertionError("expected pinned object to receive PinnedMemory");
                }
                pinnedRef.get().release();
            } finally {
                memory.close();
            }
            if (destroyed1.get() != 1) {
                throw new AssertionError("ExecutionMemory.close() double-destroyed failed Kept: " + destroyed1.get());
            }
        }

        // Case 2: leave() itself throws; other Kept still destroys and pinned.release() still runs in finally.
        {
            final ExecutionMemory memory = new ExecutionMemory(null);
            final AtomicInteger destroyed0 = new AtomicInteger();
            try {
                memory.setNext();
                memory.begin(null);
                final long[] addr0 = new long[]{memory.calloc(4096)};
                final ExecutionMemory.Kept kept0 = new ExecutionMemory.Kept() {
                    @Override
                    public void destroy() {
                        destroyed0.incrementAndGet();
                        if (addr0[0] != 0) {
                            addr0[0] = memory.free(addr0[0], 4096);
                            memory.remove(this);
                        }
                    }

                    @Override
                    public void renew() {
                    }
                };
                final ExecutionMemory.Kept faultyLeave = new ExecutionMemory.Kept() {
                    @Override
                    public void destroy() {
                        memory.remove(this);
                    }

                    @Override
                    public boolean isPinned() {
                        return true;
                    }

                    @Override
                    public boolean leave(ExecutionMemory.PinnedMemory pinned) {
                        throw new RuntimeException("injected leave fault");
                    }

                    @Override
                    public void renew() {
                    }
                };
                memory.add(kept0);
                memory.add(faultyLeave);
                final Throwable failure = memory.end(true, null);
                if (failure == null || !failure.getMessage().contains("injected leave fault")) {
                    throw new AssertionError("expected injected leave fault, got " + failure);
                }
                if (destroyed0.get() != 1) {
                    throw new AssertionError("expected kept0 destroy after leave fault, got " + destroyed0.get());
                }
            } finally {
                memory.close();
            }
        }
    }

    /**
     * Verifies that {@link BatchOpen#resume(TaskWait.Sink)} closes the captured {@link TaskWait} when
     * {@code sink.accept(wait)} throws so no wait registration leaks.
     */
    @TestOnly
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
            boolean threw = false;
            try {
                open.resume(w -> {
                    throw new IllegalStateException("injected sink fault");
                });
            } catch (IllegalStateException e) {
                if (!"injected sink fault".equals(e.getMessage())) {
                    throw e;
                }
                threw = true;
            }
            if (!threw) {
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
     * Verifies that when {@link BatchDriver} throws out of {@code letGoOfPagesFor()} (via {@code forgetPages()}) during
     * {@code QueryPendingException} handling, {@code BatchDriver.Task.run()} closes the captured {@link TaskWait},
     * releases decode page reservations, transitions the task to {@code DONE}, and propagates the failure without hanging.
     */
    @TestOnly
    public static void verifyBatchDriverLetGoOfPagesFault(CairoEngine engine, SqlExecutionContext context) throws Exception {
        for (boolean alwaysFailForget : new boolean[]{false, true}) {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            final AtomicInteger waitCloseCount = new AtomicInteger();
            final AtomicBoolean failForget = new AtomicBoolean(true);
            final AtomicBoolean claimedOnce = new AtomicBoolean();
            final SegmentInput input = new SegmentInput() {
                @Override
                public void beginOpen(BatchOpen open) {
                    claimedOnce.set(false);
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
                            return phase == 0 && claimedOnce.compareAndSet(false, true);
                        }

                        @Override
                        public void close() {
                        }

                        @Override
                        public void forgetPages() {
                            if (alwaysFailForget || failForget.compareAndSet(true, false)) {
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
            final SegmentRows segRows = new SegmentRows(input, stages, ChainTraits.ofOperators(new ObjList<>(), 0), new SegmentSpec(), null);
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
                boolean threw = false;
                try {
                    segment.next();
                } catch (RuntimeException e) {
                    if (!e.getMessage().contains("injected forgetPages fault")) {
                        throw e;
                    }
                    threw = true;
                }
                if (!threw) {
                    throw new AssertionError("expected injected forgetPages fault to propagate");
                }
                if (waitCloseCount.get() != 1) {
                    throw new AssertionError("expected TaskWait to close once, got " + waitCloseCount.get());
                }
                if (!segment.getDriver(0).getTask().hasEnded()) {
                    throw new AssertionError("expected driver task to transition to DONE");
                }
                if (segment.getDriver(0).getPageAccount().getBytes() != 0) {
                    throw new AssertionError("expected decode page reservation to be 0, got " + segment.getDriver(0).getPageAccount().getBytes());
                }
                Throwable releaseFailure = segment.release(null);
                if (alwaysFailForget && releaseFailure != null && !releaseFailure.getMessage().contains("injected forgetPages fault")) {
                    CairoException.rethrowCleanupFailure(releaseFailure);
                } else if (!alwaysFailForget) {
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

    private static final class TestPinnedOwner extends BufferOwner implements ExecutionMemory.Kept {
        private static final long ALLOC_BYTES = 4096;
        private long address;
        private final ExecutionMemory memory;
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
        public long getCapacity() {
            return ALLOC_BYTES;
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
        public @Nullable MemoryTracker getMemoryTracker() {
            return tracker;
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

    private static final class TestSharedProducer implements BatchSource {
        private final AtomicBoolean heldMonitor = new AtomicBoolean();
        private final SharedRows owner;
        private final AtomicInteger stopCount = new AtomicInteger();

        private TestSharedProducer(SharedRows owner) {
            this.owner = owner;
        }

        @Override
        public void beginOpen(BatchOpen open) {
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

        @Override
        public void stop() {
            if (Thread.holdsLock(owner)) {
                heldMonitor.set(true);
            }
            stopCount.incrementAndGet();
        }
    }

    private static final class TestSharedRows extends SharedRows {
        private final TestSharedProducer producer = new TestSharedProducer(this);
        private final Runnable produceBody;
        private final AtomicInteger releaseRowsCount = new AtomicInteger();

        private TestSharedRows(Runnable produceBody) {
            this.produceBody = produceBody;
        }

        @Override
        BatchSource getProducer() {
            return producer;
        }

        @Override
        void produce() {
            produceBody.run();
        }

        @Override
        @Nullable Throwable releaseRows(@Nullable Throwable failure) {
            releaseRowsCount.incrementAndGet();
            return failure;
        }
    }

    private static final class TestSharedInput extends SharedInput<TestSharedRows> {
        private TestSharedInput(TestSharedRows rows) {
            super(rows, new GenericRecordMetadata(), new IntList());
        }

        @Override
        public DriverSource newDriverSource(int driver) {
            throw new UnsupportedOperationException();
        }
    }

    /**
     * Verifies that when {@link CursorBatchSource} suspends on {@link QueryPendingException} inside pushed-down
     * {@code filter.init()}, resuming reuses the already-open cursor without leaking it or duplicating symbol tables.
     */
    @TestOnly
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

        try (CursorBatchSource source = new CursorBatchSource(factory, columnIndexes, filter);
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
     * Verifies that {@link FrameTable} refcounts attached {@link FrameReader}s so closing the table directly or
     * closing readers out of order or twice does not UAF/NPE sibling readers, and partial reader init failure rolls back
     * both when it is the sole reader and when a sibling reader is already attached. Each scenario uses a fresh
     * {@link TableScan}.
     */
    @TestOnly
    public static void verifyFrameTableRefCountAndFaults(
            CairoConfiguration configuration,
            SqlCompiler compiler,
            String sql,
            SqlExecutionContext context
    ) throws SqlException {
        JoinTestHooks.verifyFrameTableRefCountAndFaults(configuration, compiler, sql, context, BatchTestHooks::extractTableScan);
    }

    private static TableScan extractTableScan(RecordCursorFactory tableFactory) {
        final RecordCursorFactory base = tableFactory.getBaseFactory();
        if (!(base instanceof BatchRecordCursorFactory brcf)) {
            throw new AssertionError("expected BatchRecordCursorFactory, got " + base.getClass().getName());
        }
        final TableScan scan = brcf.firstExecution.getPipeline().getFrameScan();
        if (scan == null) {
            throw new AssertionError("expected TableScan from BatchRecordCursorFactory");
        }
        return scan;
    }

    /**
     * Verifies that when {@link BatchMerge#release} encounters a cleanup exception from {@code output.release()},
     * it folds the cleanup failure into the primary failure without masking it and unconditionally frees native streams.
     */
    @TestOnly
    public static void verifyBatchMergeReleaseCleanupFailure(SqlExecutionContext context) throws SqlException {
        SortTestHooks.verifyBatchMergeReleaseCleanupFailure(context);
    }

    /**
     * Verifies that calling {@link MemoryTurns#open()} for a late holder while an active holder is inside an
     * OOM-serialized exclusive step does not reset {@code isShort} or {@code stepCount} and does not deadlock.
     */
    @TestOnly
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
            // Holder 0 opens, runs a step that hits OOM (sets isShort = true), then enters exclusive step
            turns.open();
            turns.begin(h0, w0);
            turns.end(h0, true);
            final boolean alone0 = turns.begin(h0, w0);
            if (!alone0) {
                throw new AssertionError("expected holder 0 to run exclusively after OOM");
            }

            final CountDownLatch h1Opened = new CountDownLatch(1);
            final CountDownLatch h1Entered = new CountDownLatch(1);
            final AtomicBoolean h1SawAlone = new AtomicBoolean();
            final AtomicReference<Throwable> workerError = new AtomicReference<>();

            final Thread lateDriver = new Thread(() -> {
                try {
                    // Late driver opens while h0 is inside its exclusive step!
                    turns.open();
                    h1Opened.countDown();
                    final boolean alone1 = turns.begin(h1, w1);
                    h1SawAlone.set(alone1);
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
            // Release holder 0's exclusive step so holder 1 can proceed
            turns.end(h0, false);
            turns.release();

            if (!h1Entered.await(10, TimeUnit.SECONDS)) {
                throw new AssertionError("late driver deadlocked waiting for MemoryTurns");
            }
            lateDriver.join(10_000);
            if (workerError.get() != null) {
                throw new AssertionError("late driver failed", workerError.get());
            }
            if (!h1SawAlone.get()) {
                throw new AssertionError("late turns.open() clobbered isShort; holder 1 did not observe serialized mode");
            }

            // Next execution after both released must start fresh (not short)
            turns.open();
            final boolean nextAlone = turns.begin(h0, w0);
            turns.end(h0, false);
            turns.release();
            if (nextAlone) {
                throw new AssertionError("MemoryTurns did not reset isShort after all holders released");
            }
        } finally {
            w0.close();
            w1.close();
        }
    }

    /**
     * Verifies {@code NativeSweep} double-close safety, {@code symbolOwner} propagation
     * across {@link BatchView#truncateOwnedRows} and {@link LateFilterRows}, and {@link BatchView#clearViews()}.
     */
    @TestOnly
    public static void verifyNativeSweepDoubleCloseAndSymbolOwners(SqlExecutionContext context) {
        // 1. NativeSweep double-close must not crash or double-free
        JoinTestHooks.verifyNativeSweepDoubleClose();

        // 2. BatchView.truncateOwnedRows preserves symbolOwner
        final BufferOwner fakeOwner = new BufferOwner() {
            @Override
            public long getCapacity() {
                return 0;
            }

            @Override
            public @Nullable Throwable free(@Nullable Throwable failure) {
                return failure;
            }

            @Override
            public @Nullable MemoryTracker getMemoryTracker() {
                return null;
            }
        };
        final SymbolTable dummySym = new SymbolTable() {
            @Override
            public CharSequence valueBOf(int key) {
                return key == 0 ? "v" : null;
            }

            @Override
            public CharSequence valueOf(int key) {
                return key == 0 ? "v" : null;
            }
        };
        try (BatchView view = new BatchView(1, 4)) {
            view.open(context.getMemoryTracker());
            final ColumnBuffer buf = view.getBuffer(0, ColumnType.SYMBOL);
            buf.clear();
            buf.appendSymbolKey(0);
            buf.appendSymbolKey(0);
            buf.publish(view.getColumn(0), dummySym);
            view.getColumn(0).setSymbolOwner(fakeOwner);
            view.setRowCount(2);
            view.truncateOwnedRows(1);
            if (view.getColumn(0).getSymbolOwner() != fakeOwner) {
                throw new AssertionError("BatchView.truncateOwnedRows dropped symbolOwner");
            }
            view.clearViews();
            if (view.getColumn(0).getSymbolOwner() != null || view.getColumn(0).getLayout() != ColumnView.LAYOUT_ABSENT) {
                throw new AssertionError("BatchView.clearViews() did not reset column view");
            }
            CairoException.rethrowCleanupFailure(view.release(null));
        }

        // 3. LateFilterRows sparse copy preserves symbolOwner
        ScanTestHooks.verifyLateFilterRowsSymbolOwner(context, fakeOwner, dummySym);
    }

    /**
     * Verifies that a {@link DriverSegment} reading from {@link HandedOutInput} without preparations still emits
     * {@link LateRows} registered at step -1 (such as {@code StreamGroups}'s final bucket) on every execution.
     */
    @TestOnly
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
        pDriver0.add(new HandOut(handed, 0, 1));
        producerStages.add(pDriver0);
        final SegmentRows producerRows = new SegmentRows(
                producerInput,
                producerStages,
                ChainTraits.ofOperators(pDriver0, pDriver0.size()),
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
                // Hold back final bucket until LateRows (step -1), matching StreamGroupBy.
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
        // Zero preparations, and LateRows registered at step -1 (StreamGroupBy.LastBucket contract).
        consumerSpec.addLateRows(lastBucketLateRows, 1, -1);
        final SegmentRows consumerRows = new SegmentRows(
                consumerInput,
                consumerStages,
                ChainTraits.ofOperators(cDriver0, cDriver0.size()),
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
            if (consumer.hasPreparations()) {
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
     * Tells tests whether a {@code NativeCursorReader} text slot (IN subquery) used the zero-copy path (1) or opened
     * a {@link ColumnBuffer} (0); null removes it.
     */
    @TestOnly
    public void setTextSlotZeroCopyObserver(@Nullable IntConsumer observer) {
        textSlotZeroCopyObserver = observer;
    }

    /**
     * Told of each plan a generation generates, each physical node an execution instantiates and each scan it builds; null
     * removes it.
     */
    @TestOnly
    public void setCompileObserver(@Nullable CompileObserver observer) {
        compileObserver = observer;
    }

    /**
     * With {@code isDeclined}, the executions that open after evaluate every conjunct of a filter by row, where the
     * dictionaries of a Parquet file could decide it, see {@link DictionaryConjuncts}, so a test can compare the rows of
     * both.
     */
    @TestOnly
    public void setDictionaryFiltersDeclined(boolean isDeclined) {
        isDictionaryFilterDeclined = isDeclined;
    }

    /**
     * Receives, each time a driver parks in an ordered gather, how many of the gather's drivers are parked in it then:
     * for capacity ahead of the head, for their morsels to become the head, or for the head's batches to be read. While
     * the consumer reads nothing, a parked driver stays parked, so a test can hold its consumer until all have; null
     * removes it.
     */
    @TestOnly
    public void setGatherWaitObserver(@Nullable IntConsumer observer) {
        gatherWaitObserver = observer;
    }

    /**
     * With {@code isDeclined}, the generations that follow keep no template of the runtime intervals they extract, as
     * for bounds a template could not build again, so each later execution of a scan with runtime intervals extracts
     * them again, see {@link PhysicalScan#frames}. Every bound that SQL can state builds again from its template, so
     * only this hook reaches that path.
     */
    @TestOnly
    public void setIntervalTemplatesDeclined(boolean isDeclined) {
        isIntervalTemplateDeclined = isDeclined;
    }

    /**
     * With {@code isDeclined}, {@code BatchSetPlanner} declines range-partitioned parallel ordered merges and falls
     * back to serial {@link PhysicalMerge} over two independent branch scans.
     */
    @TestOnly
    public void setParallelMergeDeclined(boolean isDeclined) {
        isParallelMergeDeclined = isDeclined;
    }

    /**
     * With {@code isReversed}, the executions that instantiate after build the stages of the drivers of each segment
     * stage by stage, the last driver first, where they build them driver by driver, the first driver first: no
     * execution builds them so otherwise, so only this hook shows that no stage relies on the order the stages of a
     * segment are built in, see {@link ExecutionScope#shared}.
     */
    @TestOnly
    public void setLaneOrderReversed(boolean isReversed) {
        isLaneOrderReversed = isReversed;
    }

    /**
     * Called first by every task that merges the rows of the build of a join, or what the drivers of a FILL or a LATEST
     * ON found, which lets a test hold the merge of one build until another's starts and see how many tasks merge at
     * once; null removes it.
     */
    @TestOnly
    public void setMergeObserver(@Nullable MergeObserver observer) {
        mergeObserver = observer;
    }

    /**
     * The executions that open after cut their scans into morsels of {@code rows} rows at most, whole batches, so that
     * several drivers share a table of a few thousand rows, as with the PRAGMA verify_parallelism of DuckDB.
     */
    @TestOnly
    public void setMorselRows(int rows) {
        assert rows > 0 && rows % BatchRuntime.BATCH_ROW_COUNT == 0;
        morselRows = rows;
    }

    /**
     * Runs after the circuit-breaker check between bounded native group/aggregate steps so a test can
     * trigger cancellation deterministically mid-call without wall-clock sleeps; null removes it.
     */
    @TestOnly
    public void setNativeStepObserver(@Nullable Runnable observer) {
        nativeStepObserver = observer;
    }

    /**
     * Runs each time a driver parks to wait for the memory of the pages that other drivers hold, decompressed ones or
     * those of a row group as read, so a test can order a driver's work after another's wait; null removes it.
     */
    @TestOnly
    public void setPageWaitObserver(@Nullable Runnable observer) {
        pageWaitObserver = observer;
    }

    /**
     * Injects a wait at any position of every pipeline that runs under a task-wait sink, the positions a source, an
     * operator or a consumer can pause at: before the source read, before each stage and before the consumer takes the
     * output, and before each step of a cursor's open, see {@link ProgressWait#injectPending}. {@code injection} may
     * register a wait with the sink and throw {@link io.questdb.griffin.QueryPendingException}, which the pipeline or the open then resumes
     * from, or throw another exception, which fails the open at that step; null turns the hook off.
     */
    @TestOnly
    public void setPendingInjection(@Nullable PendingInjection injection) {
        pendingInjection = injection;
    }

    /**
     * Runs when a driver is about to wait on {@code SharedWork} held by another driver, so a test can deterministically
     * order a concurrent morsel failure after the waiter has observed progress; null removes it.
     */
    @TestOnly
    public void setSharedWorkWaitObserver(@Nullable Runnable observer) {
        sharedWorkWaitObserver = observer;
    }

    /**
     * Runs on a driver's thread each time a reader of explicit reads is about to look whether the reads of the window
     * it has just started to read ahead completed, so a test can let them complete first: the reader then serves the
     * window in the same call, and the window after it starts only in a later call. The reader reads the hook as its
     * execution opens; null removes it.
     */
    @TestOnly
    public void setReadAheadObserver(@Nullable Runnable observer) {
        readAheadObserver = observer;
    }

    /**
     * With a positive number, each reader that takes the batches of a shared result as they come, see {@link HandedOutRows},
     * ends its input with that batch of a driver, as a sink does that needs no later row: no statement shares rows with
     * such a sink yet. So the executions that open after return rows for a part of the shared ones; zero has them read all
     * again.
     */
    @TestOnly
    public void setReaderBatchLimit(int batches) {
        readerBatchLimit = batches;
    }

    /**
     * Receives the bytes of variable-size values each copy of the rows a sort, a window or a join retains takes, the
     * NULL entries a copy row keeps for the values its page references aside, so a test can tell the rows the
     * operators kept in place from those they copied; null removes it.
     */
    @TestOnly
    public void setRetainedCopyObserver(@Nullable LongConsumer observer) {
        retainedCopyObserver = observer;
    }

    /**
     * Controls adaptive selectivity bypass on {@code DynamicFilterOperator} for deterministic tests.
     * Passing {@code isDisabled = true} keeps probing active on every batch. Passing positive {@code sampleBatches}
     * or {@code sampleRows} overrides the default 16-batch / 32,768-row sampling window. {@code bypassObserver}
     * receives the number of adaptively bypassed batches each time a driver releases.
     */
    @TestOnly
    public void setRuntimeFilterAdaptiveBypass(
            boolean isDisabled,
            int sampleBatches,
            long sampleRows,
            @Nullable LongConsumer bypassObserver
    ) {
        isRuntimeFilterAdaptiveBypassDisabled = isDisabled;
        runtimeFilterSampleBatches = sampleBatches;
        runtimeFilterSampleRows = sampleRows;
        runtimeFilterAdaptiveBypassObserver = bypassObserver;
    }

    /**
     * With {@code isShared}, the executions that open after run every driver of a segment however few rows it has, where
     * no more run than find a morsel otherwise, see {@link SegmentRows#getDriverLimit()}: a test of the drivers then
     * needs no more rows than its case.
     */
    @TestOnly
    public void setSmallDataShared(boolean isShared) {
        isSmallDataShared = isShared;
    }

    /**
     * With {@code isDeclined}, the executions that open after take each batch through their stages one after another,
     * where the Rust engine takes it through neighbouring ones in one call otherwise, see {@link NativeRun}: a test
     * compares the rows of both.
     */
    @TestOnly
    public void setStageRunsDeclined(boolean isDeclined) {
        isStageRunDeclined = isDeclined;
    }

    @TestOnly
    public void setGroupPushFusionDeclined(boolean isDeclined) {
        isGroupPushFusionDeclined = isDeclined;
    }

    @TestOnly
    public void setGroupMergeFusionDeclined(boolean isDeclined) {
        isGroupMergeFusionDeclined = isDeclined;
    }

    /**
     * With {@code isSplit}, the drivers of a {@code StreamedWindow} compute different partitions side by side as soon as
     * there are several. Else they do so once the states of the partitions no longer fit in a cache.
     */
    @TestOnly
    public void setStreamedWindowSplit(boolean isSplit) {
        isStreamedWindowSplit = isSplit;
    }

    /**
     * The plans generated after count on {@code drivers} drivers for a parallel segment, whatever workers the engine has,
     * so that a test without workers reads the plan of a server; zero has them count the workers again. Such a plan is
     * for EXPLAIN alone.
     */
    @TestOnly
    public void setPlannedDrivers(int drivers) {
        plannedDrivers = drivers;
    }

    /**
     * Runs each time the stop of the tasks of an execution, a segment's drivers or the tasks of a partitioned operator,
     * finds a task that a run holds, before it waits for the run to leave, so a test can let a run go on only once the
     * stop has seen it: no other event tells a test that the stop reached the task; null removes it.
     */
    @TestOnly
    public void setStopWaitObserver(@Nullable Runnable observer) {
        stopWaitObserver = observer;
    }

    public @Nullable CompileObserver getCompileObserver() {
        return compileObserver;
    }

    @Nullable IntConsumer getGatherWaitObserver() {
        return gatherWaitObserver;
    }

    public @Nullable MergeObserver getMergeObserver() {
        return mergeObserver;
    }

    public @Nullable Runnable getNativeStepObserver() {
        return nativeStepObserver;
    }

    public @Nullable Runnable getPageWaitObserver() {
        return pageWaitObserver;
    }

    public @Nullable PendingInjection getPendingInjection() {
        return pendingInjection;
    }

    int getPlannedDrivers() {
        return plannedDrivers;
    }

    public @Nullable Runnable getReadAheadObserver() {
        return readAheadObserver;
    }

    public @Nullable Runnable getSharedWorkWaitObserver() {
        return sharedWorkWaitObserver;
    }

    int getReaderBatchLimit() {
        return readerBatchLimit;
    }

    public @Nullable LongConsumer getRetainedCopyObserver() {
        return retainedCopyObserver;
    }

    @Nullable Runnable getStopWaitObserver() {
        return stopWaitObserver;
    }

    public @Nullable IntConsumer getTextSlotZeroCopyObserver() {
        return textSlotZeroCopyObserver;
    }

    public boolean isDictionaryFilterDeclined() {
        return isDictionaryFilterDeclined;
    }

    public boolean isIntervalTemplateDeclined() {
        return isIntervalTemplateDeclined;
    }

    public boolean isLaneOrderReversed() {
        return isLaneOrderReversed;
    }

    public boolean isParallelMergeDeclined() {
        return isParallelMergeDeclined;
    }

    public @Nullable LongConsumer getRuntimeFilterAdaptiveBypassObserver() {
        return runtimeFilterAdaptiveBypassObserver;
    }

    public int getRuntimeFilterSampleBatches() {
        return runtimeFilterSampleBatches;
    }

    public long getRuntimeFilterSampleRows() {
        return runtimeFilterSampleRows;
    }

    public boolean isRuntimeFilterAdaptiveBypassDisabled() {
        return isRuntimeFilterAdaptiveBypassDisabled;
    }

    /**
     * The most rows of a morsel of a scan, see {@link SegmentInput#sizeMorsels}.
     */
    public int getMorselRows() {
        return morselRows;
    }

    public boolean isSmallDataShared() {
        return isSmallDataShared;
    }

    boolean isStageRunDeclined() {
        return isStageRunDeclined;
    }

    public boolean isGroupPushFusionDeclined() {
        return isGroupPushFusionDeclined;
    }

    public boolean isGroupMergeFusionDeclined() {
        return isGroupMergeFusionDeclined;
    }

    public boolean isStreamedWindowSplit() {
        return isStreamedWindowSplit;
    }

    /**
     * Overrides the row threshold above which an unpartitioned streamed window switches to parallel
     * {@code StoredWindow} execution; {@code <= 0} restores the default thresholds.
     */
    @TestOnly
    public void setUnpartitionedWindowParallelRows(long rows) {
        unpartitionedWindowParallelRows = rows;
    }

    public long getUnpartitionedWindowParallelRows() {
        return unpartitionedWindowParallelRows;
    }

    /**
     * Told of the work of generations: each plan generated, a sub-query's included, on the generating thread; and of
     * each physical node an execution instantiates, before it builds its object, and each scan it builds, on the
     * instantiating thread.
     */
    @TestOnly
    public interface CompileObserver {
        void onGenerate();

        /**
         * May throw, to fail the instantiation of an execution at that physical node.
         */
        default void onInstantiate() {
        }

        /**
         * Told of each aggregate call that the build of a GROUP BY, its grouping sets, a SAMPLE BY, their partial states
         * or a WINDOW JOIN step evaluates through its legacy function, as an aggregation whose calls do not all have
         * kernels does, see {@link BatchAggregateCompiler#isRouted}.
         */
        default void onLegacyAggregate() {
        }

        /**
         * Told of each window call that a live view refreshes through its legacy function, as a view whose calls do not
         * all have kernels does, see {@link LiveViewWindowKernels#isRouted}.
         */
        default void onLegacyWindow() {
        }

        /**
         * Told of each program of the Rust expression engine a plan creates, see {@link NativeExpression}.
         */
        default void onNativeProgram() {
        }

        /**
         * Told of each driver, or serial stage, that a build has compute the buckets of a SAMPLE BY.
         */
        default void onSampleByBucket() {
        }

        /**
         * Told of each scan of a table, or of the frames of a table function, that an execution builds, before it builds
         * it, with the path the scan reads in and the reason the policy chose it, see {@link ReadPathPolicy}.
         */
        default void onScanBuild(ReadPathPolicy.Path path, ReadPathPolicy.Reason reason) {
        }

        /**
         * Extended scan build hook that also reports whether direct I/O is enabled and the scan's alias or table name.
         */
        default void onScanBuild(ReadPathPolicy.Path path, ReadPathPolicy.Reason reason, boolean isDirectIo, @Nullable CharSequence scanName) {
            onScanBuild(path, reason);
        }
    }

    /**
     * What a test learns of each task that merges the rows of drivers, or computes a window over them, see
     * {@link #setMergeObserver}.
     */
    @TestOnly
    @FunctionalInterface
    public interface MergeObserver {
        /**
         * Called by task {@code task} of the {@code tasks} of a round: the rows of a join build have the columns
         * {@code build}, or those a FILL, a LATEST ON or a window puts out.
         */
        void onMerge(RecordMetadata build, int task, int tasks);
    }

    /**
     * A wait {@link #setPendingInjection} injects.
     */
    @TestOnly
    @FunctionalInterface
    public interface PendingInjection {
        /**
         * Called before {@code stage} of {@code pipeline} runs, before the source read at -1 and before the consumer
         * at the stage count; before a step of a cursor's open with a null pipeline and {@link #OPEN_STEP}.
         */
        void beforeStep(@Nullable StageChain pipeline, TaskWait.Sink sink, int stage);
    }

    /**
     * Verifies that a single-driver {@link ReadyGather} parked via {@link BatchDriver#parkPublishedKeepingPages()}
     * under a query memory limit evicts its held decode pages and re-parks cleanly (without producing past
     * {@code leaseLimit == 1}) when a second segment registers later and calls {@link QueryBudget#evictParkedPages()}.
     * Covers worker-dispatched ({@code hasWorkers == true}), owner-only ({@code hasWorkers == false}), an owner-only
     * task already moved to {@code READY} before eviction runs, and a delayed ABA eviction arriving when
     * {@code isEvictingPages == false} and {@code mustReleasePages == false}.
     */
    @TestOnly
    public static void verifyReadyGatherEvictsParkedPagesForLaterSegment(CairoEngine engine, SqlExecutionContext context) throws Exception {
        verifyReadyGatherEvictionCase(engine, context, true, false, false);
        verifyReadyGatherEvictionCase(engine, context, false, false, false);
        verifyReadyGatherEvictionCase(engine, context, false, true, false);
        verifyReadyGatherEvictionCase(engine, context, false, false, true);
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
                    private int morsel = -1;
                    private boolean windowPending;

                    @Override
                    public void beginOpen(BatchOpen open) {
                        view.open(open.getExecutionContext().getMemoryTracker());
                        morsel = -1;
                        batchInMorsel = 0;
                        windowPending = false;
                    }

                    @Override
                    public boolean claimNext(int phase, int maxRows) {
                        final int next = claimedMorsels.getAndIncrement();
                        if (next >= 2) {
                            return false;
                        }
                        morsel = next;
                        batchInMorsel = 0;
                        windowPending = true;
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
                        windowPending = false;
                        final ColumnBuffer col = view.getBuffer(0, ColumnType.LONG);
                        col.clear();
                        col.appendLong((long) morsel * 10 + batchInMorsel);
                        col.publish(view.getColumn(0), null);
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
                        return windowPending ? 1 : 0;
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
        final SegmentRows segRows = new SegmentRows(input, stages, ChainTraits.ofOperators(new ObjList<>(), 0), new SegmentSpec(), null);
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
            if (segment.isAlone()) {
                throw new AssertionError("expected ReadyGather task path, not alone open [isWorkerDispatched=" + isWorkerDispatched + ']');
            }
            if (segment.hasWorkers() != isWorkerDispatched) {
                throw new AssertionError("unexpected segment.hasWorkers() [expected=" + isWorkerDispatched + ", actual=" + segment.hasWorkers() + ']');
            }
            // Taking the first batch starts driver 0; driver 0 publishes batch 0, parks in ReadyGather at
            // leaseLimit == 1 holding pageBytes, and ReadyGather.take() hands batch 0 to the consumer while
            // keeping heldLeases == 1 and driver 0 parked with its decode pages.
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
                throw new AssertionError("expected segment A to keep decode pages while alone [expected=" + pageBytes + ", actual=" + budget.getDecodePageBytes() + ']');
            }
            if (batchesProduced.get() != 1) {
                throw new AssertionError("expected segment A to park after 1 batch [produced=" + batchesProduced.get() + ']');
            }
            if (isDelayedAbaEviction) {
                // Simulate a delayed in-place eviction arriving after an ABA cycle when driver 0 is parked in
                // IDLE_KEEPING_PAGES with isEvictingPages == false and mustReleasePages == false (no segment B yet).
                segment.getDriverForTesting(0).evictParkedPagesInPlace(segment.getTask(0));
                if (budget.getDecodePageBytes() != 0) {
                    throw new AssertionError("expected 0 decode page bytes after delayed ABA eviction [actual=" + budget.getDecodePageBytes() + ']');
                }
                if (batchesProduced.get() != 1) {
                    throw new AssertionError("expected segment A to stay parked at leaseLimit=1 after delayed ABA eviction [produced=" + batchesProduced.get() + ']');
                }
            } else {
                if (isPreWokenToReady) {
                    // Move the parked owner-only task to READY before eviction runs to exercise the READY -> RUNNING
                    // in-place eviction path (mirroring a concurrent wake or stalled/quiescing worker launch).
                    if (!segment.getTask(0).wakeIfParked()) {
                        throw new AssertionError("expected owner-only driver task to wake from parked state to READY");
                    }
                }
                // Segment B registers AFTER segment A has already parked with pages and tries to reserve decode pages.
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
                // Segment A must have stayed at leaseLimit == 1 without producing a 2nd batch.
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

            // Consumer A now drains the remaining 3 rows cleanly (returning batch 0 wakes segment A).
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

    private static long readLong(ColumnView column, int row) {
        return Unsafe.getLong(column.getDataAddress() + ((long) column.physicalRow(row) << 3));
    }

    @TestOnly
    public interface SideWorkAccess {
        @Nullable Throwable closeWait(@Nullable Throwable failure);

        boolean isWaiting();

        boolean proceed(boolean hasOtherWork);

        void reset();
    }

    @TestOnly
    public static SideWorkAccess newSideWork(Runnable run, Runnable signal) {
        final SideWork work = new SideWork() {
            @Override
            void run() {
                run.run();
            }

            @Override
            void signal() {
                signal.run();
            }
        };
        return new SideWorkAccess() {
            @Override
            public @Nullable Throwable closeWait(@Nullable Throwable failure) {
                return work.closeWait(failure);
            }

            @Override
            public boolean isWaiting() {
                return work.isWaiting();
            }

            @Override
            public boolean proceed(boolean hasOtherWork) {
                return work.proceed(hasOtherWork);
            }

            @Override
            public void reset() {
                work.reset();
            }
        };
    }

    /**
     * Verifies that {@link SharedRows#finish} and {@link SharedRows#stopIfIncomplete} always invoke
     * {@code getProducer().stop()} outside the {@link SharedRows} monitor, both while producing and while idle.
     */
    @TestOnly
    public static void verifySharedRowsStopsProducerOutsideMonitor(SqlExecutionContext context) {
        for (int mode = 0; mode < 4; mode++) {
            final boolean whileProducing = (mode & 1) != 0;
            final boolean useFinish = (mode & 2) != 0;
            final ObjList<TestSharedInput> readerHolder = new ObjList<>(1);
            final AtomicReference<TestSharedRows> rowsRef = new AtomicReference<>();
            final TestSharedRows rows = new TestSharedRows(() -> {
                if (whileProducing) {
                    if (useFinish) {
                        CairoException.rethrowCleanupFailure(rowsRef.get().finish(readerHolder.getQuick(0), null));
                    } else {
                        rowsRef.get().stopIfIncomplete(readerHolder.getQuick(0));
                    }
                }
            });
            rowsRef.set(rows);
            final TestSharedInput reader = new TestSharedInput(rows);
            readerHolder.add(reader);
            try {
                try (BatchOpen open = new BatchOpen(context)) {
                    reader.beginOpen(open);
                    open.finish();
                } catch (SqlException e) {
                    throw new AssertionError(e);
                }
                if (whileProducing) {
                    final ProgressWait wait = rows.newReaderWait();
                    wait.of(context);
                    try {
                        rows.complete(reader, wait);
                    } finally {
                        wait.close();
                    }
                } else if (useFinish) {
                    CairoException.rethrowCleanupFailure(rows.finish(reader, null));
                } else {
                    rows.stopIfIncomplete(reader);
                }
                if (rows.producer.stopCount.get() != 1) {
                    throw new AssertionError("expected producer.stop() called once [mode=" + mode + ", calls=" + rows.producer.stopCount.get() + ']');
                }
                if (rows.producer.heldMonitor.get()) {
                    throw new AssertionError("producer.stop() was called while holding SharedRows monitor [mode=" + mode + ']');
                }
            } finally {
                reader.close();
            }
        }
    }

    @TestOnly
    public static void armReadyDriverWait(DriverSegment segment, int driverIndex, TaskWait wait) {
        final BatchDriver driver = segment.getDriverForTesting(driverIndex);
        driver.renewTask();
        final QueryTaskGroup.Task task = driver.getTask();
        if (!task.tryClaim(QueryTaskGroup.Task.IDLE)) {
            throw new AssertionError("expected IDLE -> RUNNING claim");
        }
        ((TaskWait.Sink) task).accept(wait);
        task.leave(QueryTaskGroup.Task.READY);
    }

    @TestOnly
    public static int claimDriverMorsel(DriverSegment segment, int driverIndex, int maxRows) {
        return segment.scheduler().claim(segment.getDriverForTesting(driverIndex), maxRows);
    }

    @TestOnly
    public static ChainTraits emptyChainTraits() {
        return ChainTraits.ofOperators(new ObjList<>(), 0);
    }

    @TestOnly
    public static void evictDriverInPlace(DriverSegment segment, int driverIndex) {
        segment.getDriverForTesting(driverIndex).evictParkedPagesInPlace(segment.getTask(driverIndex));
    }

    @TestOnly
    public static QueryBudget.Handle getDriverPageAccount(BatchDriver driver) {
        return driver.getPageAccount();
    }

    @TestOnly
    public static boolean hasSegmentDefect(DriverSegment segment) {
        return segment.hasDefect();
    }

    @TestOnly
    public static boolean isClaimWaitOutcome(int outcome) {
        return outcome == MorselScheduler.WAIT;
    }

    @TestOnly
    public static boolean isDriverTaskBusy(DriverSegment segment, int driverIndex) {
        return segment.getDriverForTesting(driverIndex).getTask().isBusy();
    }

    @TestOnly
    public static boolean isDriverTaskCancelled(DriverSegment segment, int driverIndex) {
        return segment.getDriverForTesting(driverIndex).getTask().isCancelled();
    }

    @TestOnly
    public static boolean isDriverTaskEnded(DriverSegment segment, int driverIndex) {
        return segment.getDriverForTesting(driverIndex).getTask().hasEnded();
    }

    @TestOnly
    public static long getBaseWindowBytes(BatchDriver driver) {
        return driver.getBaseWindowBytes();
    }

    @TestOnly
    public static long getDeliveryDecodeWindowBytes(DriverSegment segment) {
        return segment.getDelivery().decodeWindowBytes();
    }

    @TestOnly
    public static long getWarmByteLimit(BatchDriver driver) {
        return ScanTestHooks.getWarmByteLimit(driver.getSource());
    }

    @TestOnly
    public static boolean hasHandedInput(DriverSegment segment) {
        return segment.hasHandedInput();
    }

    @TestOnly
    public static boolean isLeading(DriverSegment segment) {
        return segment.isLeading();
    }

    @TestOnly
    public static boolean isOrderedGather(DriverSegment segment) {
        return segment.getDelivery() instanceof OrderedGather;
    }

    @TestOnly
    public static boolean isPoolOpen(DriverSegment segment) {
        return segment.isPoolOpen();
    }

    @TestOnly
    public static boolean isSingleFrame(DriverSegment segment) {
        return segment.isSingleFrame();
    }

    @TestOnly
    public static boolean isSamplingFilterRows(BatchDriver driver) {
        return driver.getSource() instanceof MorselSource source && source.isSamplingFilterRows();
    }

    @TestOnly
    public static boolean isStageOutputsOpen(BatchDriver driver) {
        return driver.isStageOutputsOpen();
    }

    @TestOnly
    public static boolean isStoragesOpen(BatchDriver driver) {
        return ScanTestHooks.isStoragesOpen(driver.getSource());
    }

    @TestOnly
    public static void markSegmentStopped(DriverSegment segment) {
        segment.markStoppedForTesting();
    }

    @TestOnly
    public static void openSegmentPhases(DriverSegment segment) {
        segment.openPhasesForTesting();
    }

    @TestOnly
    public static void openSegmentScheduler(SegmentScheduler scheduler, BatchOpen open) throws SqlException {
        scheduler.open(open);
    }

    @TestOnly
    public static void prepareDriverPageWait(BatchDriver driver, long bytes, boolean isMeasured) {
        driver.preparePageWait(bytes, isMeasured);
    }

    @TestOnly
    public static @Nullable Throwable releaseSegmentScheduler(SegmentScheduler scheduler, @Nullable Throwable failure) {
        return scheduler.release(failure);
    }

    @TestOnly
    public static void renewDriverTask(BatchDriver driver) {
        driver.renewTask();
    }

    @TestOnly
    public static void runSegmentOnOwner(DriverSegment segment) {
        segment.runOnOwner();
    }

    @TestOnly
    public static int runSegmentScheduler(SegmentScheduler scheduler, SegmentPreparation.Host host) {
        return scheduler.run(host);
    }

    @TestOnly
    public static void startSegmentDrivers(DriverSegment segment) {
        segment.startDriversForTesting();
    }

    @TestOnly
    public static void stopSegmentScheduler(SegmentScheduler scheduler) {
        scheduler.stop();
    }

    @TestOnly
    public static boolean tryClaimDriverIdle(DriverSegment segment, int driverIndex) {
        return segment.getDriverForTesting(driverIndex).getTask().tryClaim(QueryTaskGroup.Task.IDLE);
    }

    @TestOnly
    public static void verifyMorselSchedulerBoundedWindowWakeupsAndFastPathFailure(
            CairoEngine engine,
            SqlExecutionContext context
    ) throws Exception {
        // Verify HotSpot field layout isolates read-mostly fields from the object header and from claim-hot fields,
        // and isolates claim-hot fields from MorselScheduler instance fields (no superclass alignment-gap backfill).
        final long endOffset = Unsafe.getFieldOffset(MorselSchedulerReadMostly.class, "end");
        final long hasInputEndedOffset = Unsafe.getFieldOffset(MorselSchedulerReadMostly.class, "hasInputEnded");
        final long isClaimingOffset = Unsafe.getFieldOffset(MorselSchedulerClaimHot.class, "isClaiming");
        final long pendingClaimOffset = Unsafe.getFieldOffset(MorselSchedulerClaimHot.class, "pendingClaim");
        final long nextOffset = Unsafe.getFieldOffset(MorselScheduler.class, "next");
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
        final SegmentRows segRows = new SegmentRows(input, stages, ChainTraits.ofOperators(new ObjList<>(), 0), new SegmentSpec(), null);
        final DriverSegment segment = new DriverSegment(engine.getConfiguration(), segRows, metadata, BatchDelivery.RESULT, false);
        final ObjList<BatchDriver> wakeups = new ObjList<>();
        try {
            try (BatchOpen open = new BatchOpen(context)) {
                segment.beginOpen(open);
                open.finish();
            }
            segment.unbind();
            final MorselScheduler scheduler = segment.scheduler();
            final AtomicBoolean canClaimAhead = new AtomicBoolean(true);
            final AtomicInteger claimWindow = new AtomicInteger(16);
            final SegmentDelivery delivery = new SegmentDelivery.Headless(scheduler, false) {
                @Override
                public boolean canClaimAhead() {
                    return canClaimAhead.get();
                }

                @Override
                public int claimWindow() {
                    return claimWindow.get();
                }

                @Override
                public int getBatchWriterCount() {
                    return driverCount;
                }

                @Override
                public boolean isArrivalFailure() {
                    return false;
                }

                @Override
                public boolean isEnded() {
                    return false;
                }

                @Override
                public int publish(BatchLease lease) {
                    return PUBLISH_ACCEPTED;
                }

                @Override
                public @Nullable Throwable release(@Nullable Throwable failure) {
                    return failure;
                }

                @Override
                public void stop() {
                }

                @Override
                public @Nullable BatchLease take(ObjList<BatchDriver> w) {
                    return null;
                }
            };
            final ObjList<BatchDriver> drivers = new ObjList<>(driverCount);
            for (int i = 0; i < driverCount; i++) {
                drivers.add(segment.getDriver(i));
            }

            // Part A: 1/4 window hysteresis + bounded waking + wokenNext anti-storm.
            scheduler.reset(delivery, segRows);
            scheduler.openPhases(1, wakeups);
            wakeups.clear();
            for (int i = 0; i < driverCount; i++) {
                drivers.getQuick(i).renewTask();
                drivers.getQuick(i).getTask().wakeIfParked();
            }
            for (int m = 0; m < 16; m++) {
                final int ord = scheduler.claim(drivers.getQuick(0), 2048);
                if (ord != m) {
                    throw new AssertionError("expected ordinal " + m + ", got " + ord);
                }
            }
            for (int i = 0; i < driverCount; i++) {
                final int outcome = scheduler.claim(drivers.getQuick(i), 2048);
                if (outcome != MorselScheduler.WAIT || drivers.getQuick(i).getTask().isBusy()) {
                    throw new AssertionError("expected driver " + i + " parked in windowWaiters");
                }
            }
            // Free slots 1..3 stay below window/4 (= 4): no driver wakes yet.
            for (int c = 1; c <= 3; c++) {
                wakeups.clear();
                scheduler.resumeClaims(c, wakeups);
                if (wakeups.size() != 0) {
                    throw new AssertionError("expected 0 wakeups below 1/4 window [consumed=" + c + ", woke=" + wakeups.size() + ']');
                }
            }
            // Free slots == 4 (window/4): wake exactly 4 drivers, leaving 4 parked.
            wakeups.clear();
            scheduler.resumeClaims(4, wakeups);
            if (wakeups.size() != 4) {
                throw new AssertionError("expected 4 wakeups at 1/4 window, got " + wakeups.size());
            }
            for (int i = 0; i < 4; i++) {
                if (wakeups.getQuick(i) != drivers.getQuick(i)) {
                    throw new AssertionError("expected FIFO wakeup order at index " + i);
                }
            }
            // Consecutive resumeClaims before woken drivers claim must not wake additional drivers.
            wakeups.clear();
            scheduler.resumeClaims(4, wakeups);
            scheduler.resumeClaims(5, wakeups);
            if (wakeups.size() != 0) {
                throw new AssertionError("wokenNext failed to suppress duplicate wakeups, got " + wakeups.size());
            }
            // If a woken driver re-parks without claiming (e.g. window full via !canClaimAhead),
            // park() must decrement wokenNext so subsequent wakeups are not stranded.
            canClaimAhead.set(false);
            drivers.getQuick(0).getTask().wakeWithoutLaunch();
            if (scheduler.claim(drivers.getQuick(0), 2048) != MorselScheduler.WAIT) {
                throw new AssertionError("expected re-parked driver 0 to wait when !canClaimAhead");
            }
            canClaimAhead.set(true);
            // wokenNext dropped from 20 to 19; at consumed=7, freeSlots = 16 - (19 - 7) = 4 >= 4 -> wakes 4 drivers.
            wakeups.clear();
            scheduler.resumeClaims(7, wakeups);
            if (wakeups.size() != 4) {
                throw new AssertionError("expected 4 wakeups after park() decremented wokenNext, got " + wakeups.size());
            }
            // Also verify complete(consumed, wakeups) applies the same bounded waking without storming.
            wakeups.clear();
            scheduler.complete(8, wakeups);
            if (wakeups.size() != 0) {
                throw new AssertionError("complete() must respect wokenNext and 1/4 window hysteresis, got " + wakeups.size());
            }
            wakeups.clear();
            scheduler.complete(11, wakeups);
            if (wakeups.size() != 1 || wakeups.getQuick(0) != drivers.getQuick(0)) {
                throw new AssertionError("expected complete(11) to wake remaining re-parked driver 0, got " + wakeups.size());
            }

            // Part B: !canClaimAhead() wakes at most 1 driver when consumer catches up to next.
            canClaimAhead.set(false);
            scheduler.reset(delivery, segRows);
            scheduler.openPhases(1, wakeups);
            wakeups.clear();
            for (int i = 0; i < 4; i++) {
                drivers.getQuick(i).renewTask();
                drivers.getQuick(i).getTask().wakeIfParked();
            }
            if (scheduler.claim(drivers.getQuick(0), 2048) != 0) {
                throw new AssertionError("expected head ordinal 0");
            }
            for (int i = 0; i < 4; i++) {
                if (scheduler.claim(drivers.getQuick(i), 2048) != MorselScheduler.WAIT) {
                    throw new AssertionError("expected driver " + i + " parked while !canClaimAhead");
                }
            }
            wakeups.clear();
            scheduler.resumeClaims(0, wakeups);
            if (wakeups.size() != 0) {
                throw new AssertionError("expected 0 wakeups before head consumed");
            }
            wakeups.clear();
            scheduler.resumeClaims(1, wakeups);
            if (wakeups.size() != 1 || wakeups.getQuick(0) != drivers.getQuick(0)) {
                throw new AssertionError("expected exactly 1 head wakeup when !canClaimAhead, got " + wakeups.size());
            }
            wakeups.clear();
            scheduler.resumeClaims(1, wakeups);
            if (wakeups.size() != 0) {
                throw new AssertionError("expected 0 duplicate head wakeups before driver 0 claims");
            }

            // Part C: endInput() wakes all parked windowWaiters immediately regardless of window fill.
            canClaimAhead.set(true);
            claimWindow.set(1);
            scheduler.reset(delivery, segRows);
            scheduler.openPhases(1, wakeups);
            wakeups.clear();
            for (int i = 0; i < 4; i++) {
                drivers.getQuick(i).renewTask();
                drivers.getQuick(i).getTask().wakeIfParked();
            }
            if (scheduler.claim(drivers.getQuick(0), 2048) != 0) {
                throw new AssertionError("expected ordinal 0");
            }
            for (int i = 1; i < 4; i++) {
                if (scheduler.claim(drivers.getQuick(i), 2048) != MorselScheduler.WAIT) {
                    throw new AssertionError("expected driver " + i + " parked in windowWaiters");
                }
            }
            scheduler.endInput();
            for (int i = 1; i < 4; i++) {
                if (!drivers.getQuick(i).getTask().isBusy()) {
                    throw new AssertionError("endInput() must wake parked windowWaiter " + i);
                }
            }

            // Part D (C3): fast-path claim exception records failure, sets end=next, wakes all waiters, and respects endInput(ordinal).
            claimWindow.set(1);
            remainingMorsels.set(10);
            isFastClaim.set(true);
            claimCounter.set(0);
            failOnClaim.set(1);
            scheduler.reset(delivery, segRows);
            scheduler.openPhases(1, wakeups);
            wakeups.clear();
            for (int i = 0; i < 4; i++) {
                drivers.getQuick(i).renewTask();
                drivers.getQuick(i).getTask().wakeIfParked();
            }
            if (scheduler.claim(drivers.getQuick(0), 2048) != 0) {
                throw new AssertionError("expected ordinal 0 before fast-path failure");
            }
            for (int i = 1; i < 4; i++) {
                if (scheduler.claim(drivers.getQuick(i), 2048) != MorselScheduler.WAIT) {
                    throw new AssertionError("expected driver " + i + " parked while window=1 full");
                }
            }
            // Advance consumed without waking d1..d3 via wakeDrivers() so they remain parked when d0 hits fastFailure.
            scheduler.resumeClaims(1, wakeups);
            // Re-park d1 so at least one windowWaiter stays parked across d0's fast-path failure.
            if (wakeups.size() != 1) {
                throw new AssertionError("expected 1 wakeup for window=1, got " + wakeups.size());
            }
            final int failOutcome = scheduler.claim(drivers.getQuick(0), 2048);
            if (failOutcome != MorselScheduler.EXHAUSTED) {
                throw new AssertionError("expected EXHAUSTED on fast-path failure, got " + failOutcome);
            }
            if (scheduler.end() != 1) {
                throw new AssertionError("expected end=1 after fast-path failure at ordinal 1, got " + scheduler.end());
            }
            if (scheduler.getFailedMorsel() != 1) {
                throw new AssertionError("expected failedMorsel=1, got " + scheduler.getFailedMorsel());
            }
            for (int i = 2; i < 4; i++) {
                if (!drivers.getQuick(i).getTask().isBusy()) {
                    throw new AssertionError("fast-path claim failure must wake remaining windowWaiter " + i);
                }
            }
            boolean hasThrown = false;
            try {
                scheduler.throwIfFailed();
            } catch (CairoException e) {
                hasThrown = e.getFlyweightMessage().toString().contains("fast claim boom");
            }
            if (!hasThrown) {
                throw new AssertionError("expected fast claim boom from throwIfFailed()");
            }
            scheduler.endInput(1);
            if (scheduler.getFailedMorsel() != -1) {
                throw new AssertionError("endInput(1) must clear failure recorded at ordinal 1");
            }
        } finally {
            CairoException.rethrowCleanupFailure(segment.release(null));
            Misc.free(segment);
        }
    }

    @TestOnly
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
                            // Advance the clock past SLICE_NANOS so the worker-run driver yields on morsel completion.
                            clockTicks.addAndGet(QueryTaskGroup.SLICE_NANOS + 1L);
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
        final SegmentRows segRows = new SegmentRows(input, stages, ChainTraits.ofOperators(new ObjList<>(), 0), new SegmentSpec(), null);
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
            segment.openPhasesForTesting();
            segment.runOnOwner();
            final BatchDriver workerDriver = segment.getDriver(1);
            workerDriver.renewTask();
            workerDriver.getTask().wakeWithoutLaunch();
            // First morsel claim calls segment.signal() at claim time, then completes and yields because
            // clockTicks jumped past SLICE_NANOS. Verify Task.run(false) case YIELDED signals progress again.
            final long versionBefore = segment.getProgressVersionForTesting();
            if (!workerDriver.getTask().tryRun(false)) {
                throw new AssertionError("expected worker driver task to run");
            }
            final long versionAfter = segment.getProgressVersionForTesting();
            // Claim emits 1 signal and case YIELDED emits a second signal (delta >= 2).
            if (versionAfter - versionBefore < 2L) {
                throw new AssertionError(
                        "expected worker driver YIELDED to signal owner progress [before="
                                + versionBefore + ", after=" + versionAfter + ']'
                );
            }
            if (!workerDriver.getTask().isBusy() || workerDriver.getTask().hasEnded()) {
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

    @TestOnly
    public static boolean wakeDriverIfParked(DriverSegment segment, int driverIndex) {
        return segment.getTask(driverIndex).wakeIfParked();
    }
}
