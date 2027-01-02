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

package io.questdb.cutlass.text;

import io.questdb.MessageBus;
import io.questdb.cairo.BulkParallelRunner;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.ExecutionCircuitBreaker;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.mp.RingQueue;
import io.questdb.mp.Sequence;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * {@link BulkParallelRunner} backed by {@link MessageBus#getCopyImportQueue()} and
 * {@link CopyImportJob} workers on the shared write worker pool ({@code sharedPoolWrite}).
 * <p>
 * Exclusive producer ownership is enforced by QuestDB's single-slot {@code copyImportRequestQueue}.
 * The caller thread always participates as worker 0 and drains all published helper slots in
 * {@code finally} via {@code collectSeq} + {@code localImportJob.run()} work-stealing, guaranteeing:
 * <ul>
 *   <li>Zero deadlock in 0-worker mode (caller steals and drains all published slots itself).</li>
 *   <li>Strict teardown barrier: {@code collectSeq} cannot observe a slot until its worker has
 *       exited {@link CopyImportTask#runSimdWork()} and called {@code subSeq.done(cursor)}.</li>
 *   <li>Clean queue state after every call (including failure or cancellation) so subsequent
 *       phases can immediately reuse the queue.</li>
 * </ul>
 */
public final class CopyImportParallelRunner implements BulkParallelRunner {
    private final Sequence collectSeq;
    private final @Nullable CopyImportContext importContext;
    private final CopyImportJob localImportJob;
    private final Sequence pubSeq;
    private final RingQueue<CopyImportTask> queue;
    private final int workerCount;

    public CopyImportParallelRunner(
            MessageBus messageBus,
            CopyImportJob localImportJob,
            @Nullable CopyImportContext importContext,
            int workerCount
    ) {
        this(
                messageBus.getCopyImportQueue(),
                messageBus.getCopyImportPubSeq(),
                messageBus.getCopyImportColSeq(),
                localImportJob,
                importContext,
                workerCount
        );
    }

    public CopyImportParallelRunner(
            RingQueue<CopyImportTask> queue,
            Sequence pubSeq,
            Sequence collectSeq,
            CopyImportJob localImportJob,
            @Nullable CopyImportContext importContext,
            int workerCount
    ) {
        this.queue = queue;
        this.pubSeq = pubSeq;
        this.collectSeq = collectSeq;
        this.localImportJob = localImportJob;
        this.importContext = importContext;
        this.workerCount = Math.max(1, workerCount);
    }

    @Override
    public int getMaxWorkers() {
        final int queueCapacity = Math.max(0, queue.getCycle());
        final int maxWithQueue = queueCapacity == Integer.MAX_VALUE ? Integer.MAX_VALUE : queueCapacity + 1;
        return Math.max(1, Math.min(workerCount, maxWithQueue));
    }

    @Override
    public void run(
            int itemCount,
            int maxWorkers,
            IndexedWork work,
            @Nullable ExecutionCircuitBreaker breaker,
            long cancelFlagAddr
    ) {
        if (itemCount <= 0) {
            return;
        }
        final int effectiveWorkers = Math.min(Math.max(1, maxWorkers), getMaxWorkers());
        if (effectiveWorkers <= 1 || itemCount == 1) {
            runSerial(itemCount, work, breaker, cancelFlagAddr);
            return;
        }

        final int helperCount = Math.min(Math.min(effectiveWorkers, itemCount) - 1, queue.getCycle());
        if (helperCount <= 0) {
            runSerial(itemCount, work, breaker, cancelFlagAddr);
            return;
        }

        final Thread callerThread = Thread.currentThread();
        final AtomicInteger nextItem = new AtomicInteger();
        final AtomicBoolean isAborted = new AtomicBoolean();
        final AtomicBoolean isBreakerTripped = new AtomicBoolean();
        final AtomicReference<Throwable> firstFailure = new AtomicReference<>();
        final AtomicReference<Throwable> firstCancellation = new AtomicReference<>();

        final Runnable helperLoop = () -> {
            try {
                while (!isAborted.get()) {
                    if (cancelFlagAddr != 0 && Unsafe.getUnsafe().getByteVolatile(null, cancelFlagAddr) != 0) {
                        isAborted.set(true);
                        return;
                    }
                    final int idx = nextItem.getAndIncrement();
                    if (idx >= itemCount) {
                        return;
                    }
                    try {
                        work.run(idx);
                    } catch (Throwable th) {
                        recordFailureAndCancel(th, isAborted, firstFailure, firstCancellation, cancelFlagAddr);
                        return;
                    }
                }
            } catch (Throwable th) {
                recordFailureAndCancel(th, isAborted, firstFailure, firstCancellation, cancelFlagAddr);
            } finally {
                if (Thread.currentThread() != callerThread) {
                    try {
                        MemoryTracker.detachResourceMemoryCurrentThread();
                    } catch (Throwable th) {
                        recordFailureAndCancel(th, isAborted, firstFailure, firstCancellation, cancelFlagAddr);
                    }
                }
            }
        };

        int publishedCount = 0;
        try {
            for (int i = 0; i < helperCount; i++) {
                final long seq = pubSeq.next();
                if (seq < 0) {
                    break;
                }
                final CopyImportTask task = queue.get(seq);
                task.setChunkIndex(i);
                task.ofSimdWork(importContext, helperLoop);
                pubSeq.done(seq);
                publishedCount++;
            }

            runCallerLoop(
                    itemCount,
                    work,
                    breaker,
                    cancelFlagAddr,
                    nextItem,
                    isAborted,
                    isBreakerTripped,
                    firstFailure,
                    firstCancellation
            );
        } catch (Throwable th) {
            recordFailureAndCancel(th, isAborted, firstFailure, firstCancellation, cancelFlagAddr);
        } finally {
            if (isAborted.get()) {
                setCancelFlag(cancelFlagAddr);
            }
            drainPublishedTasks(
                    publishedCount,
                    breaker,
                    cancelFlagAddr,
                    isAborted,
                    isBreakerTripped,
                    firstFailure,
                    firstCancellation
            );
        }

        rethrowIfFailed(firstFailure, firstCancellation, isBreakerTripped, isAborted, breaker);
    }

    private static void checkBreakerSerial(@Nullable ExecutionCircuitBreaker breaker, long cancelFlagAddr) {
        if (breaker instanceof SqlExecutionCircuitBreaker sqlBreaker) {
            if (sqlBreaker.checkIfTrippedNoThrottle()) {
                setCancelFlag(cancelFlagAddr);
                sqlBreaker.statefulThrowExceptionIfTrippedNoThrottle();
                throw CairoException.queryCancelled();
            }
        } else if (breaker != null && breaker.checkIfTripped()) {
            setCancelFlag(cancelFlagAddr);
            throw CairoException.queryCancelled();
        }
        if (cancelFlagAddr != 0 && Unsafe.getUnsafe().getByteVolatile(null, cancelFlagAddr) != 0) {
            if (breaker instanceof SqlExecutionCircuitBreaker sqlBreaker) {
                sqlBreaker.statefulThrowExceptionIfTrippedNoThrottle();
            }
            throw CairoException.queryCancelled();
        }
    }

    private static boolean isCancellationThrowable(Throwable th) {
        if (th instanceof CairoException ce) {
            return ce.isCancellation() || ce.isInterruption();
        }
        return th instanceof TextImportException tie && tie.isCancelled();
    }

    private static boolean pollBreakerQuietly(
            @Nullable ExecutionCircuitBreaker breaker,
            long cancelFlagAddr,
            AtomicBoolean isAborted,
            AtomicBoolean isBreakerTripped,
            AtomicReference<Throwable> firstFailure,
            AtomicReference<Throwable> firstCancellation
    ) {
        if (breaker == null) {
            return false;
        }
        try {
            final boolean isTripped = breaker instanceof SqlExecutionCircuitBreaker sqlBreaker
                    ? sqlBreaker.checkIfTrippedNoThrottle()
                    : breaker.checkIfTripped();
            if (isTripped) {
                isBreakerTripped.set(true);
                isAborted.set(true);
                setCancelFlag(cancelFlagAddr);
                return true;
            }
        } catch (Throwable th) {
            recordFailureAndCancel(th, isAborted, firstFailure, firstCancellation, cancelFlagAddr);
            return true;
        }
        return false;
    }

    private static void recordFailureAndCancel(
            Throwable th,
            AtomicBoolean isAborted,
            AtomicReference<Throwable> firstFailure,
            AtomicReference<Throwable> firstCancellation,
            long cancelFlagAddr
    ) {
        isAborted.set(true);
        setCancelFlag(cancelFlagAddr);
        if (isCancellationThrowable(th)) {
            firstCancellation.compareAndSet(null, th);
        } else {
            firstFailure.compareAndSet(null, th);
        }
    }

    private static void rethrowIfFailed(
            AtomicReference<Throwable> firstFailure,
            AtomicReference<Throwable> firstCancellation,
            AtomicBoolean isBreakerTripped,
            AtomicBoolean isAborted,
            @Nullable ExecutionCircuitBreaker breaker
    ) {
        final Throwable primary = firstFailure.get();
        if (primary != null) {
            CairoException.rethrowCleanupFailure(primary);
        }
        final Throwable cancellation = firstCancellation.get();
        if (isBreakerTripped.get() || cancellation != null || isAborted.get()) {
            if (breaker instanceof SqlExecutionCircuitBreaker sqlBreaker) {
                sqlBreaker.statefulThrowExceptionIfTrippedNoThrottle();
            }
            if (cancellation != null) {
                CairoException.rethrowCleanupFailure(cancellation);
            }
            throw CairoException.queryCancelled();
        }
    }

    private static void runCallerLoop(
            int itemCount,
            IndexedWork work,
            @Nullable ExecutionCircuitBreaker breaker,
            long cancelFlagAddr,
            AtomicInteger nextItem,
            AtomicBoolean isAborted,
            AtomicBoolean isBreakerTripped,
            AtomicReference<Throwable> firstFailure,
            AtomicReference<Throwable> firstCancellation
    ) {
        while (!isAborted.get()) {
            if (pollBreakerQuietly(breaker, cancelFlagAddr, isAborted, isBreakerTripped, firstFailure, firstCancellation)) {
                return;
            }
            if (cancelFlagAddr != 0 && Unsafe.getUnsafe().getByteVolatile(null, cancelFlagAddr) != 0) {
                isAborted.set(true);
                return;
            }
            final int idx = nextItem.getAndIncrement();
            if (idx >= itemCount) {
                return;
            }
            try {
                work.run(idx);
            } catch (Throwable th) {
                recordFailureAndCancel(th, isAborted, firstFailure, firstCancellation, cancelFlagAddr);
                return;
            }
        }
    }

    private static void runSerial(
            int itemCount,
            IndexedWork work,
            @Nullable ExecutionCircuitBreaker breaker,
            long cancelFlagAddr
    ) {
        for (int i = 0; i < itemCount; i++) {
            checkBreakerSerial(breaker, cancelFlagAddr);
            try {
                work.run(i);
            } catch (Throwable th) {
                setCancelFlag(cancelFlagAddr);
                throw th;
            }
        }
    }

    private static void setCancelFlag(long cancelFlagAddr) {
        if (cancelFlagAddr != 0) {
            Unsafe.getUnsafe().putByteVolatile(null, cancelFlagAddr, (byte) 1);
        }
    }

    private void drainPublishedTasks(
            int publishedCount,
            @Nullable ExecutionCircuitBreaker breaker,
            long cancelFlagAddr,
            AtomicBoolean isAborted,
            AtomicBoolean isBreakerTripped,
            AtomicReference<Throwable> firstFailure,
            AtomicReference<Throwable> firstCancellation
    ) {
        int collected = 0;
        while (collected < publishedCount) {
            final long cursor = collectSeq.next();
            if (cursor >= 0) {
                final CopyImportTask task = queue.get(cursor);
                task.clear();
                collectSeq.done(cursor);
                collected++;
            } else if (!localImportJob.run()) {
                if (!isAborted.get()) {
                    pollBreakerQuietly(breaker, cancelFlagAddr, isAborted, isBreakerTripped, firstFailure, firstCancellation);
                }
                Os.pause();
            }
        }
    }
}
