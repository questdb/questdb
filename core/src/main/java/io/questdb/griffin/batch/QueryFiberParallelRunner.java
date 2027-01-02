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

import io.questdb.cairo.BulkParallelRunner;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.ExecutionCircuitBreaker;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.async.AsyncQueryProgressState;
import io.questdb.cairo.sql.async.QueryParallelFiberDispatcher;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.continuation.Fiber;
import io.questdb.mp.continuation.FiberDispatchContext;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.FiberRuntimeState;
import io.questdb.mp.continuation.FiberTask;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.std.MemoryTracker;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

/**
 * {@link BulkParallelRunner} backed by {@link QueryParallelFiberDispatcher} on the shared query
 * worker pool ({@code sharedPoolQuery}).
 * <p>
 * Follows the exact teardown and fiber-parking invariants of {@link ParallelFree}:
 * <ul>
 *   <li>Caller always participates as worker 0 (zero deadlock in 0-worker or saturated modes).</li>
 *   <li>Zero-allocation serial fast path when {@code effectiveWorkers <= 1 || itemCount <= 1}.</li>
 *   <li>Helper fibers detach thread-local {@link MemoryTracker} state in {@code finally} before
 *       marking completion and signaling the owner.</li>
 *   <li>Teardown barrier in {@code finally} cancels unstarted helpers and waits for every running
 *       helper to exit before returning or rethrowing, using
 *       {@link QueryParallelFiberDispatcher#awaitProgressWhileDraining} when the owner is a
 *       parkable fiber so carrier threads never starve helper fibers.</li>
 * </ul>
 */
public final class QueryFiberParallelRunner implements BulkParallelRunner {
    private static final long PARK_NANOS = 10_000L;
    private static final int SPIN_TURNS = 64;

    private final @Nullable SqlExecutionContext context;
    private final @Nullable QueryParallelFiberDispatcher dispatcher;
    private final int explicitMaxWorkers;
    private final @Nullable TaskLauncher launcher;

    public QueryFiberParallelRunner(SqlExecutionContext context) {
        this(context.getCairoEngine(), context);
    }

    public QueryFiberParallelRunner(CairoEngine engine, SqlExecutionContext context) {
        this.dispatcher = engine.getMessageBus().getQueryParallelFiberDispatcher();
        this.context = context;
        this.explicitMaxWorkers = -1;
        this.launcher = null;
    }

    public QueryFiberParallelRunner(@Nullable QueryParallelFiberDispatcher dispatcher, int maxWorkers) {
        this(dispatcher, maxWorkers, null);
    }

    @TestOnly
    public QueryFiberParallelRunner(
            @Nullable QueryParallelFiberDispatcher dispatcher,
            int maxWorkers,
            @Nullable TaskLauncher launcher
    ) {
        this.dispatcher = dispatcher;
        this.context = null;
        this.explicitMaxWorkers = Math.max(1, maxWorkers);
        this.launcher = launcher;
    }

    @Override
    public int getMaxWorkers() {
        final int budget = resolveDriverBudget();
        if (dispatcher == null || !dispatcher.hasWorkers() || dispatcher.isQuiescing() || budget <= 1) {
            return 1;
        }
        return Math.max(1, Math.min(budget, dispatcher.getDriverLimit() + 1));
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

        final QueryParallelFiberDispatcher activeDispatcher = this.dispatcher;
        if (activeDispatcher == null) {
            runSerial(itemCount, work, breaker, cancelFlagAddr);
            return;
        }

        final int helperCount = Math.min(effectiveWorkers, itemCount) - 1;
        if (helperCount <= 0) {
            runSerial(itemCount, work, breaker, cancelFlagAddr);
            return;
        }

        final WorkGroup group = new WorkGroup(itemCount, work, cancelFlagAddr);
        final FiberDispatchContext dispatchContext = Fiber.captureParallelDispatchContext();
        final ObjList<WorkerTask> tasks = new ObjList<>(helperCount);
        try {
            try {
                for (int i = 0; i < helperCount; i++) {
                    final WorkerTask task = new WorkerTask(group);
                    final LaunchResult launched = launcher != null
                            ? launcher.launch(activeDispatcher, task, dispatchContext)
                            : activeDispatcher.launchQueryTask(task, dispatchContext);
                    if (launched == LaunchResult.LAUNCHED) {
                        tasks.add(task);
                    } else {
                        task.tryCancelPending();
                        break;
                    }
                }
            } catch (Throwable th) {
                group.recordFailureAndCancel(th);
            }

            group.drainOnCaller(breaker);
        } finally {
            if (group.isAborted.get()) {
                setCancelFlag(cancelFlagAddr);
            }
            for (int i = 0, n = tasks.size(); i < n; i++) {
                final WorkerTask task = tasks.getQuick(i);
                if (task.tryCancelPending()) {
                    task.tryCancel();
                }
            }
            awaitRunning(tasks, group, activeDispatcher, breaker);
            group.work = null;
        }

        rethrowIfFailed(group, breaker);
    }

    private static void awaitRunning(
            ObjList<WorkerTask> tasks,
            WorkGroup group,
            QueryParallelFiberDispatcher dispatcher,
            @Nullable ExecutionCircuitBreaker breaker
    ) {
        for (int spin = 0; spin < SPIN_TURNS; spin++) {
            if (!hasRunning(tasks)) {
                return;
            }
            pollBreakerDuringDrain(breaker, group);
            Thread.onSpinWait();
        }
        while (true) {
            final long version = group.progress.getVersion();
            if (!hasRunning(tasks)) {
                return;
            }
            pollBreakerDuringDrain(breaker, group);
            // Pass sqlBreaker only before abort is observed so cancellation wakes a parked
            // owner fiber without spinning once the workers have been signalled to cancel.
            final SqlExecutionCircuitBreaker drainBreaker =
                    (!group.isAborted.get() && breaker instanceof SqlExecutionCircuitBreaker sb)
                            ? sb
                            : null;
            if (!dispatcher.isOwnerParkable()
                    || !dispatcher.awaitProgressWhileDraining(group.progress, version, drainBreaker)) {
                if (!hasRunning(tasks)) {
                    return;
                }
                LockSupport.parkNanos(PARK_NANOS);
            }
        }
    }

    private static void checkBreakerSerial(@Nullable ExecutionCircuitBreaker breaker, long cancelFlagAddr) {
        if (breaker instanceof SqlExecutionCircuitBreaker sqlBreaker) {
            if (sqlBreaker.checkIfTrippedOrYield()) {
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

    private static boolean hasRunning(ObjList<WorkerTask> tasks) {
        for (int i = 0, n = tasks.size(); i < n; i++) {
            if (tasks.getQuick(i).isRunning()) {
                return true;
            }
        }
        return false;
    }

    private static boolean isCancellationThrowable(Throwable th) {
        return th instanceof CairoException ce && (ce.isCancellation() || ce.isInterruption());
    }

    private static void pollBreakerDuringDrain(@Nullable ExecutionCircuitBreaker breaker, WorkGroup group) {
        if (breaker == null || group.isAborted.get()) {
            return;
        }
        try {
            final boolean isTripped = breaker instanceof SqlExecutionCircuitBreaker sqlBreaker
                    ? sqlBreaker.checkIfTrippedNoThrottle()
                    : breaker.checkIfTripped();
            if (isTripped) {
                group.markBreakerTripped();
            }
        } catch (Throwable th) {
            group.recordFailureAndCancel(th);
        }
    }

    private static void rethrowIfFailed(WorkGroup group, @Nullable ExecutionCircuitBreaker breaker) {
        final Throwable primary = group.firstFailure.get();
        if (primary != null) {
            CairoException.rethrowCleanupFailure(primary);
        }
        final Throwable cancellation = group.firstCancellation.get();
        if (group.isBreakerTripped.get() || cancellation != null || group.isAborted.get()) {
            if (breaker instanceof SqlExecutionCircuitBreaker sqlBreaker) {
                sqlBreaker.statefulThrowExceptionIfTrippedNoThrottle();
            }
            if (cancellation != null) {
                CairoException.rethrowCleanupFailure(cancellation);
            }
            throw CairoException.queryCancelled();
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
            if (i + 1 < itemCount) {
                WorkGroup.yieldIfContended();
            }
        }
    }

    private static void setCancelFlag(long cancelFlagAddr) {
        if (cancelFlagAddr != 0) {
            Unsafe.getUnsafe().putByteVolatile(null, cancelFlagAddr, (byte) 1);
        }
    }

    private int resolveDriverBudget() {
        return context != null ? BatchRuntime.executionDriverCount(context) : explicitMaxWorkers;
    }

    @TestOnly
    @FunctionalInterface
    public interface TaskLauncher {
        LaunchResult launch(QueryParallelFiberDispatcher dispatcher, FiberTask task, FiberDispatchContext dispatchContext);
    }

    private static final class WorkGroup {
        final long cancelFlagAddr;
        final AtomicReference<Throwable> firstCancellation = new AtomicReference<>();
        final AtomicReference<Throwable> firstFailure = new AtomicReference<>();
        final AtomicBoolean isAborted = new AtomicBoolean();
        final AtomicBoolean isBreakerTripped = new AtomicBoolean();
        final int itemCount;
        final AtomicInteger nextItem = new AtomicInteger();
        final AsyncQueryProgressState progress = new AsyncQueryProgressState();
        volatile @Nullable IndexedWork work;

        private WorkGroup(int itemCount, IndexedWork work, long cancelFlagAddr) {
            this.itemCount = itemCount;
            this.work = work;
            this.cancelFlagAddr = cancelFlagAddr;
        }

        void drainOnCaller(@Nullable ExecutionCircuitBreaker breaker) {
            final IndexedWork action = work;
            if (action == null) {
                return;
            }
            while (!isAborted.get()) {
                if (checkBreakerQuietly(breaker)) {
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
                    action.run(idx);
                } catch (Throwable th) {
                    recordFailureAndCancel(th);
                    return;
                }
                if (nextItem.get() < itemCount && !isAborted.get()) {
                    yieldIfContended();
                }
            }
        }

        void drainOnHelper() {
            final IndexedWork action = work;
            if (action == null) {
                return;
            }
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
                    action.run(idx);
                } catch (Throwable th) {
                    recordFailureAndCancel(th);
                    return;
                }
                if (nextItem.get() < itemCount && !isAborted.get()) {
                    yieldIfContended();
                }
            }
        }

        private static void yieldIfContended() {
            if (!Fiber.isMounted() || !SuspensionScope.isFiberMode()) {
                return;
            }
            final FiberRuntime runtime = Fiber.currentRuntime();
            if (runtime != null && runtime.state() == FiberRuntimeState.OPEN && runtime.hasQueuedWorkForCurrentOwner()) {
                Fiber.yieldCooperatively();
            }
        }

        void markBreakerTripped() {
            isBreakerTripped.set(true);
            isAborted.set(true);
            setCancelFlag(cancelFlagAddr);
        }

        void recordFailureAndCancel(Throwable th) {
            isAborted.set(true);
            setCancelFlag(cancelFlagAddr);
            if (isCancellationThrowable(th)) {
                firstCancellation.compareAndSet(null, th);
            } else {
                firstFailure.compareAndSet(null, th);
            }
        }

        private boolean checkBreakerQuietly(@Nullable ExecutionCircuitBreaker breaker) {
            if (breaker == null) {
                return false;
            }
            try {
                final boolean isTripped = breaker instanceof SqlExecutionCircuitBreaker sqlBreaker
                        ? sqlBreaker.checkIfTrippedOrYield()
                        : breaker.checkIfTripped();
                if (isTripped) {
                    markBreakerTripped();
                    return true;
                }
            } catch (Throwable th) {
                recordFailureAndCancel(th);
                return true;
            }
            return false;
        }
    }

    private static final class WorkerTask extends FiberTask {
        private static final int CANCELLED = 3;
        private static final int DONE = 2;
        private static final int PENDING = 0;
        private static final int RUNNING = 1;

        private final WorkGroup group;
        private final AtomicInteger state = new AtomicInteger(PENDING);

        private WorkerTask(WorkGroup group) {
            this.group = group;
        }

        boolean isRunning() {
            return state.get() == RUNNING;
        }

        boolean tryCancelPending() {
            return state.compareAndSet(PENDING, CANCELLED);
        }

        @Override
        protected void onAbandoned() {
            if (state.compareAndSet(PENDING, CANCELLED)) {
                group.progress.signalProgress();
            }
        }

        @Override
        protected void onError(Throwable th) {
            group.recordFailureAndCancel(th);
            if (state.compareAndSet(PENDING, CANCELLED)) {
                group.progress.signalProgress();
            }
        }

        @Override
        protected boolean runStep() {
            if (!state.compareAndSet(PENDING, RUNNING)) {
                return false;
            }
            try {
                group.drainOnHelper();
            } catch (Throwable th) {
                group.recordFailureAndCancel(th);
            } finally {
                try {
                    MemoryTracker.detachResourceMemoryCurrentThread();
                } catch (Throwable th) {
                    group.recordFailureAndCancel(th);
                } finally {
                    state.set(DONE);
                    group.progress.signalProgress();
                }
            }
            return false;
        }
    }
}
