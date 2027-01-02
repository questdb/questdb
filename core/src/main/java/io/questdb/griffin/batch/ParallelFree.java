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

import io.questdb.cairo.sql.async.AsyncQueryProgressState;
import io.questdb.cairo.sql.async.QueryParallelFiberDispatcher;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.continuation.Fiber;
import io.questdb.mp.continuation.FiberDispatchContext;
import io.questdb.mp.continuation.FiberTask;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.IntConsumer;

/**
 * Frees partitioned native operator state in parallel across the query worker pool while the
 * calling thread helps, preventing single-thread close/renew stalls on large GROUP BY, hash join,
 * and window states.
 * <p>
 * Never blocks on saturated fiber slots: the caller drains all remaining parts itself, cancels
 * unstarted worker tasks before they touch native memory, and waits only for tasks already inside
 * {@code freePart} to exit. Must not be called while holding a monitor if the caller is a mounted
 * fiber.
 */
public final class ParallelFree {
    /**
     * Minimum native bytes before launching parallel free tasks; smaller states free faster serially.
     */
    public static final long MIN_BYTES = 1L << 20;
    private static final long PARK_NANOS = 10_000L;
    private static final int SPIN_TURNS = 64;

    private ParallelFree() {
    }

    /**
     * Runs {@code freePart} for every index in {@code [0, partCount)}, using workers from
     * {@code context} when multiple drivers are available and the dispatcher is open. Always
     * executes every index before returning, folding any failure into {@code failure}.
     */
    public static @Nullable Throwable runBestEffort(
            @Nullable SqlExecutionContext context,
            int partCount,
            IntConsumer freePart,
            @Nullable Throwable failure
    ) {
        return runBestEffort(context, Integer.MAX_VALUE, partCount, freePart, failure);
    }

    /**
     * Runs {@code freePart} for every index in {@code [0, partCount)}, capped to at most {@code maxDrivers}
     * drivers (for example, respecting a query's {@code parallel(n)} limit).
     */
    public static @Nullable Throwable runBestEffort(
            @Nullable SqlExecutionContext context,
            int maxDrivers,
            int partCount,
            IntConsumer freePart,
            @Nullable Throwable failure
    ) {
        if (partCount <= 0) {
            return failure;
        }
        if (partCount == 1 || maxDrivers <= 1 || context == null) {
            return runSerial(partCount, freePart, failure);
        }
        final QueryParallelFiberDispatcher dispatcher = context.getCairoEngine().getMessageBus().getQueryParallelFiberDispatcher();
        final int effectiveDrivers = Math.min(maxDrivers, BatchRuntime.executionDriverCount(context));
        return runWithLauncher(dispatcher, effectiveDrivers, partCount, freePart, failure, null);
    }

    /**
     * Test hook for driving saturation, quiescing, and mid-launch error paths without reflection.
     */
    @TestOnly
    public static @Nullable Throwable runBestEffortForTest(
            @Nullable SqlExecutionContext context,
            int partCount,
            IntConsumer freePart,
            @Nullable Throwable failure,
            @Nullable TaskLauncher launcher
    ) {
        if (partCount <= 0) {
            return failure;
        }
        if (partCount == 1 || context == null) {
            return runSerial(partCount, freePart, failure);
        }
        final QueryParallelFiberDispatcher dispatcher = context.getCairoEngine().getMessageBus().getQueryParallelFiberDispatcher();
        final int maxDrivers = BatchRuntime.executionDriverCount(context);
        return runWithLauncher(dispatcher, maxDrivers, partCount, freePart, failure, launcher);
    }

    private static void awaitRunning(ObjList<FreeTask> tasks, AsyncQueryProgressState progress, QueryParallelFiberDispatcher dispatcher) {
        for (int spin = 0; spin < SPIN_TURNS; spin++) {
            if (!hasRunning(tasks)) {
                return;
            }
            Thread.onSpinWait();
        }
        while (true) {
            final long version = progress.getVersion();
            if (!hasRunning(tasks)) {
                return;
            }
            if (!dispatcher.isOwnerParkable() || !dispatcher.awaitProgressWhileDraining(progress, version, null)) {
                if (!hasRunning(tasks)) {
                    return;
                }
                LockSupport.parkNanos(PARK_NANOS);
            }
        }
    }

    private static boolean hasRunning(ObjList<FreeTask> tasks) {
        for (int i = 0, n = tasks.size(); i < n; i++) {
            if (tasks.getQuick(i).isRunning()) {
                return true;
            }
        }
        return false;
    }

    private static @Nullable Throwable runSerial(int partCount, IntConsumer freePart, @Nullable Throwable failure) {
        for (int i = 0; i < partCount; i++) {
            try {
                freePart.accept(i);
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        return failure;
    }

    private static @Nullable Throwable runWithLauncher(
            @Nullable QueryParallelFiberDispatcher dispatcher,
            int maxDrivers,
            int partCount,
            IntConsumer freePart,
            @Nullable Throwable failure,
            @Nullable TaskLauncher launcher
    ) {
        if (dispatcher == null || !dispatcher.hasWorkers() || dispatcher.isQuiescing() || maxDrivers <= 1) {
            return runSerial(partCount, freePart, failure);
        }
        final int workerCount = Math.min(Math.min(maxDrivers, dispatcher.getDriverLimit() + 1) - 1, partCount - 1);
        if (workerCount <= 0) {
            return runSerial(partCount, freePart, failure);
        }

        final Shared shared = new Shared(partCount, freePart, failure);
        final FiberDispatchContext dispatchContext = Fiber.captureParallelDispatchContext();
        final ObjList<FreeTask> tasks = new ObjList<>(workerCount);
        try {
            try {
                for (int i = 0; i < workerCount; i++) {
                    final FreeTask task = new FreeTask(shared);
                    final LaunchResult launched = launcher != null
                            ? launcher.launch(dispatcher, task, dispatchContext)
                            : dispatcher.launchQueryTask(task, dispatchContext);
                    if (launched == LaunchResult.LAUNCHED) {
                        tasks.add(task);
                    } else {
                        task.tryCancelPending();
                        break;
                    }
                }
            } catch (Throwable th) {
                shared.recordFailure(th);
            }
            shared.drain();
        } finally {
            for (int i = 0, n = tasks.size(); i < n; i++) {
                final FreeTask task = tasks.getQuick(i);
                if (task.tryCancelPending()) {
                    task.tryCancel();
                }
            }
            awaitRunning(tasks, shared.progress, dispatcher);
            shared.freePart = null;
        }
        return shared.takeFailure();
    }

    @TestOnly
    @FunctionalInterface
    public interface TaskLauncher {
        LaunchResult launch(QueryParallelFiberDispatcher dispatcher, FiberTask task, FiberDispatchContext dispatchContext);
    }

    private static final class FreeTask extends FiberTask {
        private static final int DONE = 2;
        private static final int PENDING = 0;
        private static final int RUNNING = 1;

        private final Shared shared;
        private final AtomicInteger state = new AtomicInteger(PENDING);

        private FreeTask(Shared shared) {
            this.shared = shared;
        }

        boolean isRunning() {
            return state.get() == RUNNING;
        }

        boolean tryCancelPending() {
            return state.compareAndSet(PENDING, DONE);
        }

        @Override
        protected void onAbandoned() {
            if (state.compareAndSet(PENDING, DONE)) {
                shared.progress.signalProgress();
            }
        }

        @Override
        protected void onError(Throwable th) {
            if (state.compareAndSet(PENDING, DONE)) {
                shared.progress.signalProgress();
            }
        }

        @Override
        protected boolean runStep() {
            if (!state.compareAndSet(PENDING, RUNNING)) {
                return false;
            }
            try {
                shared.drain();
            } finally {
                try {
                    MemoryTracker.detachResourceMemoryCurrentThread();
                } catch (Throwable th) {
                    shared.recordFailure(th);
                } finally {
                    state.set(DONE);
                    shared.progress.signalProgress();
                }
            }
            return false;
        }
    }

    private static final class Shared {
        final AtomicInteger nextPart = new AtomicInteger();
        final int partCount;
        final AsyncQueryProgressState progress = new AsyncQueryProgressState();
        volatile @Nullable IntConsumer freePart;
        private @Nullable Throwable failure;

        private Shared(int partCount, IntConsumer freePart, @Nullable Throwable failure) {
            this.partCount = partCount;
            this.freePart = freePart;
            this.failure = failure;
        }

        void drain() {
            final IntConsumer action = freePart;
            if (action == null) {
                return;
            }
            while (true) {
                final int part = nextPart.getAndIncrement();
                if (part >= partCount) {
                    return;
                }
                try {
                    action.accept(part);
                } catch (Throwable th) {
                    recordFailure(th);
                }
            }
        }

        synchronized void recordFailure(Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }

        synchronized @Nullable Throwable takeFailure() {
            final Throwable f = failure;
            failure = null;
            return f;
        }
    }
}
