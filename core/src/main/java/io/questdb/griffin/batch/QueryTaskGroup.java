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

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.async.AsyncQueryProgressState;
import io.questdb.cairo.sql.async.QueryParallelFiberDispatcher;
import io.questdb.cairo.sql.async.QueryParallelOwnerLoop;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.continuation.Fiber;
import io.questdb.mp.continuation.FiberDispatchContext;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.FiberRuntimeState;
import io.questdb.mp.continuation.FiberTask;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.Misc;
import io.questdb.std.datetime.NanosecondClock;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The tasks of an execution that run on fibers of the query's runtime, see {@link QueryParallelFiberDispatcher},
 * while their owner runs on its own thread those that are ready: the drivers of a segment, see {@link DriverSegment}.
 * Each execution binds the group to the dispatcher of its engine, see {@link #bind}; the group launches its tasks, and
 * handles a task the runtime does not run by one rule, see {@link #refuse}. The owner helps the tasks that are ready, see
 * {@link #help}, and waits for their progress through one {@link ProgressWait}.
 */
abstract class QueryTaskGroup {
    // how long a fiber owner keeps its worker when sibling work waits on the same worker
    static final long OWNER_YIELD_INTERVAL_NANOS = 1_000_000L;
    // how long a task, or an owner that is a fiber, keeps its worker before it yields to the others that wait for it
    static final long SLICE_NANOS = 10_000_000L;
    // brief spin before parking in stopTasks() to catch drivers already exiting Task.leave()
    private static final int OWNER_STOP_SPIN_BATCH = 32;
    private static final long OWNER_STOP_SPIN_NANOS = 4_000L;
    private final AtomicInteger activeRunners = new AtomicInteger();
    private final QueryParallelOwnerLoop ownerLoop = new QueryParallelOwnerLoop();
    private final AsyncQueryProgressState progressState = new AsyncQueryProgressState();
    private final ProgressWait progress = new ProgressWait(progressState);
    // what the execution measures as EXPLAIN ANALYZE runs it, or null
    private @Nullable PlanAnalysis analysis;
    private SqlExecutionCircuitBreaker circuitBreaker;
    private @Nullable FiberDispatchContext dispatchContext;
    private @Nullable QueryParallelFiberDispatcher dispatcher;
    // the owner returned to the task of a driver at its last check whether to yield: it takes a step before it does again
    private boolean hasHandedOver;
    private boolean hasWorkers;
    // the owner is a fiber of the dispatcher's runtime, which drains the tasks it refuses, see #refuse
    private boolean isOwnerOnRuntime;
    private volatile boolean isStopping;
    private NanosecondClock nanoClock;
    // the step of the plan the tasks work for, see #bindStep
    private int step;
    // a test hook, see BatchTestHooks#setStopWaitObserver
    private @Nullable Runnable stopWaitObserver;

    /**
     * Whether an owner in {@code context} that runs work beside other for a driver, which could go on, returns to the task of
     * the driver instead, see {@link #yieldIfDue()}: its fiber kept the worker for a slice.
     */
    static boolean isHandOverDue(SqlExecutionContext context) {
        final CairoEngine engine = context.getCairoEngine();
        final QueryParallelFiberDispatcher dispatcher = engine.getMessageBus().getQueryParallelFiberDispatcher();
        return dispatcher != null && dispatcher.isOwnerParkable() && canHandOver()
                && Fiber.current().isSliceOver(engine.getConfiguration().getNanosecondClock().getTicks(), ownerSlice());
    }

    static long ownerSlice() {
        final FiberRuntime runtime = Fiber.currentRuntime();
        return runtime != null && runtime.hasQueuedWorkForCurrentOwner()
                ? OWNER_YIELD_INTERVAL_NANOS
                : SLICE_NANOS;
    }

    /**
     * Whether the owner runs a driver of another segment and can return to its task: a runtime that drains its fibers takes
     * no more waits, and would cancel the query.
     */
    private static boolean canHandOver() {
        return SideWork.isInDriver() && Fiber.currentRuntime().state() == FiberRuntimeState.OPEN;
    }

    /**
     * The failure that ends an execution whose task the runtime does not run, or null when its owner runs the task
     * itself: a runtime that takes no more work cancels an owner that is not one of its own fibers, as legacy's dispatch
     * does, and still drains the fibers that are.
     */
    private static @Nullable CairoException launchFailure(LaunchResult result, boolean isOwnerOnRuntime) {
        return switch (result) {
            case LAUNCHED -> null;
            case QUIESCING, TERMINAL -> isOwnerOnRuntime ? null : CairoException.queryCancelled();
            default ->
                    CairoException.critical(0).put("cannot launch query task [result=").put(result.getMetricLabel()).put(']');
        };
    }

    /**
     * Waits for the progress of the tasks after the version {@link #observe} read, see {@link ProgressWait#await},
     * unless a task waits for the owner, which runs it and returns: a task the runtime runs on no fiber for now, see
     * {@link #runStalled}, runs on the owner, with a task-wait sink as without one, since no fiber may run it.
     * Otherwise an owner with a task-wait sink returns with saved state, and a fiber, or a thread whose tasks signal
     * their progress as {@code isEventBound} tells, waits in place. A thread whose tasks may progress without a signal
     * checks the circuit breaker and waits in place briefly, see {@link ProgressWait#awaitBriefly}, so it neither
     * misses such progress for long nor spins on a core. While the dispatcher quiesces, the owner runs the tasks the
     * runtime refuses and finishes the query, see {@link #launchFailure}: it pauses between them rather than arm a wait
     * that the runtime's shutdown would fire as a cancellation.
     */
    final void awaitProgress(boolean isEventBound) {
        if (runStalled()) {
            return;
        }
        final boolean isOwnerRuntimeQuiescing = TaskWait.current() == null
                && Fiber.isMounted()
                && Fiber.currentRuntime().state() != FiberRuntimeState.OPEN;
        if (!isOwnerRuntimeQuiescing && (TaskWait.current() != null || ownerLoop.isOwnerParkable() || isEventBound)) {
            progress.await();
        } else {
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
            if (isOwnerRuntimeQuiescing || (dispatcher != null && dispatcher.isQuiescing())) {
                ownerLoop.pause();
            } else {
                progress.awaitBriefly();
            }
        }
    }

    /**
     * Binds the tasks of an execution in {@code context} to the dispatcher of its engine: they launch on workers of its
     * runtime unless the execution runs on one thread, the runtime has no workers or the engine has no dispatcher, and
     * then the owner runs them.
     */
    final void bind(SqlExecutionContext context) {
        dispatcher = context.getCairoEngine().getMessageBus().getQueryParallelFiberDispatcher();
        hasWorkers = dispatcher != null && dispatcher.hasWorkers() && BatchRuntime.executionDriverCount(context) > 1;
        dispatchContext = Fiber.captureParallelDispatchContext();
        isOwnerOnRuntime = dispatcher != null && dispatcher.isCurrentFiberOwned();
        analysis = PlanAnalysis.of(context);
        circuitBreaker = context.getCircuitBreaker();
        ownerLoop.of(dispatcher, circuitBreaker, progressState);
        progress.of(context);
        nanoClock = context.getCairoEngine().getConfiguration().getNanosecondClock();
        hasHandedOver = false;
        stopWaitObserver = context.getCairoEngine().getBatchTestHooks().getStopWaitObserver();
    }

    /**
     * Lightweight bind for a single-driver execution that runs directly on the owner thread without tasks or progress waits.
     */
    final void bindAlone(SqlExecutionContext context) {
        dispatcher = context.getCairoEngine().getMessageBus().getQueryParallelFiberDispatcher();
        hasWorkers = false;
        dispatchContext = null;
        isOwnerOnRuntime = false;
        analysis = null;
        circuitBreaker = context.getCircuitBreaker();
        progress.of(context);
        nanoClock = context.getCairoEngine().getConfiguration().getNanosecondClock();
        hasHandedOver = false;
        stopWaitObserver = null;
    }

    final @Nullable Throwable closeProgress(@Nullable Throwable failure) {
        if (progress.isRegistered()) {
            try {
                progress.close();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        return failure;
    }

    /**
     * As EXPLAIN ANALYZE runs the execution, has the tasks that start next work for the step of the group's owner, or,
     * where that shows none of its own, for the step that starts them, see {@link PlanAnalysis}.
     */
    final void bindStep() {
        if (analysis != null) {
            final int own = analysis.stepOf(this);
            step = own >= 0 ? own : analysis.currentStep();
        }
    }

    /**
     * Checks the circuit breaker, and lets a fiber owner yield to others, see {@link #yieldIfDue()}, before it runs the
     * next step of an execution without tasks.
     */
    final void checkAlone() {
        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        yieldIfDue();
    }

    final boolean isOwnerParkable() {
        return dispatcher != null && dispatcher.isOwnerParkable();
    }

    @TestOnly
    final long getProgressVersionForTesting() {
        return progressState.getVersion();
    }

    abstract Task getTask(int index);

    /**
     * The tasks of the open execution, which the owner helps and stops.
     */
    abstract int getTaskCount();

    final void enterRun() {
        activeRunners.incrementAndGet();
    }

    final void exitRun() {
        if (activeRunners.decrementAndGet() == 0 && (isStopping || !isLaunching())) {
            signal();
        }
    }

    @TestOnly
    public int getActiveRunnersForTesting() {
        return activeRunners.get();
    }

    final boolean hasActiveRunners() {
        return activeRunners.get() != 0;
    }

    final boolean hasWorkers() {
        return hasWorkers;
    }

    final @Nullable FiberRuntime getDispatcherRuntime() {
        return dispatcher != null ? dispatcher.getRuntime() : null;
    }

    final boolean isDispatcherQuiescing() {
        return dispatcher != null && dispatcher.isQuiescing();
    }

    /**
     * Whether only the owner runs the tasks of the execution, of a runtime that still takes work, if any.
     */
    final boolean isOwnerOnly() {
        return !hasWorkers && (dispatcher == null || !dispatcher.isQuiescing());
    }

    /**
     * Runs on the owner's thread a task of the group that is ready: true when it ran one.
     */
    final boolean help() {
        return help(false);
    }

    /**
     * Whether the group launches its tasks and lets a runner claim them; false lets them stay ready.
     */
    boolean isLaunching() {
        return true;
    }

    /**
     * Launches {@code task}, which is ready, on the runtime, or leaves it to the owner, which runs the tasks of a runtime
     * without workers; a launch the runtime refuses goes as {@link #refuse} says. Never throws, since an event callback
     * may call it.
     */
    final void launch(Task task) {
        final QueryParallelFiberDispatcher dispatcher = this.dispatcher;
        if (dispatcher == null || !isLaunching()) {
            return;
        }
        final LaunchResult result = hasWorkers ? dispatcher.launchQueryTask(task, dispatchContext)
                : dispatcher.isQuiescing() ? LaunchResult.QUIESCING : LaunchResult.LAUNCHED;
        if (result != LaunchResult.LAUNCHED) {
            refuse(task, result);
        }
    }

    /**
     * Reads the progress version, which the owner does before it checks whether it can go on.
     */
    final void observe() {
        progress.observe();
        ownerLoop.observeProgress();
    }

    /**
     * Subclasses override this hook to flush deferred work before {@link #yieldIfDue()} yields or hands over the owner fiber.
     */
    void onBeforeOwnerYield() {
    }

    /**
     * Ends the wait the owner registered before it returned with saved state, if any, and fails when the query was
     * cancelled meanwhile.
     */
    final void resume() {
        progress.resume();
    }

    /**
     * Runs on the owner's thread a task of the group that the runtime runs on no fiber for now, as it waits for a fiber
     * slot or the runtime refused it: true when it ran one. A task the runtime will run stays the runtime's.
     */
    private boolean runStalled() {
        return help(true);
    }

    /**
     * Runs every task on the owner from now on: the execution launches no more.
     */
    final void runOnOwner() {
        hasWorkers = false;
    }

    /**
     * Signals the progress of the tasks to the owner, from any thread.
     */
    final void signal() {
        progressState.signalProgress();
    }

    /**
     * Ends every task that no run holds, and returns {@code failure} with what ending them raised.
     */
    final @Nullable Throwable stopIdleTasks(@Nullable Throwable failure) {
        for (int i = 0, n = getTaskCount(); i < n; i++) {
            try {
                getTask(i).stop();
            } catch (Throwable th) {
                // the task has ended all the same
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        return failure;
    }

    /**
     * Ends the wait the owner registered, if any, stops every task of the execution and waits in place until no run holds
     * one, whatever fails, as the caller frees what the runs use: a run of a stopped task signals the progress as it
     * leaves, see {@link Task#leave}. Returns {@code failure} with what the stops raised.
     */
    final @Nullable Throwable stopTasks(@Nullable Throwable failure) {
        isStopping = true;
        try {
            try {
                progress.close();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            while (true) {
                progress.observe();
                failure = stopIdleTasks(failure);
                if (hasEnded()) {
                    return failure;
                }
                if (stopWaitObserver != null) {
                    stopWaitObserver.run();
                } else if (hasWorkers && TaskWait.current() == null && !isOwnerParkable() && spinForStop()) {
                    continue;
                }
                progress.drain();
            }
        } finally {
            isStopping = false;
        }
    }

    /**
     * Unbinds the execution from the dispatcher, see {@link #bind}.
     */
    final void unbind() {
        analysis = null;
        dispatcher = null;
        dispatchContext = null;
    }

    /**
     * Lets an owner that is a fiber yield, once the fiber kept its worker for {@link #OWNER_YIELD_INTERVAL_NANOS}
     * (when sibling work waits on the same worker) or {@link #SLICE_NANOS} otherwise, to the others that share the
     * worker, such as the connections of a server: an execution whose owner delivers no row for long, as it helps
     * or reads a long input, would keep the worker from all of them otherwise. The executions that the fiber owns share the
     * slice, see {@link Fiber#isSliceOver}. Call it where the owner could wait as well. An owner on a thread of its own has
     * no one to yield to.
     * <p>
     * The owner may run a driver of another segment, which holds the claim that the other drivers of the segment wait for.
     * It then returns to the task of that driver with saved state, so that any worker can go on with the claim, and the
     * owner of that segment, whose slice is over as well, yields. Work beside other that the owner returns through has to
     * return as well, see {@link #isHandOverDue}.
     */
    final void yieldIfDue() {
        // read here: the mode may have changed since the execution opened, as a statement that keeps a lock cannot suspend
        if (dispatcher == null || !dispatcher.isOwnerParkable()) {
            return;
        }
        final int caller = analysis != null ? analysis.enterWait() : 0;
        try {
            final Fiber fiber = Fiber.current();
            long now = nanoClock.getTicks();
            final long mountVersion = fiber.getMountVersion();
            Fiber.pollMountedDispatchTicket();
            final long sliceNanos = ownerSlice();
            if (fiber.getMountVersion() != mountVersion) {
                final long resumedAt = nanoClock.getTicks();
                fiber.carrySliceAcrossPreemption(mountVersion, now, resumedAt, sliceNanos);
                now = resumedAt;
            }
            final boolean isResumed = hasHandedOver;
            hasHandedOver = false;
            if (!fiber.isSliceOver(now, sliceNanos)) {
                return;
            }
            if (!canHandOver()) {
                onBeforeOwnerYield();
                Fiber.yieldCooperatively();
                fiber.beginSlice(nanoClock.getTicks());
            } else if (!isResumed) {
                onBeforeOwnerYield();
                hasHandedOver = true;
                yieldToSink();
            }
        } finally {
            if (analysis != null) {
                analysis.leave(caller);
            }
        }
    }

    /**
     * Returns with saved state through the task-wait sink in scope with a wait that fires as it registers: an owner that
     * could go on lets the sink's owner do its other work first.
     */
    final void yieldToSink() {
        progress.yieldToSink();
    }

    private boolean hasEnded() {
        for (int i = 0, n = getTaskCount(); i < n; i++) {
            if (!getTask(i).hasEnded()) {
                return false;
            }
        }
        return activeRunners.get() == 0;
    }

    private boolean help(boolean isStalledOnly) {
        for (int i = 0, n = getTaskCount(); i < n; i++) {
            final Task task = getTask(i);
            if ((!isStalledOnly || task.isStalled) && task.tryRun(true)) {
                return true;
            }
        }
        return false;
    }

    /**
     * The runtime does not run {@code task} as {@code result} says: the owner runs it, as it does a task that waits for a
     * fiber slot, or the task fails, as {@link #launchFailure} decides.
     */
    private void refuse(Task task, LaunchResult result) {
        final CairoException failure = launchFailure(result, isOwnerOnRuntime);
        if (failure == null) {
            task.isStalled = true;
            signal();
        } else {
            task.fail(failure);
        }
    }

    private boolean spinForStop() {
        final long start = System.nanoTime();
        do {
            for (int i = 0; i < OWNER_STOP_SPIN_BATCH; i++) {
                if (hasEnded() || progress.hasChanged()) {
                    return true;
                }
                Thread.onSpinWait();
            }
        } while (System.nanoTime() - start < OWNER_STOP_SPIN_NANOS);
        return false;
    }

    /**
     * A task of a group, which one runner at a time runs: a fiber of the runtime or the owner. Its run claim is a state
     * of its own beside the runtime's schedule state, see {@link FiberTask}, for two reasons. The owner runs a ready task
     * that the runtime holds for a fiber, as one waits in the runtime's queue for a fiber slot: the runtime's state is
     * owned then, and only the runtime's dispatch may run it. And a launch while a run holds the task, which the runtime
     * drops, must still run it again, which the run that parks the task does, see {@link #onParked}. The runtime parks
     * the task after each run, so a task stays launchable. States: ready, which any runner may claim; running, which one
     * runner holds; idle, waiting for a waker of the group; waiting, for a wait the task registered; and done. A run
     * that registered a wait arms it before the task waits, and holds the task meanwhile: arming, or woken when the wait
     * fired as the run armed it.
     */
    @SuppressWarnings("unused")
    abstract static class TaskLhsPadding extends FiberTask {
        long p00, p01, p02, p03, p04, p05, p06, p07;
        long p08, p09, p10, p11, p12, p13, p14, p15;
    }

    abstract static class TaskStateFields extends TaskLhsPadding {
        // Hot cross-core state/isStalled fields isolated between TaskLhsPadding and TaskRhsPadding
        volatile int state = Task.DONE;
        // the runtime runs the task on no fiber for now, see QueryTaskGroup#runStalled()
        volatile boolean isStalled;
    }

    @SuppressWarnings("unused")
    abstract static class TaskRhsPadding extends TaskStateFields {
        long p16, p17, p18, p19, p20, p21, p22, p23;
        long p24, p25, p26, p27, p28, p29, p30, p31;
    }

    abstract static class Task extends TaskRhsPadding {
        static final int DONE = 0;
        static final int IDLE = 1;
        static final int READY = 2;
        static final int RUNNING = 3;
        static final int WAITING = 4;
        private static final int ARMING = 5;
        private static final int WOKEN = 6;
        static final int IDLE_KEEPING_PAGES = 7;
        private static final VarHandle STATE;

        static {
            try {
                STATE = MethodHandles.lookup().findVarHandle(TaskStateFields.class, "state", int.class);
            } catch (ReflectiveOperationException e) {
                throw new ExceptionInInitializerError(e);
            }
        }

        private final QueryTaskGroup group;

        Task(QueryTaskGroup group) {
            this.group = group;
        }

        /**
         * Fails the task while it is ready, with {@code failure}, which no run of it raised: the runtime did not run it, or
         * failed to. A runner that holds it, or a later one, goes on instead.
         */
        final void fail(Throwable failure) {
            if (STATE.compareAndSet(this, READY, RUNNING)) {
                group.enterRun();
                try {
                    recordFailure(failure);
                } finally {
                    try {
                        leave(DONE);
                    } finally {
                        group.exitRun();
                    }
                }
            }
        }

        final boolean hasEnded() {
            return state == DONE;
        }

        /**
         * Whether the task runs, or will without a waker of the group.
         */
        final boolean isBusy() {
            final int current = state;
            return current != DONE && current != IDLE && current != IDLE_KEEPING_PAGES;
        }

        final boolean isRunning() {
            return isOwnedByRun(state);
        }

        final boolean isWaiting() {
            return state == WAITING;
        }

        /**
         * Launches the task while it is ready.
         */
        final void launchIfReady() {
            if (state == READY) {
                group.launch(this);
            }
        }

        /**
         * Parks the task until a waker of the group wakes it, see {@link #wakeIfParked()}. A run that parks its task does
         * it under the lock of the waker, and touches no state of it afterwards.
         */
        final void park() {
            state = IDLE;
        }

        /**
         * Parks the task while retaining decoded pages in {@link ReadyGather} or {@link OrderedGather}, allowing
         * in-place page eviction to claim only this state without disturbing {@link #IDLE} waits in other coordinators.
         */
        final void parkKeepingPages() {
            state = IDLE_KEEPING_PAGES;
        }

        /**
         * Claims exclusive {@link #RUNNING} ownership from {@code from} for in-place page eviction.
         */
        final boolean tryClaim(int from) {
            return STATE.compareAndSet(this, from, RUNNING);
        }

        /**
         * Ends the task, whatever its {@link #onStop} raises, unless a run holds it: the run observes the stop at its next
         * check and signals the progress as it leaves, see {@link #leave}.
         */
        final void stop() {
            while (true) {
                final int current = state;
                if (current == DONE || isOwnedByRun(current)) {
                    return;
                }
                if (STATE.compareAndSet(this, current, RUNNING)) {
                    try {
                        onStop();
                    } finally {
                        leave(DONE);
                        tryCancel();
                    }
                    return;
                }
            }
        }

        /**
         * Claims a run of the task while it is ready and the group launches, and runs it on the caller: true when it
         * ran. {@code isOwner}: the owner runs it, not a fiber of the runtime.
         */
        final boolean tryRun(boolean isOwner) {
            if (!group.isLaunching() || !STATE.compareAndSet(this, READY, RUNNING)) {
                return false;
            }
            group.enterRun();
            try {
                final PlanAnalysis analysis = group.analysis;
                if (analysis == null) {
                    run(isOwner);
                } else {
                    final int caller = analysis.enter(group.step);
                    try {
                        run(isOwner);
                    } finally {
                        analysis.leave(caller);
                    }
                }
            } finally {
                group.exitRun();
            }
            return true;
        }

        /**
         * Wakes the task while it is parked, and launches it: a waker outside the owner's thread may find it stopped
         * meanwhile.
         */
        final boolean wakeIfParked() {
            return wake(IDLE) || wake(IDLE_KEEPING_PAGES);
        }

        /**
         * Wakes the task while it waits for a wait it registered, and launches it.
         */
        final boolean wakeIfWaiting() {
            return !STATE.compareAndSet(this, ARMING, WOKEN) && wake(WAITING);
        }

        /**
         * Transitions a parked task to {@link #READY} without launching a fiber so the owner thread
         * drives it directly on entry and defers worker dispatch until the owner leaves it.
         */
        final boolean wakeWithoutLaunch() {
            return STATE.compareAndSet(this, IDLE, READY);
        }

        /**
         * Begins to arm the wait the run registered: the task stays the run's, which a stop waits for, until
         * {@link #endArming()}.
         */
        final void beginArming() {
            state = ARMING;
        }

        /**
         * Ends the arming of the wait the run registered: true when the task waits for it, false when the wait fired as
         * the run armed it, which leaves the task ready for the run to launch.
         */
        final boolean endArming() {
            if (STATE.compareAndSet(this, ARMING, WAITING)) {
                return true;
            }
            state = READY;
            return false;
        }

        /**
         * Ends a run, which leaves the task in state {@code next}.
         */
        void leave(int next) {
            state = next;
        }

        /**
         * The task ends while no run holds it, see {@link #stop()}.
         */
        void onStop() {
        }

        /**
         * Records {@code failure}, which ends the task, see {@link #fail}.
         */
        abstract void recordFailure(Throwable failure);

        /**
         * Runs the task, which the caller claimed, and leaves it, see {@link #leave}, unless it parks it, see
         * {@link #park()}. {@code isOwner}: the owner runs it.
         */
        abstract void run(boolean isOwner);

        /**
         * The runtime gave up a run of the task: a ready task will run on no fiber of it. A stop that cancelled the task
         * as it parked ends up here as well, and has left it done.
         */
        @Override
        protected final void onAbandoned() {
            if (state == READY) {
                group.refuse(this, LaunchResult.QUIESCING);
            }
        }

        @Override
        protected final void onCapacityWait() {
            isStalled = true;
            group.signal();
        }

        @Override
        protected final void onError(Throwable failure) {
            fail(failure);
        }

        /**
         * A launch while a run held the task found it owned, and the runtime dropped it: the task, ready again, runs once
         * more.
         */
        @Override
        protected final void onParked() {
            if (state == READY && group.isLaunching()) {
                signalAxisA(SIGNAL_READY);
            }
        }

        @Override
        protected final boolean runStep() {
            // a fiber holds the task from here on
            isStalled = false;
            tryRun(false);
            return false;
        }

        private static boolean isOwnedByRun(int state) {
            return state == RUNNING || state == ARMING || state == WOKEN;
        }

        private boolean wake(int from) {
            if (STATE.compareAndSet(this, from, READY)) {
                group.launch(this);
                return true;
            }
            return false;
        }
    }
}
