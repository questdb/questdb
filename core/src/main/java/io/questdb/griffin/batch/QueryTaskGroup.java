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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.async.AsyncQueryProgressState;
import io.questdb.cairo.sql.async.QueryParallelFiberDispatcher;
import io.questdb.cairo.sql.async.QueryParallelOwnerLoop;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.continuation.Fiber;
import io.questdb.mp.continuation.FiberDispatchContext;
import io.questdb.mp.continuation.FiberTask;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.mp.continuation.TaskWait;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * The tasks of an execution that run on fibers of the query's runtime, see {@link QueryParallelFiberDispatcher},
 * while their owner runs on its own thread those that are ready: the drivers of a segment, see {@link DriverSegment},
 * and the tasks of an operator's independent items of work, see {@link BatchPartitionTasks}. Each execution binds the
 * group to the dispatcher of its engine, see {@link #bind}; the group launches its tasks, and handles a task the
 * runtime does not run by one rule, see {@link #refuse}. The owner helps the tasks that are ready, see {@link #help},
 * and waits for their progress through one {@link ProgressWait}.
 */
abstract class QueryTaskGroup {
    private final QueryParallelOwnerLoop ownerLoop = new QueryParallelOwnerLoop();
    private final AsyncQueryProgressState progressState = new AsyncQueryProgressState();
    private final ProgressWait progress = new ProgressWait(progressState);
    private SqlExecutionCircuitBreaker circuitBreaker;
    private @Nullable FiberDispatchContext dispatchContext;
    private @Nullable QueryParallelFiberDispatcher dispatcher;
    private boolean hasWorkers;
    // the owner is a fiber of the dispatcher's runtime, which drains the tasks it refuses, see #refuse
    private boolean isOwnerOnRuntime;
    // a test hook, see BatchTestHooks#setStopWaitObserver
    private @Nullable Runnable stopWaitObserver;

    /**
     * The failure that ends an execution whose task the runtime does not run, or null when its owner runs the task
     * itself: a runtime that takes no more work cancels an owner that is not one of its own fibers, as legacy's dispatch
     * does, and still drains the fibers that are.
     */
    private static @Nullable CairoException launchFailure(LaunchResult result, boolean isOwnerOnRuntime) {
        return switch (result) {
            case LAUNCHED -> null;
            case QUIESCING, TERMINAL -> isOwnerOnRuntime ? null : CairoException.queryCancelled();
            default -> CairoException.critical(0).put("cannot launch query task [result=").put(result.getMetricLabel()).put(']');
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
        if (TaskWait.current() != null || ownerLoop.isOwnerParkable() || isEventBound) {
            progress.await();
        } else {
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
            if (dispatcher != null && dispatcher.isQuiescing()) {
                ownerLoop.pause();
            } else {
                progress.awaitBriefly();
            }
        }
    }

    /**
     * Binds the tasks of an execution in {@code context} to the dispatcher of its engine: they launch on workers of its
     * runtime unless the runtime has none or the engine has no dispatcher, and then the owner runs them.
     */
    final void bind(SqlExecutionContext context) {
        dispatcher = context.getCairoEngine().getMessageBus().getQueryParallelFiberDispatcher();
        hasWorkers = dispatcher != null && dispatcher.hasWorkers();
        dispatchContext = Fiber.captureParallelDispatchContext();
        isOwnerOnRuntime = dispatcher != null && dispatcher.isCurrentFiberOwned();
        circuitBreaker = context.getCircuitBreaker();
        ownerLoop.of(dispatcher, circuitBreaker, progressState);
        progress.of(context);
        stopWaitObserver = context.getCairoEngine().getBatchTestHooks().getStopWaitObserver();
    }

    /**
     * Checks the circuit breaker, and lets a fiber owner yield to others, before it helps another task.
     */
    final void checkBeforeHelping() {
        ownerLoop.checkBeforeHelping();
    }

    /**
     * The drivers an execution of the group may run at once.
     */
    final int getDriverLimit() {
        assert dispatcher != null;
        return dispatcher.getDriverLimit();
    }

    abstract Task getTask(int index);

    /**
     * The tasks of the open execution, which the owner helps and stops.
     */
    abstract int getTaskCount();

    final boolean hasWorkers() {
        return hasWorkers;
    }

    /**
     * Whether the owner runs on a fiber of the runtime that runs the group's tasks.
     */
    final boolean isOwnerOnRuntime() {
        return isOwnerOnRuntime;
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
    final boolean runStalled() {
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
     * Ends the wait the owner registered, if any, stops every task of the execution and waits in place, and never fails,
     * until no run holds one: a run of a stopped task signals the progress as it leaves, see {@link Task#leave}.
     */
    final void stopTasks() {
        progress.close();
        while (true) {
            progress.observe();
            boolean isRunning = false;
            for (int i = 0, n = getTaskCount(); i < n; i++) {
                isRunning |= !getTask(i).stop();
            }
            if (!isRunning) {
                return;
            }
            if (stopWaitObserver != null) {
                stopWaitObserver.run();
            }
            progress.drain();
        }
    }

    /**
     * Unbinds the execution from the dispatcher, see {@link #bind}.
     */
    final void unbind() {
        dispatcher = null;
        dispatchContext = null;
    }

    /**
     * Returns with saved state through the task-wait sink in scope with a wait that fires as it registers: an owner that
     * could go on lets the sink's owner do its other work first.
     */
    final void yieldToSink() {
        progress.yieldToSink();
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
    abstract static class Task extends FiberTask {
        static final int DONE = 0;
        static final int IDLE = 1;
        static final int READY = 2;
        static final int RUNNING = 3;
        static final int WAITING = 4;
        private static final int ARMING = 5;
        private static final int WOKEN = 6;
        private final QueryTaskGroup group;
        private final AtomicInteger state = new AtomicInteger(DONE);
        // the runtime runs the task on no fiber for now, see QueryTaskGroup#runStalled()
        private volatile boolean isStalled;

        Task(QueryTaskGroup group) {
            this.group = group;
        }

        /**
         * Fails the task while it is ready, with {@code failure}, which no run of it raised: the runtime did not run it, or
         * failed to. A runner that holds it, or a later one, goes on instead.
         */
        final void fail(Throwable failure) {
            if (state.compareAndSet(READY, RUNNING)) {
                try {
                    recordFailure(failure);
                } finally {
                    leave(DONE);
                }
            }
        }

        final boolean hasEnded() {
            return state.get() == DONE;
        }

        final boolean isRunning() {
            return isOwnedByRun(state.get());
        }

        /**
         * No fiber holds the task, so no run of an earlier execution can reach the next one.
         */
        final boolean isReusable() {
            final int scheduleState = getScheduleState();
            return state.get() == DONE && (scheduleState == STATE_IDLE
                    || (scheduleState == STATE_DONE || scheduleState == STATE_CANCELLED) && tryReopen());
        }

        final boolean isWaiting() {
            return state.get() == WAITING;
        }

        /**
         * Launches the task while it is ready.
         */
        final void launchIfReady() {
            if (state.get() == READY) {
                group.launch(this);
            }
        }

        /**
         * Makes the task ready for its owner to launch or run. A task that an earlier launch still leaves waiting for a
         * fiber slot stays stalled, see {@link #runStalled()}, as the runtime drops a further launch of it.
         */
        final void makeReady() {
            state.set(READY);
        }

        /**
         * Makes the task launchable again in the execution that launched it before, for its next use, and returns whether
         * it is: a fiber that still holds the task finds the next use ready and runs it, or leaves it to its runner, so
         * only a task that a stop cancelled while a fiber parked it launches no more. The earlier use has ended.
         */
        final boolean renew() {
            assert state.get() == DONE;
            return switch (getScheduleState()) {
                case STATE_ARMING_CANCELLED, STATE_ARMING_DISCONNECTED -> false;
                case STATE_CANCELLED, STATE_DONE -> tryReopen();
                default -> true;
            };
        }

        /**
         * Parks the task until a waker of the group wakes it, see {@link #wakeIfParked()}. A run that parks its task does
         * it under the lock of the waker, and touches no state of it afterwards.
         */
        final void park() {
            state.set(IDLE);
        }

        /**
         * Ends the task unless a run holds it, as a run that leaves at once does, see {@link #leave}: false while one
         * holds it, which observes the stop at its next check and signals the progress as it leaves.
         */
        final boolean stop() {
            while (true) {
                final int current = state.get();
                if (current == DONE) {
                    return true;
                }
                if (isOwnedByRun(current)) {
                    return false;
                }
                if (state.compareAndSet(current, RUNNING)) {
                    try {
                        onStop();
                    } finally {
                        leave(DONE);
                    }
                    tryCancel();
                    return true;
                }
            }
        }

        /**
         * Claims a run of the task while it is ready and the group launches, and runs it on the caller: true when it
         * ran. {@code isOwner}: the owner runs it, not a fiber of the runtime.
         */
        final boolean tryRun(boolean isOwner) {
            if (!group.isLaunching() || !state.compareAndSet(READY, RUNNING)) {
                return false;
            }
            run(isOwner);
            return true;
        }

        /**
         * Wakes the task while it is parked, and launches it: a waker outside the owner's thread may find it stopped
         * meanwhile.
         */
        final boolean wakeIfParked() {
            return wake(IDLE);
        }

        /**
         * Wakes the task while it waits for a wait it registered, and launches it.
         */
        final boolean wakeIfWaiting() {
            return !state.compareAndSet(ARMING, WOKEN) && wake(WAITING);
        }

        /**
         * Begins to arm the wait the run registered: the task stays the run's, which a stop waits for, until
         * {@link #endArming()}.
         */
        final void beginArming() {
            state.set(ARMING);
        }

        /**
         * Ends the arming of the wait the run registered: true when the task waits for it, false when the wait fired as
         * the run armed it, which leaves the task ready for the run to launch.
         */
        final boolean endArming() {
            if (state.compareAndSet(ARMING, WAITING)) {
                return true;
            }
            state.set(READY);
            return false;
        }

        /**
         * Ends a run, which leaves the task in state {@code next}.
         */
        void leave(int next) {
            state.set(next);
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
            if (state.get() == READY) {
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
            if (state.get() == READY && group.isLaunching()) {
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
            if (state.compareAndSet(from, READY)) {
                group.launch(this);
                return true;
            }
            return false;
        }
    }
}
