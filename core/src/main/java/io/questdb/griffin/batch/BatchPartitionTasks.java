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
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerWrapper;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.MemoryTracker;
import io.questdb.std.ObjList;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Independent items of work of an operator, run by tasks in parallel on the query's runtime while their owner runs the
 * tasks still ready itself, see {@link QueryTaskGroup}. Each task claims the next item no task claimed yet until none
 * is left, so a task that ends a short item takes the next one while a long item runs elsewhere, and a group of fewer
 * tasks than items runs fewer items at once. A failure reports the error of the first item that failed. The tasks
 * decide how many run at once, see {@link #taskCount}, and give each task a circuit breaker of its own. A started group
 * lets an owner with a task wait return with saved state until the group completes. The tasks, the group, its wait and
 * the breakers serve every execution. The groups of an execution share its tasks, also while a fiber the runtime gave
 * an earlier group still holds one: it runs the task for the later group. An execution replaces a task only while a
 * fiber of an earlier execution holds it.
 */
final class BatchPartitionTasks extends QueryTaskGroup {
    private final ObjList<SqlExecutionCircuitBreakerWrapper> breakers;
    private final int maxTasks;
    // the next item of the latest group that no task claimed yet
    private final AtomicInteger nextItem = new AtomicInteger();
    // the tasks of the latest group that have not ended, by which the last one knows to signal the owner, see Task#leave
    private final AtomicInteger remaining = new AtomicInteger();
    private final ObjList<Task> tasks;
    private final Work work;
    private SqlExecutionContext context;
    // the tasks of the group, which claim its itemCount items
    private int groupSize;
    private volatile boolean isStopping;
    private int itemCount;
    private int pendingCount;

    /**
     * {@code maxTasks}: the most tasks of a group.
     */
    BatchPartitionTasks(int maxTasks, Work work) {
        this.breakers = new ObjList<>(maxTasks);
        this.tasks = new ObjList<>(maxTasks);
        this.maxTasks = maxTasks;
        this.work = work;
    }

    /**
     * Waits for the started group: an owner with a task wait returns with saved state until the group completes, and
     * any other owner runs the tasks no worker started, then waits for the others in place. Either runs the tasks the
     * runtime runs on no fiber, see {@link QueryTaskGroup#awaitProgress}.
     */
    void await() {
        if (pendingCount == 0) {
            return;
        }
        resume();
        context.getCircuitBreaker().statefulThrowExceptionIfTrippedNoThrottle();
        if (TaskWait.current() == null) {
            //noinspection StatementWithEmptyBody
            while (help()) {
            }
        }
        while (true) {
            observe();
            if (hasGroupEnded()) {
                break;
            }
            // the last task of the group to end signals the progress
            awaitProgress(true);
        }
        final int count = pendingCount;
        pendingCount = 0;
        throwError(count);
    }

    /**
     * The circuit breaker of task {@code task}, a copy of the owner's for the execution, which one thread at a time
     * checks, as one thread at a time runs the task.
     */
    SqlExecutionCircuitBreaker breaker(int task) {
        return breakers.getQuick(task);
    }

    @Override
    QueryTaskGroup.Task getTask(int index) {
        return tasks.getQuick(index);
    }

    /**
     * The tasks of the latest group.
     */
    @Override
    int getTaskCount() {
        return groupSize;
    }

    boolean hasPending() {
        return pendingCount > 0;
    }

    boolean isStopping() {
        return isStopping;
    }

    void open(SqlExecutionContext context) {
        this.context = context;
        isStopping = false;
        final CairoEngine engine = context.getCairoEngine();
        final SqlExecutionCircuitBreaker circuitBreaker = context.getCircuitBreaker();
        for (int i = 0; i < maxTasks; i++) {
            final Task task = tasks.getQuiet(i);
            if (task == null || !task.isReusable()) {
                tasks.extendAndSet(i, new Task(i));
            }
            if (breakers.size() == i) {
                breakers.add(new SqlExecutionCircuitBreakerWrapper(engine, engine.getConfiguration().getCircuitBreakerConfiguration()));
            }
            breakers.getQuick(i).init(circuitBreaker);
        }
        bind(context);
    }

    void release() {
        isStopping = true;
        finishPending();
        for (int i = 0, n = tasks.size(); i < n; i++) {
            tasks.getQuick(i).tryCancel();
        }
        context = null;
        unbind();
    }

    /**
     * Runs {@code items} items by as many tasks as {@link #taskCount} gives for tasks that bound no memory.
     */
    void run(int items) {
        run(items, taskCount(items, 0));
    }

    /**
     * Runs {@code items} items by {@code taskCount} tasks, the owner running those no worker runs.
     */
    void run(int items, int taskCount) {
        prepare(items, taskCount);
        try {
            launch(1, taskCount);
            do {
                checkBeforeHelping();
            } while (help());
        } finally {
            // the tasks that workers run use the work's state until they return
            stopTasks();
        }
        throwError(taskCount);
    }

    /**
     * Starts {@code items} items by as many tasks as {@link #taskCount} gives for tasks that bound no memory, see
     * {@link #start(int, int)}.
     */
    void start(int items) {
        start(items, taskCount(items, 0));
    }

    /**
     * Starts {@code items} items by {@code taskCount} tasks as a group, which an owner with a task wait returns from with
     * saved state until the group completes; it calls {@link #await} when it runs again. An owner without a task wait,
     * or whose tasks no worker can run, runs them as {@link #run(int, int)} does.
     */
    void start(int items, int taskCount) {
        if (TaskWait.current() == null || !hasWorkers()) {
            run(items, taskCount);
            return;
        }
        prepare(items, taskCount);
        pendingCount = taskCount;
        launch(0, taskCount);
        await();
    }

    /**
     * Makes every task of the group return at its next check, without waiting for the ones running.
     */
    void stop() {
        isStopping = true;
    }

    /**
     * The tasks that run {@code items} items at once in this execution, at most the most tasks of a group. One when no
     * worker of the query's runtime runs them, as the owner then runs every item itself, or a group holds one task, as
     * one that follows the drivers of an execution that applies WAL does, see {@link ExecutionScope#getDriverCount()};
     * otherwise one for each item, fewer while the query memory limit leaves headroom for fewer tasks that take
     * {@code bytesPerTask} each, and one at the least. Tasks that bound no memory pass 0.
     */
    int taskCount(int items, long bytesPerTask) {
        assert items > 0;
        final int count = Math.min(items, maxTasks);
        if (count < 2 || !hasWorkers()) {
            return 1;
        }
        final MemoryTracker tracker = context.getMemoryTracker();
        final long available = tracker != null ? tracker.getAvailableBytes() : Long.MAX_VALUE;
        if (bytesPerTask <= 0 || available == Long.MAX_VALUE) {
            return count;
        }
        return (int) Math.max(1, Math.min(count, Math.max(available, 0) / bytesPerTask));
    }

    private void finishPending() {
        if (pendingCount > 0) {
            stopTasks();
            pendingCount = 0;
        }
    }

    private boolean hasGroupEnded() {
        for (int i = 0; i < pendingCount; i++) {
            if (!tasks.getQuick(i).hasEnded()) {
                return false;
            }
        }
        return true;
    }

    /**
     * Launches tasks {@code [lo, hi)} when workers of the runtime may run them. A task the runtime does not run stays
     * ready for its owner, unless the launch outcome fails it, see {@link QueryTaskGroup#launch}.
     */
    private void launch(int lo, int hi) {
        if (hasWorkers()) {
            for (int i = lo; i < hi; i++) {
                launch(tasks.getQuick(i));
            }
        }
    }

    private void prepare(int items, int count) {
        assert pendingCount == 0 && count > 0 && count <= Math.min(items, maxTasks);
        itemCount = items;
        groupSize = count;
        nextItem.set(0);
        remaining.set(count);
        for (int i = 0; i < count; i++) {
            Task task = tasks.getQuick(i);
            if (!task.renew()) {
                task = new Task(i);
                tasks.setQuick(i, task);
            }
            task.error.clear();
            task.makeReady();
        }
    }

    /**
     * Throws the error of the first item that failed, if any.
     */
    private void throwError(int count) {
        Task failed = null;
        for (int i = 0; i < count; i++) {
            final Task task = tasks.getQuick(i);
            if (task.error.hasError() && (failed == null || task.item < failed.item)) {
                failed = task;
            }
        }
        if (failed != null) {
            failed.error.throwError();
        }
    }

    @FunctionalInterface
    interface Work {
        /**
         * Runs item {@code item} on task {@code task}, whose state, such as its {@link #breaker}, one thread at a time
         * uses.
         */
        void run(int item, int task);
    }

    private final class Task extends QueryTaskGroup.Task {
        private final AsyncQueryErrorState error = new AsyncQueryErrorState();
        private final int index;
        // the item the task runs, or ran last
        private int item;

        Task(int index) {
            super(BatchPartitionTasks.this);
            this.index = index;
        }

        @Override
        void leave(int next) {
            super.leave(next);
            // the owner may start the next group before a run of this one counts itself, so that the count of the next
            // group reaches zero before its last task ends, and passes zero then
            if (remaining.decrementAndGet() <= 0) {
                signal();
            }
        }

        /**
         * A task that fails before it runs claims no item, and orders its failure among those of the items as the
         * failure of item {@code index}.
         */
        @Override
        void recordFailure(Throwable failure) {
            item = index;
            error.setError(failure);
        }

        @Override
        void run(boolean isOwner) {
            try {
                while (!isStopping) {
                    final int claimed = nextItem.getAndIncrement();
                    if (claimed >= itemCount) {
                        break;
                    }
                    item = claimed;
                    work.run(claimed, index);
                }
            } catch (Throwable th) {
                error.setError(th);
            } finally {
                leave(DONE);
            }
        }
    }
}
