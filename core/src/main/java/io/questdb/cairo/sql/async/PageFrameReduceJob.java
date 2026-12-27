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

package io.questdb.cairo.sql.async;

import io.questdb.MessageBus;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerWrapper;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.mp.Job;
import io.questdb.mp.MCSequence;
import io.questdb.mp.RingQueue;
import io.questdb.mp.continuation.CancellationBinding;
import io.questdb.mp.continuation.FiberCancellationSignal;
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Os;
import io.questdb.std.ProfilerSpans;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Rnd;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

public class PageFrameReduceJob implements Job, QuietCloseable {
    private final static Log LOG = LogFactory.getLog(PageFrameReduceJob.class);
    private final CairoEngine engine;
    private final MessageBus messageBus;
    private final int shardCount;
    private final int[] shards;
    private SqlExecutionCircuitBreakerWrapper circuitBreaker;
    private PageFrameMemoryRecord record;

    public PageFrameReduceJob(
            CairoEngine engine,
            MessageBus bus,
            Rnd rnd
    ) {
        this.engine = engine;
        this.messageBus = bus;
        this.shardCount = messageBus.getPageFrameReduceShardCount();
        this.shards = new int[shardCount];
        // fill shards[] with shard indexes
        for (int i = 0; i < shardCount; i++) {
            shards[i] = i;
        }

        // shuffle shard indexes such that each job has its own
        // pass order over the shared queues
        int currentIndex = shardCount;
        int randomIndex;
        while (currentIndex != 0) {
            randomIndex = (int) Math.floor(rnd.nextDouble() * currentIndex);
            currentIndex--;

            final int tmp = shards[currentIndex];
            shards[currentIndex] = shards[randomIndex];
            shards[randomIndex] = tmp;
        }

        this.record = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER);
        this.circuitBreaker = new SqlExecutionCircuitBreakerWrapper(engine, engine.getConfiguration().getCircuitBreakerConfiguration());
    }

    /**
     * Reduces single queue item when item is available. Return value is inverted as in
     * true when queue item is not available, false otherwise. Item is reduced using the
     * reducer method provided with each queue item.
     *
     * @param queue                 page frame queue instance
     * @param subSeq                subscriber sequence
     * @param record                instance of record that can be positioned on the frame and each row in that frame
     * @param circuitBreaker        circuit breaker instance
     * @param stealingFrameSequence page frame sequence that is stealing work, it is used to identify if
     *                              page frame sequence is stealing its own work or someone else's
     * @return inverted value of queue processing status; true if nothing was processed.
     */
    public static boolean consumeQueue(
            RingQueue<PageFrameReduceTask> queue,
            MCSequence subSeq,
            PageFrameMemoryRecord record,
            SqlExecutionCircuitBreakerWrapper circuitBreaker,
            PageFrameSequence<?> stealingFrameSequence
    ) {
        return consumeQueue(
                -1,
                queue,
                subSeq,
                record,
                circuitBreaker,
                stealingFrameSequence,
                null
        );
    }

    public static void reduce(
            PageFrameMemoryRecord record,
            SqlExecutionCircuitBreakerWrapper circuitBreaker,
            PageFrameReduceTask task,
            PageFrameSequence<?> frameSequence,
            PageFrameSequence<?> stealingFrameSequence
    ) {
        reduce(
                -1,
                record,
                circuitBreaker,
                task,
                frameSequence,
                stealingFrameSequence
        );
    }

    @Override
    public Job cloneInstance() {
        return new PageFrameReduceJob(
                engine,
                messageBus,
                new Rnd(
                        engine.getConfiguration().getMicrosecondClock().getTicks(),
                        engine.getConfiguration().getNanosecondClock().getTicks()
                )
        );
    }

    @Override
    public void close() {
        circuitBreaker = Misc.free(circuitBreaker);
        record = Misc.free(record);
    }

    @Override
    public void closeInstance() {
        close();
    }

    @TestOnly
    public SqlExecutionCircuitBreaker getCircuitBreaker() {
        return circuitBreaker.getDelegate();
    }

    @Override
    public boolean run(@NotNull WorkerContext workerContext) {
        final int carrierId = workerContext.carrierId();
        boolean useful = false;
        final PageFrameReduceDispatcher dispatcher = messageBus.getPageFrameReduceDispatcher();
        for (int i = 0; i < shardCount; i++) {
            final int shard = shards[i];
            useful = !(dispatcher != null
                    ? dispatcher.consumeOrdered(
                    carrierId,
                    messageBus.getPageFrameReduceQueue(shard),
                    messageBus.getPageFrameReduceSubSeq(shard),
                    null
            )
                    : consumeQueue(
                    carrierId,
                    messageBus.getPageFrameReduceQueue(shard),
                    messageBus.getPageFrameReduceSubSeq(shard),
                    record,
                    circuitBreaker,
                    null,
                    null
            )) || useful;
        }
        return useful;
    }

    private static boolean consumeQueue(
            int workerId,
            RingQueue<PageFrameReduceTask> queue,
            MCSequence subSeq,
            PageFrameMemoryRecord record,
            SqlExecutionCircuitBreakerWrapper circuitBreaker,
            @Nullable PageFrameSequence<?> stealingFrameSequence,
            @Nullable PageFrameReduceDispatcher dispatcher
    ) {
        // loop is required to deal with CAS errors, cursor == -2
        do {
            final long cursor = subSeq.next();
            if (cursor > -1) {
                final PageFrameReduceTask queuedTask = queue.get(cursor);
                final PageFrameSequence<?> frameSequence = queuedTask.getFrameSequence();
                // A stealing owner may yield mid-frame, so a completion-tracked task gives its slot up first, as it
                // does on a fiber, see PageFrameReduceDispatcher.consumeOrdered().
                final PageFrameReduceTask resultTask = frameSequence.takeQueuedTask(queuedTask, subSeq, cursor);
                if (resultTask != null && dispatcher != null) {
                    dispatcher.signalRingProgress(frameSequence.getShard());
                }
                final PageFrameReduceTask task = resultTask != null ? resultTask : queuedTask;
                // The worker reduces the next tasks of the lane itself while their rows fit the row budget of a fiber
                // batch, see PageFrameSequence.stagedTasks. Past it, the owner publishes the next task to the queue,
                // where workers take the tasks of all queries in turn. A worker that steals for its own query goes
                // back to it instead.
                final long laneRowBudget = stealingFrameSequence == null && frameSequence.hasLanes()
                        ? frameSequence.getLaneRowBudget()
                        : 0;
                long laneRows = laneRowBudget > 0 ? task.getTaskRowCount() : 0;
                PageFrameReduceTask laneTask = reduceAndEnd(
                        workerId,
                        task,
                        frameSequence,
                        resultTask != null ? null : subSeq,
                        resultTask != null ? -1 : cursor,
                        record,
                        circuitBreaker,
                        stealingFrameSequence,
                        dispatcher,
                        laneRows < laneRowBudget
                );
                while (laneTask != null) {
                    laneRows += laneTask.getTaskRowCount();
                    laneTask = reduceAndEnd(
                            workerId,
                            laneTask,
                            frameSequence,
                            null,
                            -1,
                            record,
                            circuitBreaker,
                            null,
                            dispatcher,
                            laneRows < laneRowBudget
                    );
                }
                return false;
            } else if (cursor == -1) {
                // queue is empty, we should yield or help
                break;
            }
            Os.pause();
        } while (true);
        return true;
    }

    // Marks a reduced task and frees its queue slot, if it holds one.
    private static void endTask(
            PageFrameReduceTask task,
            PageFrameSequence<?> frameSequence,
            @Nullable MCSequence subSeq,
            long cursor,
            @Nullable PageFrameReduceDispatcher dispatcher
    ) {
        final int shard = frameSequence.getShard();
        try {
            try {
                frameSequence.onTaskReduced(task);
            } finally {
                if (subSeq != null) {
                    subSeq.done(cursor);
                }
            }
        } finally {
            // Reduced counter has to be incremented only when we make
            // sure that the task is available for consumers.
            frameSequence.getReduceFinishedCounter().incrementAndGet();
            if (dispatcher != null) {
                dispatcher.signalProgress(frameSequence, shard);
            }
        }
    }

    // Reduces a task on a worker path and ends it. The task holds a queue slot when subSeq is not null; otherwise it is a
    // lane task that the worker took with PageFrameSequence.claimLaneSuccessor() and reduces without one. Returns the
    // next task of the lane when the worker takes it.
    @Nullable
    private static PageFrameReduceTask reduceAndEnd(
            int workerId,
            PageFrameReduceTask task,
            PageFrameSequence<?> frameSequence,
            @Nullable MCSequence subSeq,
            long cursor,
            PageFrameMemoryRecord record,
            SqlExecutionCircuitBreakerWrapper circuitBreaker,
            @Nullable PageFrameSequence<?> stealingFrameSequence,
            @Nullable PageFrameReduceDispatcher dispatcher,
            boolean isLaneClaimAllowed
    ) {
        PageFrameReduceTask laneTask = null;
        final boolean isFiberSuspendable = AbstractPageFrameSequence.isReducerSuspendable(
                frameSequence,
                stealingFrameSequence
        );
        final SuspensionScope.CarrierScope suspensionScope = isFiberSuspendable
                ? null
                : SuspensionScope.scope();
        final SuspensionScope.Mode previousMode = isFiberSuspendable
                ? null
                : SuspensionScope.enterBlocking(suspensionScope);
        final FiberCancellationSignal previousCancellationSignal = isFiberSuspendable
                ? SuspensionScope.getCancellationSignal()
                : null;
        final long previousCancellationSignalGeneration = isFiberSuspendable
                ? SuspensionScope.getCancellationSignalGeneration()
                : CancellationBinding.NO_GENERATION;
        final FiberCancellationSignal previousSupplementalCancellationSignal = isFiberSuspendable
                ? SuspensionScope.getSupplementalCancellationSignal()
                : null;
        final long previousSupplementalCancellationSignalGeneration = isFiberSuspendable
                ? SuspensionScope.getSupplementalCancellationSignalGeneration()
                : CancellationBinding.NO_GENERATION;
        final CancellationBinding.Source previousCancellationSource = isFiberSuspendable
                ? SuspensionScope.getCancellationSource()
                : null;
        try {
            if (isFiberSuspendable) {
                frameSequence.enterReducerCancellationScope(frameSequence == stealingFrameSequence);
            }
            LOG.debug()
                    .$("reducing [shard=").$(frameSequence.getShard())
                    .$(", id=").$(frameSequence.getId())
                    .$(", taskType=").$(task.getTaskType())
                    .$(", frameIndex=").$(task.getFrameIndex())
                    .$(", frameCount=").$(frameSequence.getFrameCount())
                    .$(", active=").$(frameSequence.isActive())
                    .$(", cursor=").$(cursor)
                    .I$();
            if (frameSequence.isTaskActive(task.getTaskIndex())) {
                // always initialize the circuit breaker
                circuitBreaker.init(frameSequence.getCircuitBreaker());
                reduce(workerId, record, circuitBreaker, task, frameSequence, stealingFrameSequence);
            }
        } catch (Throwable th) {
            if (frameSequence.isReducerFailureReportable(th)) {
                frameSequence.onReducerError(task, th);
                LOG.error()
                        .$("reduce error [error=").$(th)
                        .$(", id=").$(frameSequence.getId())
                        .$(", taskType=").$(task.getTaskType())
                        .$(", frameIndex=").$(task.getFrameIndex())
                        .$(", frameCount=").$(frameSequence.getFrameCount())
                        .I$();
            }
        } finally {
            try {
                if (isFiberSuspendable) {
                    SuspensionScope.restoreCancellationSignal(
                            previousCancellationSignal,
                            previousCancellationSignalGeneration
                    );
                    SuspensionScope.enterSupplementalCancellationSignal(
                            previousSupplementalCancellationSignal,
                            previousSupplementalCancellationSignalGeneration
                    );
                    SuspensionScope.enterCancellationSource(previousCancellationSource);
                } else {
                    SuspensionScope.restoreMode(suspensionScope, previousMode);
                }
            } finally {
                try {
                    MemoryTracker.detachResourceMemoryCurrentThread();
                } finally {
                    // Before the task is marked, see PageFrameSequence.claimLaneSuccessor().
                    if (isLaneClaimAllowed) {
                        laneTask = frameSequence.claimLaneSuccessor(task.getTaskIndex());
                    }
                    if (laneTask == null) {
                        endTask(task, frameSequence, subSeq, cursor, dispatcher);
                    } else {
                        try {
                            endTask(task, frameSequence, subSeq, cursor, dispatcher);
                            PageFrameSequence.onLaneTaskClaimed(laneTask);
                        } catch (Throwable th) {
                            frameSequence.failLaneTask(laneTask, th);
                            throw th;
                        }
                    }
                }
            }
        }
        return laneTask;
    }

    static boolean consumeQueue(
            RingQueue<PageFrameReduceTask> queue,
            MCSequence subSeq,
            PageFrameMemoryRecord record,
            SqlExecutionCircuitBreakerWrapper circuitBreaker,
            PageFrameSequence<?> stealingFrameSequence,
            @Nullable PageFrameReduceDispatcher dispatcher
    ) {
        return consumeQueue(
                -1,
                queue,
                subSeq,
                record,
                circuitBreaker,
                stealingFrameSequence,
                dispatcher
        );
    }

    static void reduce(
            int workerId,
            PageFrameMemoryRecord record,
            SqlExecutionCircuitBreaker circuitBreaker,
            PageFrameReduceTask task,
            PageFrameSequence<?> frameSequence,
            PageFrameSequence<?> stealingFrameSequence
    ) {
        // we deliberately hold the queue item because
        // processing is daisy-chained. If we were to release item before
        // finishing reduction, next step (job) will be processing an incomplete task
        final int cbState = frameSequence.isUninterruptible()
                ? SqlExecutionCircuitBreaker.STATE_OK
                : circuitBreaker.getStateOrYield(
                frameSequence.getStartTime(),
                frameSequence.getCircuitBreaker().getFd()
        );

        if (cbState == SqlExecutionCircuitBreaker.STATE_OK) {
            record.of(frameSequence.getSymbolTableSource());
            assert !frameSequence.done;
            frameSequence.getReduceStartedCounter().incrementAndGet();
            // One task is a whole row-group run; runReduce drives the per-frame reducer over its sub-frames. A
            // completion-tracked sequence reduces into the task's result slot instead of the queued task.
            final String previous = ProfilerSpans.switchTo(frameSequence.getProfilerTag());
            try {
                frameSequence.getReduceTarget(task).runReduce(workerId, record, circuitBreaker, stealingFrameSequence);
            } finally {
                ProfilerSpans.switchTo(previous);
            }
        } else {
            frameSequence.cancel(cbState);
        }
    }
}
