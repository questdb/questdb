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

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerWrapper;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.mp.MCSequence;
import io.questdb.mp.RingQueue;
import io.questdb.mp.continuation.FiberCancellationSignal;
import io.questdb.mp.continuation.FiberDispatchContext;
import io.questdb.mp.continuation.FiberTask;
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.mp.continuation.TimerShards;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Os;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

final class PageFrameFiberTask extends FiberTask implements QuietCloseable {
    private static final Log LOG = LogFactory.getLog(PageFrameFiberTask.class);
    private final PageFrameReduceDispatcher.Batch batch;
    private final SqlExecutionCircuitBreakerWrapper circuitBreaker;
    private final PageFrameReduceDispatcher dispatcher;
    private long orderedCursor = -1;
    private PageFrameSequence<?> orderedFrameSequence;
    private RingQueue<PageFrameReduceTask> orderedQueue;
    private PageFrameReduceTask orderedReduceTask;
    private MCSequence orderedSubSeq;
    private final FiberTaskPool<PageFrameFiberTask> pool;
    private final PageFrameMemoryRecord record;
    private final TimerShards timerShards;
    private int unorderedFrameIndex = -1;
    private UnorderedPageFrameSequence<?> unorderedFrameSequence;
    private RingQueue<UnorderedPageFrameReduceTask> unorderedQueue;
    private MCSequence unorderedSubSeq;
    private int workerId = -1;

    PageFrameFiberTask(
            CairoEngine engine,
            FiberTaskPool<PageFrameFiberTask> pool,
            PageFrameReduceDispatcher dispatcher
    ) {
        this.batch = new PageFrameReduceDispatcher.Batch(dispatcher.getBatchPolicy());
        this.circuitBreaker = new SqlExecutionCircuitBreakerWrapper(
                engine,
                engine.getConfiguration().getCircuitBreakerConfiguration()
        );
        this.dispatcher = dispatcher;
        this.pool = pool;
        this.record = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER);
        this.timerShards = engine.getTimerShards();
    }

    void abortBeforeLaunch() {
        Throwable failure = null;
        try {
            cancelFrameSequence();
        } catch (Throwable th) {
            failure = th;
        }
        try {
            completeOwnership();
        } catch (Throwable th) {
            failure = addCleanupFailure(failure, th);
        }
        try {
            recycle();
        } catch (Throwable th) {
            failure = addCleanupFailure(failure, th);
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public void close() {
        Misc.free(circuitBreaker);
        Misc.free(record);
    }

    @Override
    public @Nullable FiberCancellationSignal getCancellationSignal() {
        if (orderedFrameSequence != null) {
            return orderedFrameSequence.getCancellationSignal();
        }
        return unorderedFrameSequence != null ? unorderedFrameSequence.getCancellationSignal() : null;
    }

    @Nullable
    FiberDispatchContext getDispatchContext() {
        if (orderedFrameSequence != null) {
            return orderedFrameSequence.getDispatchContext();
        }
        return unorderedFrameSequence != null ? unorderedFrameSequence.getDispatchContext() : null;
    }

    boolean isBound() {
        return orderedFrameSequence != null || unorderedFrameSequence != null;
    }

    void ofOrdered(
            int workerId,
            RingQueue<PageFrameReduceTask> queue,
            MCSequence subSeq,
            long cursor,
            PageFrameReduceTask reduceTask,
            PageFrameSequence<?> frameSequence
    ) {
        this.workerId = workerId;
        this.orderedQueue = queue;
        this.orderedSubSeq = subSeq;
        this.orderedCursor = cursor;
        this.orderedReduceTask = reduceTask;
        this.orderedFrameSequence = frameSequence;
    }

    // Binds a lane task that a reducer fiber took after its batch was spent, see
    // PageFrameReduceDispatcher.tryLaunchLaneTask(). It holds no queue slot.
    void ofLane(int workerId, PageFrameSequence<?> frameSequence, PageFrameReduceTask laneTask) {
        this.workerId = workerId;
        this.orderedQueue = null;
        this.orderedSubSeq = null;
        this.orderedCursor = -1;
        this.orderedReduceTask = laneTask;
        this.orderedFrameSequence = frameSequence;
    }

    void ofUnordered(
            int workerId,
            RingQueue<UnorderedPageFrameReduceTask> queue,
            MCSequence subSeq,
            int frameIndex,
            UnorderedPageFrameSequence<?> frameSequence
    ) {
        this.workerId = workerId;
        this.unorderedQueue = queue;
        this.unorderedSubSeq = subSeq;
        this.unorderedFrameIndex = frameIndex;
        this.unorderedFrameSequence = frameSequence;
    }

    // Binds an unordered lane frame that a reducer fiber took after its batch was spent, see
    // PageFrameReduceDispatcher.tryLaunchUnorderedLaneTask(). It holds no queue slot.
    void ofUnorderedLane(int workerId, UnorderedPageFrameSequence<?> frameSequence, int frameIndex) {
        this.workerId = workerId;
        this.unorderedQueue = null;
        this.unorderedSubSeq = null;
        this.unorderedFrameIndex = frameIndex;
        this.unorderedFrameSequence = frameSequence;
    }

    @Override
    protected void onAbandoned() {
        cancelFrameSequence();
    }

    @Override
    protected void onDone() {
        try {
            completeOwnership();
        } finally {
            recycle();
        }
    }

    @Override
    protected void onError(Throwable th) {
        if (orderedFrameSequence != null) {
            orderedFrameSequence.onReducerError(orderedReduceTask, th);
            LOG.error()
                    .$("reduce error [error=").$(th)
                    .$(", id=").$(orderedFrameSequence.getId())
                    .$(", taskType=").$(orderedReduceTask.getTaskType())
                    .$(", frameIndex=").$(orderedReduceTask.getFrameIndex())
                    .$(", frameCount=").$(orderedFrameSequence.getFrameCount())
                    .I$();
        } else if (unorderedFrameSequence != null) {
            unorderedFrameSequence.setError(th);
            LOG.error()
                    .$("reduce error [error=").$(th)
                    .$(", id=").$(unorderedFrameSequence.getId())
                    .$(", frameIndex=").$(unorderedFrameIndex)
                    .$(", frameCount=").$(unorderedFrameSequence.getFrameCount())
                    .I$();
        }
    }

    @Override
    protected boolean runStep() {
        SuspensionScope.enterTimerShards(timerShards);
        batch.begin();
        if (orderedFrameSequence != null) {
            final RingQueue<PageFrameReduceTask> queue = orderedQueue;
            final MCSequence subSeq = orderedSubSeq;
            final PageFrameSequence<?> firstFrameSequence = orderedFrameSequence;
            firstFrameSequence.enterReducerCancellationScope(false);
            if (subSeq == null) {
                // A lane task, see PageFrameReduceDispatcher.tryLaunchLaneTask(): the fiber goes on along the lane and
                // takes no frame from the queue. reduceLane() binds the task again before anything can fail or park.
                final PageFrameReduceTask laneTask = orderedReduceTask;
                orderedReduceTask = null;
                orderedFrameSequence = null;
                reduceLane(laneTask, firstFrameSequence);
                return true;
            }
            // A completion-tracked task gave its slot up when the dispatcher took it, see consumeOrdered().
            final long firstCursor = orderedCursor;
            reduceLane(
                    reduceOrderedFrame(firstCursor > -1 ? subSeq : null, firstCursor, orderedReduceTask, firstFrameSequence),
                    firstFrameSequence
            );
            while (!hasNoPendingTasks(subSeq) && batch.shouldContinue()) {
                final long cursor;
                while (true) {
                    final long next = subSeq.next();
                    if (next != -2) {
                        cursor = next;
                        break;
                    }
                    Os.pause();
                }
                if (cursor < 0) {
                    break;
                }
                final PageFrameReduceTask queuedTask = queue.get(cursor);
                final PageFrameSequence<?> frameSequence = queuedTask.getFrameSequence();
                // switchTo() may wait for CPU, so a completion-tracked task gives its slot up first.
                final PageFrameReduceTask resultTask = frameSequence.takeQueuedTask(queuedTask, subSeq, cursor);
                if (resultTask != null) {
                    dispatcher.signalRingProgress(frameSequence.getShard());
                }
                final long heldCursor = resultTask != null ? -1 : cursor;
                final PageFrameReduceTask reduceTask = resultTask != null ? resultTask : queuedTask;
                orderedCursor = heldCursor;
                orderedReduceTask = reduceTask;
                orderedFrameSequence = frameSequence;
                frameSequence.enterReducerCancellationScope(false);
                batch.switchTo(frameSequence.getDispatchContext());
                reduceLane(reduceOrderedFrame(heldCursor > -1 ? subSeq : null, heldCursor, reduceTask, frameSequence), frameSequence);
            }
        } else if (unorderedFrameSequence != null) {
            final RingQueue<UnorderedPageFrameReduceTask> queue = unorderedQueue;
            final MCSequence subSeq = unorderedSubSeq;
            final UnorderedPageFrameSequence<?> firstFrameSequence = unorderedFrameSequence;
            firstFrameSequence.enterReducerCancellationScope(false);
            if (subSeq == null) {
                final int laneFrame = unorderedFrameIndex;
                unorderedFrameIndex = -1;
                unorderedFrameSequence = null;
                reduceUnorderedLane(laneFrame, firstFrameSequence);
                return true;
            }
            reduceUnorderedLane(
                    reduceUnorderedFrame(unorderedFrameIndex, firstFrameSequence),
                    firstFrameSequence
            );
            while (!hasNoPendingTasks(subSeq) && batch.shouldContinue()) {
                final long cursor;
                while (true) {
                    final long next = subSeq.next();
                    if (next != -2) {
                        cursor = next;
                        break;
                    }
                    Os.pause();
                }
                if (cursor < 0) {
                    break;
                }
                final UnorderedPageFrameReduceTask reduceTask = queue.get(cursor);
                final UnorderedPageFrameSequence<?> frameSequence = reduceTask.getFrameSequence();
                final int frameIndex = reduceTask.getFrameIndex();
                final long frameSequenceId = reduceTask.getFrameSequenceId();
                reduceTask.clear();
                subSeq.done(cursor);
                dispatcher.signalRingProgress(dispatcher.getUnorderedRing());
                if (frameSequenceId != frameSequence.getId()) {
                    LOG.error()
                            .$("skipping stale task [expected=").$(frameSequence.getId())
                            .$(", got=").$(frameSequenceId)
                            .I$();
                    continue;
                }
                unorderedFrameIndex = frameIndex;
                unorderedFrameSequence = frameSequence;
                frameSequence.enterReducerCancellationScope(false);
                batch.switchTo(frameSequence.getDispatchContext());
                reduceUnorderedLane(reduceUnorderedFrame(frameIndex, frameSequence), frameSequence);
            }
        }
        return true;
    }

    private static Throwable addCleanupFailure(@Nullable Throwable primary, Throwable failure) {
        if (primary == null) {
            return failure;
        }
        if (primary != failure) {
            primary.addSuppressed(failure);
        }
        return primary;
    }

    private static boolean hasNoPendingTasks(MCSequence subSeq) {
        return subSeq.current() >= subSeq.getBarrier().current();
    }

    private void cancelFrameSequence() {
        if (orderedFrameSequence != null) {
            if (orderedFrameSequence.isActive()) {
                orderedFrameSequence.cancel(SqlExecutionCircuitBreaker.STATE_CANCELLED);
            }
        } else if (unorderedFrameSequence != null) {
            if (unorderedFrameSequence.isActive()) {
                unorderedFrameSequence.cancel(SqlExecutionCircuitBreaker.STATE_CANCELLED);
            }
        }
    }

    private void clearBinding() {
        orderedCursor = -1;
        orderedFrameSequence = null;
        orderedQueue = null;
        orderedReduceTask = null;
        orderedSubSeq = null;
        unorderedFrameIndex = -1;
        unorderedFrameSequence = null;
        unorderedQueue = null;
        unorderedSubSeq = null;
        workerId = -1;
    }

    private void completeOwnership() {
        if (orderedFrameSequence != null) {
            final int shard = orderedFrameSequence.getShard();
            try {
                try {
                    orderedFrameSequence.onTaskReduced(orderedReduceTask);
                } finally {
                    // A lane task holds no queue slot, see PageFrameSequence.claimLaneSuccessor().
                    if (orderedCursor > -1) {
                        orderedSubSeq.done(orderedCursor);
                    }
                }
            } finally {
                orderedFrameSequence.getReduceFinishedCounter().incrementAndGet();
                dispatcher.signalProgress(orderedFrameSequence, shard);
            }
        } else if (unorderedFrameSequence != null) {
            try {
                unorderedFrameSequence.onQueuedFrameDone(unorderedFrameIndex);
            } finally {
                unorderedFrameSequence.signalProgress();
            }
        }
    }

    // The frame stays bound while the reducer runs, so a park freezes owning exactly this cursor;
    // the cleared binding is what tells completeOwnership() the cursor is already done. A lane task that the fiber took
    // with PageFrameSequence.claimLaneSuccessor() holds no cursor: subSeq is null and cursor -1. Returns the next task of
    // the lane when the fiber takes it.
    @Nullable
    private PageFrameReduceTask reduceOrderedFrame(
            @Nullable MCSequence subSeq,
            long cursor,
            PageFrameReduceTask reduceTask,
            PageFrameSequence<?> frameSequence
    ) {
        PageFrameReduceTask laneTask = null;
        boolean isLaneContinued = frameSequence.hasLanes();
        this.orderedCursor = cursor;
        this.orderedReduceTask = reduceTask;
        this.orderedFrameSequence = frameSequence;
        batch.addRows(reduceTask.getTaskRowCount());
        try {
            if (frameSequence.isTaskActive(reduceTask.getTaskIndex())) {
                circuitBreaker.init(frameSequence.getCircuitBreaker());
                PageFrameReduceJob.reduce(workerId, record, circuitBreaker, reduceTask, frameSequence, null);
            }
        } catch (Throwable th) {
            if (frameSequence.isReducerFailureReportable(th)) {
                frameSequence.onReducerError(reduceTask, th);
                LOG.error()
                        .$("reduce error [error=").$(th)
                        .$(", id=").$(frameSequence.getId())
                        .$(", taskType=").$(reduceTask.getTaskType())
                        .$(", frameIndex=").$(reduceTask.getFrameIndex())
                        .$(", frameCount=").$(frameSequence.getFrameCount())
                        .I$();
            }
            if (th instanceof Error error) {
                // The error ends the fiber, so it leaves the next task of the lane staged, for the owner to end, see
                // PageFrameSequence.skipStagedTasks().
                isLaneContinued = false;
                throw error;
            }
        } finally {
            this.orderedCursor = -1;
            this.orderedReduceTask = null;
            this.orderedFrameSequence = null;
            try {
                MemoryTracker.detachResourceMemoryCurrentThread();
            } finally {
                // Before the task is marked, see PageFrameSequence.claimLaneSuccessor().
                if (isLaneContinued) {
                    laneTask = frameSequence.claimLaneSuccessor(reduceTask.getTaskIndex());
                }
                if (laneTask == null) {
                    endOrderedTask(subSeq, cursor, reduceTask, frameSequence);
                } else {
                    try {
                        endOrderedTask(subSeq, cursor, reduceTask, frameSequence);
                        PageFrameSequence.onLaneTaskClaimed(laneTask);
                    } catch (Throwable th) {
                        frameSequence.failLaneTask(laneTask, th);
                        throw th;
                    }
                }
            }
        }
        return laneTask;
    }

    // Marks a reduced task and frees its queue slot, if it holds one.
    private void endOrderedTask(
            @Nullable MCSequence subSeq,
            long cursor,
            PageFrameReduceTask reduceTask,
            PageFrameSequence<?> frameSequence
    ) {
        final int shard = frameSequence.getShard();
        try {
            try {
                frameSequence.onTaskReduced(reduceTask);
            } finally {
                if (subSeq != null) {
                    subSeq.done(cursor);
                }
            }
        } finally {
            frameSequence.getReduceFinishedCounter().incrementAndGet();
            dispatcher.signalProgress(frameSequence, shard);
        }
    }

    // Reduces the next tasks of the lane that the fiber took, see PageFrameSequence.stagedTasks, while the batch goes on.
    // Once the batch is spent, the fiber launches a fiber for the next task, which the runtime schedules with the rest of
    // the work, so the lane neither keeps this carrier nor waits for the owner.
    private void reduceLane(@Nullable PageFrameReduceTask laneTask, PageFrameSequence<?> frameSequence) {
        while (laneTask != null) {
            if (!batch.shouldContinue() && dispatcher.tryLaunchLaneTask(workerId, frameSequence, laneTask)) {
                return;
            }
            // The task stays bound while switchTo() may park or fail, as a queue frame does, so that onError() and
            // completeOwnership() end it.
            orderedReduceTask = laneTask;
            orderedFrameSequence = frameSequence;
            batch.switchTo(frameSequence.getDispatchContext());
            laneTask = reduceOrderedFrame(null, -1, laneTask, frameSequence);
        }
    }

    private void endUnorderedFrame(int frameIndex, UnorderedPageFrameSequence<?> frameSequence) {
        try {
            frameSequence.onQueuedFrameDone(frameIndex);
        } finally {
            dispatcher.signalProgress(frameSequence);
        }
    }

    private int reduceUnorderedFrame(int frameIndex, UnorderedPageFrameSequence<?> frameSequence) {
        int nextFrame = -1;
        boolean isLaneContinued = true;
        this.unorderedFrameIndex = frameIndex;
        this.unorderedFrameSequence = frameSequence;
        batch.addRows(frameSequence.getFrameRowCount(frameIndex));
        try {
            if (frameSequence.isActive()) {
                circuitBreaker.init(frameSequence.getCircuitBreaker());
                UnorderedPageFrameReduceJob.reduce(workerId, record, circuitBreaker, frameIndex, frameSequence, null);
            }
        } catch (Throwable th) {
            if (frameSequence.isReducerFailureReportable(th)) {
                frameSequence.setError(th);
                LOG.error()
                        .$("reduce error [error=").$(th)
                        .$(", id=").$(frameSequence.getId())
                        .$(", frameIndex=").$(frameIndex)
                        .$(", frameCount=").$(frameSequence.getFrameCount())
                        .I$();
            }
            if (th instanceof Error error) {
                isLaneContinued = false;
                throw error;
            }
        } finally {
            this.unorderedFrameIndex = -1;
            this.unorderedFrameSequence = null;
            try {
                MemoryTracker.detachResourceMemoryCurrentThread();
            } finally {
                if (isLaneContinued) {
                    nextFrame = frameSequence.nextLaneFrame(frameIndex);
                }
                if (nextFrame < 0) {
                    endUnorderedFrame(frameIndex, frameSequence);
                }
            }
        }
        return nextFrame;
    }

    private void reduceUnorderedLane(int laneFrame, UnorderedPageFrameSequence<?> frameSequence) {
        while (laneFrame > -1) {
            if (!batch.shouldContinue() && dispatcher.tryLaunchUnorderedLaneTask(workerId, frameSequence, laneFrame)) {
                return;
            }
            unorderedFrameIndex = laneFrame;
            unorderedFrameSequence = frameSequence;
            batch.switchTo(frameSequence.getDispatchContext());
            laneFrame = reduceUnorderedFrame(laneFrame, frameSequence);
        }
    }

    private void recycle() {
        batch.clear();
        clearBinding();
        circuitBreaker.clear();
        try {
            record.of(null);
        } finally {
            try {
                tryReopen();
            } finally {
                pool.release(this);
            }
        }
    }
}
