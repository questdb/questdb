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

import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.batch.scan.ScanPrefilter;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The delivery of drivers that keep what they produce in the {@link PipelineSink} their segment ends in, so the drivers
 * publish no batch and the consumer takes none. A driver whose input ended finishes its state and claims a part of the
 * round that runs, or parks until a later one has a part for it: the driver that ends a round, that of the finishes or
 * one of parts, combines what is left and wakes as many as the parts keep busy. The delivery ends with the round that
 * leaves nothing. Drivers whose operators keep all their rows themselves have no sink, and the delivery ends once each
 * driver found no morsel left. The first failure to arrive ends the execution at once, unless a push can end the input:
 * then the drivers read the morsels before the failed one, and the failure counts if the sink needs it.
 */
final class LocalSinks extends SegmentDelivery.Headless {
    // what a driver does that runs no part: it finishes its state, or it claims the next part
    private static final int CLAIMING = -2;
    // 128-byte stride (32 ints) per driver eliminates cache-line false sharing across x86 (64B) and ARM64 (128B) cores
    private static final int DRIVER_PART_SHIFT = 5;
    private static final int FINISHING = -1;
    // the part each driver runs, which it alone reads, padded by DRIVER_PART_SHIFT
    private final IntList driverParts = new IntList();
    private final ObjList<BatchDriver> roundWakeups = new ObjList<>(0);
    private final ObjList<BatchDriver> waitingDrivers = new ObjList<>(0);
    // what the execution measures as EXPLAIN ANALYZE runs it, or null
    private @Nullable PlanAnalysis analysis;
    // optional dependent-pipeline handoff invoked by the last finishing driver when local delivery completes cleanly
    private volatile @Nullable Runnable completionHandoff;
    private int completedParts;
    private boolean isComplete;
    private int nextPart;
    // the parts of the round, those of the first one being the states of the drivers
    private int partCount;
    private @Nullable PipelineSink sink;
    // the operation the sink works for, where an analysis measures it
    private int step;

    LocalSinks(MorselCoordinator scheduler) {
        super(scheduler, true);
    }

    @Override
    public boolean canEndInput() {
        return sink != null && sink.canEndInput();
    }

    long enoughRows() {
        return sink != null ? sink.enoughRows() : Long.MAX_VALUE;
    }

    @Override
    public Finish finishNext(BatchDriver driver) {
        final int index = driver.getDriverIndex();
        final int partSlot = index << DRIVER_PART_SHIFT;
        int part = driverParts.getQuick(partSlot);
        if (part == CLAIMING) {
            synchronized (this) {
                if (isComplete) {
                    return Finish.DONE;
                }
                if (nextPart == partCount) {
                    driver.park();
                    waitingDrivers.add(driver);
                    return Finish.PARKED;
                }
                part = nextPart++;
            }
            driverParts.setQuick(partSlot, part);
        }
        final boolean isEnded;
        final int caller = enter();
        try {
            isEnded = sink == null || (part == FINISHING ? sink.finish(index) : sink.merge(part, index));
        } finally {
            leave(caller);
        }
        if (!isEnded) {
            return Finish.CALL_AGAIN;
        }
        driverParts.setQuick(partSlot, CLAIMING);
        synchronized (this) {
            if (++completedParts < partCount) {
                if (nextPart == partCount) {
                    driver.park();
                    waitingDrivers.add(driver);
                    return Finish.PARKED;
                }
                return Finish.CALL_AGAIN;
            }
        }
        // no other driver runs a part, and none claims one before the next round begins
        if (driver.checkCancelled()) {
            return Finish.DONE;
        }
        final boolean isFailed = hasFailed();
        final int parts;
        final int planner = enter();
        try {
            parts = sink == null || isFailed ? 0 : sink.combine();
        } finally {
            leave(planner);
        }
        if (parts == 0 && !isFailed) {
            final Runnable handoff = completionHandoff;
            if (handoff != null) {
                completionHandoff = null;
                try {
                    handoff.run();
                } finally {
                    beginRound(0, partSlot);
                }
                return Finish.DONE;
            }
        }
        beginRound(parts, partSlot);
        return parts == 0 ? Finish.DONE : Finish.CALL_AGAIN;
    }

    @Override
    public int getBatchWriterCount() {
        return 0;
    }

    @Override
    public boolean isArrivalFailure() {
        return !canEndInput();
    }

    @Override
    public synchronized boolean isEnded() {
        return isComplete;
    }

    /**
     * An input that a push can end starts with morsels of one batch, which double each time all drivers claimed one: so
     * the drivers share the first rows, and read about as many past the end as before it at most.
     */
    @Override
    public int morselRowLimit() {
        return morselRowLimit(scheduler.getClaimedCount());
    }

    @Override
    public int morselRowLimit(int claimedCount) {
        final int limit = super.morselRowLimit();
        if (!canEndInput()) {
            return limit;
        }
        final int doublings = claimedCount / driverCount;
        // a limit that is no doubled batch, as that of an execution without one, ends the doubling as well
        final int most = Integer.SIZE - 1 - Integer.numberOfLeadingZeros(limit / BatchRuntime.BATCH_ROW_COUNT);
        return doublings < most ? BatchRuntime.BATCH_ROW_COUNT << doublings : limit;
    }

    @Override
    public DriverPipeline.Step produce(BatchDriver driver) {
        return driver.produceLocally();
    }

    /**
     * Unreachable: the pipelines of local sinks hand their rows to {@link #accept}, so no lease reaches the delivery.
     */
    @Override
    public int publish(BatchLease lease) {
        throw new UnsupportedOperationException();
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        completionHandoff = null;
        roundWakeups.clear();
        clearTracker();
        return failure;
    }

    @Override
    public void stop() {
        completionHandoff = null;
    }

    @Override
    public @Nullable BatchLease take(ObjList<BatchDriver> wakeups) {
        return null;
    }

    /**
     * Begins a round of {@code parts} parts on the driver that ended the last one, reserving part 0 for the caller
     * so no woken peer can finish the round before all peer wakeups drain, and popping all peer wakeups under one lock.
     */
    private void beginRound(int parts, int callerPartSlot) {
        final int woken;
        synchronized (this) {
            completedParts = 0;
            isComplete = parts == 0;
            nextPart = parts > 0 ? 1 : 0;
            partCount = parts;
            roundWakeups.clear();
            woken = parts > 1 ? Math.min(parts - 1, waitingDrivers.size()) : 0;
            for (int i = 0; i < woken; i++) {
                roundWakeups.add(waitingDrivers.popLast());
            }
        }
        if (parts > 0) {
            driverParts.setQuick(callerPartSlot, 0);
        }
        if (woken > 0) {
            try {
                for (int i = 0; i < woken; i++) {
                    roundWakeups.getQuick(i).wakeIfParked();
                }
            } finally {
                roundWakeups.clear();
            }
        }
    }

    /**
     * The current thread works for the operation of the sink until it {@link #leave leaves}, where an analysis measures
     * the execution.
     */
    private int enter() {
        return analysis != null ? analysis.enter(step) : 0;
    }

    /**
     * Whether a morsel failed whose rows the sink needs, or failed with a non-row error (such as OOM or a defect).
     * The scheduler forgets only row-level failures of unneeded morsels.
     */
    private boolean hasFailed() {
        final int failed = scheduler.getFailedMorsel();
        if (failed < 0) {
            return false;
        }
        if (sink == null || !scheduler.isErrorForgettable() || sink.needsMorsel(failed)) {
            return true;
        }
        scheduler.endInput(failed);
        return false;
    }

    private void leave(int caller) {
        if (analysis != null) {
            analysis.leave(caller);
        }
    }

    /**
     * Takes a batch the pipeline of driver {@code driver} produced from morsel {@code ordinal}.
     */
    void accept(int driver, int ordinal, BatchView batch) {
        if (sink == null) {
            throw new IllegalStateException("terminal batch operator produced rows");
        }
        final int caller = enter();
        try {
            sink.push(driver, ordinal, batch);
        } finally {
            leave(caller);
        }
    }

    /**
     * Completes the sink on the consumer, for {@code driverCount} drivers that have nothing to read and do not start, or
     * for the only one, whose rows the consumer pushed itself, unless a morsel failed whose rows the sink needs.
     */
    void completeAlone(int driverCount, SqlExecutionCircuitBreaker circuitBreaker) {
        if (sink != null && !hasFailed()) {
            sink.completeAlone(driverCount, circuitBreaker);
            final Runnable handoff = completionHandoff;
            if (handoff != null) {
                completionHandoff = null;
                handoff.run();
            }
        }
    }

    void endLead() {
        if (sink != null) {
            sink.endLead();
        }
    }

    @Nullable ScanPrefilter getScanPrefilter() {
        return sink != null ? sink.getScanPrefilter() : null;
    }

    boolean hasSink() {
        return sink != null;
    }

    boolean isLeadComplete() {
        return sink == null || sink.isLeadComplete();
    }

    /**
     * Whether the drivers have a sink that needs a row, see {@link PipelineSink#needsInput()}, or keep their rows themselves.
     */
    boolean needsInput() {
        return sink == null || sink.needsInput();
    }

    boolean wantsLead() {
        return sink != null && sink.wantsLead();
    }

    /**
     * Whether the sink needs the rows of morsel {@code ordinal} that no driver pushed yet.
     */
    boolean needsMorsel(int ordinal) {
        return !canEndInput() || sink.needsMorsel(ordinal);
    }

    @Override
    void open(@Nullable MemoryTracker tracker, int driverCount) {
        super.open(tracker, driverCount);
        completionHandoff = null;
        roundWakeups.clear();
        waitingDrivers.clear();
        final int required = driverCount << DRIVER_PART_SHIFT;
        if (driverParts.size() < required) {
            driverParts.setPos(required);
        }
        for (int i = 0; i < driverCount; i++) {
            driverParts.setQuick(i << DRIVER_PART_SHIFT, FINISHING);
        }
        completedParts = 0;
        isComplete = false;
        nextPart = driverCount;
        partCount = driverCount;
    }

    void clearCompletionHandoff() {
        completionHandoff = null;
    }

    void setCompletionHandoff(@Nullable Runnable handoff) {
        completionHandoff = handoff;
    }

    /**
     * Makes the drivers keep their rows in {@code sink}, that of the execution that opened, see
     * {@link DriverSegment#deliverLocally}. {@code analysis}: what EXPLAIN ANALYZE measures of the execution, or null.
     */
    void setSink(PipelineSink sink, @Nullable PlanAnalysis analysis) {
        this.sink = sink;
        this.analysis = analysis;
        this.step = analysis != null ? analysis.stepOf(sink) : 0;
    }
}
