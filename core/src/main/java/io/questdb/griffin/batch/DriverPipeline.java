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

import io.questdb.griffin.batch.expr.NativeRun;
import io.questdb.griffin.batch.scan.AtomicFrameSlice;
import io.questdb.griffin.batch.scan.ScanAccess;
import io.questdb.griffin.batch.scan.MorselScan;
import io.questdb.cairo.CairoException;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

/**
 * The stages of one driver over the morsels it claims from {@link SegmentRows}, those of its source and then those of
 * the rows nothing matched of its RIGHT and FULL join steps: each advance runs them over the next batch of the morsel, or
 * resumes the stage that has more output first, and ends with the morsel. Its output goes to a lease that a
 * {@link BatchDriver} publishes, to the local sink of the driver's lane, or to the pipeline that reads this one as a
 * branch of a UNION, see {@link UnionInput}. The stages
 * run until the input of a morsel ends: none ends its output early, which the rows check as they are built,
 * see {@link BatchTraits#hasEarlyEnd()}, and none finishes, as the consumer of the segment merges what the drivers
 * keep. Once the input of a morsel ended, the stages end the morsel in order, each emitting through the stages after it
 * what it carried across the batches of the morsel, see {@link BatchOperator#endMorsel}, and the advance after the last
 * of them ends with the morsel.
 */
public final class DriverPipeline extends StageChain {
    private final DriverSource driverSource;
    private final SegmentInput input;
    private final int inputPhaseCount;
    private final Consumer<BatchView> nextOutput = batch -> output = batch;
    // the rows that stages hold back, a phase each after those of the source
    private final ObjList<LateRows.Reader> lateRows;
    private final BatchOpen.Step openLateRowsStep = this::openLateRows;
    private @Nullable BatchView output;
    // the late rows that the morsel reads, or null for a morsel of the source
    private @Nullable LateRows.Reader late;
    private @Nullable BooleanSupplier stopCheck;

    /**
     * The pipeline of {@code operators}, of which it owns the first {@code ownedCount}, over the phases of
     * {@code source}, the source of {@code input} for the driver, and then {@code lateRows}, writing through stage
     * outputs of its own when it publishes no lease, with {@code ownsOutputs}. Takes the source and the readers.
     * {@code memory}: see {@link StageChain}.
     */
    DriverPipeline(SegmentInput input, DriverSource source, ObjList<LateRows.Reader> lateRows, ObjList<BatchOperator> operators,
                   int ownedCount, boolean ownsOutputs, @Nullable ExecutionMemory memory) {
        super(source, operators, ownedCount, ownsOutputs, memory);
        this.input = input;
        this.driverSource = source;
        this.inputPhaseCount = input.getPhaseCount();
        this.lateRows = lateRows;
        if (operators.size() > 0) {
            // the chain takes long batches apart for a stage that reads no such batch
            source.serveLongBatches();
        }
    }

    @Override
    public void close() {
        Throwable failure = Misc.freeObjListBestEffort(null, lateRows);
        try {
            super.close();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Publishes the next output batch of the driver, written through {@code outputs}, into {@code lease}. The consumer of the
     * segment has enough with {@code enoughRows} rows of all drivers, see {@link BatchSource#demand}.
     */
    Step advance(StageOutputs outputs, BatchLease lease, long enoughRows) {
        final Step step = drive(lease, outputs.getViews(), Long.MAX_VALUE, enoughRows);
        if (step == Step.OUTPUT) {
            outputs.finishPublish(pendingInputs.size() == 0);
        }
        return step;
    }

    /**
     * Hands the next output batch of the driver to {@code sink}, the local sink of its lane.
     */
    Step advanceLocal(Consumer<BatchView> sink, long enoughRows) {
        assert outputs.size() == operators.size();
        return drive(sink, outputs, Long.MAX_VALUE, enoughRows) == Step.END ? Step.END : Step.NO_OUTPUT;
    }

    public void beginOpen(BatchOpen open) throws SqlException {
        endingStage = -1;
        clearDrain();
        beginChain(open);
        if (lateRows.size() > 0) {
            open.then(openLateRowsStep);
        }
    }

    /**
     * See {@link DriverSource#canClaimAtOnce}.
     */
    public boolean canClaimAtOnce(int phase) {
        return phase < inputPhaseCount && driverSource.canClaimAtOnce(phase);
    }

    /**
     * Claims the next morsel of phase {@code phase} of the rows, see {@link SegmentRows}, of at most {@code maxRows} rows
     * of the source; false when the phase has none left.
     */
    public boolean claim(int phase, int maxRows) {
        if (phase < inputPhaseCount) {
            late = null;
            final int caller = enterStage(-1);
            try {
                return driverSource.claimNext(phase, maxRows);
            } finally {
                leaveStage(caller);
            }
        }
        late = lateRows.getQuick(phase - inputPhaseCount);
        return late.claimNext();
    }

    /**
     * Materializes slice {@code slice} of a published {@link AtomicFrameSlice} lock-free outside the scheduler lock.
     */
    public void claimAtomicSlice(AtomicFrameSlice atomic, int slice) {
        late = null;
        driverSource.claimAtomicSlice(atomic, slice);
    }

    /**
     * Publishes remaining slices of an open native frame for lock-free claiming, or null when unavailable.
     */
    public @Nullable AtomicFrameSlice tryPublishAtomicFrame(int phase, int maxRows, int baseOrdinal) {
        return phase < inputPhaseCount ? driverSource.tryPublishAtomicFrame(phase, maxRows, baseOrdinal) : null;
    }

    /**
     * See {@link DriverSource#claimedRows()}; 0 for late rows.
     */
    public int claimedRows() {
        return isReadingLateRows() ? 0 : driverSource.claimedRows();
    }

    @Override
    public boolean looksUpFrames() {
        return super.looksUpFrames() || driverSource.looksUpFrames();
    }

    @Override
    public Object physicalSource() {
        return input;
    }

    /**
     * The source of the pipeline, whose windows a gather charges for the storage the driver's leases publish.
     */
    public DriverSource getSource() {
        return driverSource;
    }

    boolean hasAlwaysEmptyInputStage() {
        if (lateRows.size() != 0) {
            return false;
        }
        for (int i = 0, n = operators.size(); i < n; i++) {
            final BatchOperator op = operators.getQuick(i);
            if (op.isAlwaysEmpty()) {
                return true;
            }
            final BatchTraits traits = op.traits();
            if (!traits.isStream() || traits.evaluation() != BatchTraits.Evaluation.AHEAD) {
                return false;
            }
        }
        return false;
    }

    /**
     * Whether the consumer of the segment needs no more rows than a stage has read, see
     * {@link BatchOperator#hasEnoughInput}.
     */
    boolean hasEnoughInput() {
        for (int i = 0, n = operators.size(); i < n; i++) {
            if (operators.getQuick(i).hasEnoughInput()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether the claimed morsel holds late rows, which the query holds already.
     */
    public boolean isReadingLateRows() {
        return late != null;
    }

    /**
     * Whether a stage has more to do with the last batch of the source, or drains rows before a deferred error.
     */
    boolean isResumable() {
        return resumableStages.notEmpty() || drainingStage >= 0;
    }

    /**
     * Has the stages leave the morsel that the driver leaves, see {@link BatchOperator#leaveMorsel}.
     */
    public @Nullable Throwable leaveMorsel(@Nullable Throwable failure) {
        endingStage = -1;
        clearDrain();
        if (failure == null) {
            dropMorselInputs();
        } else {
            dropInputs();
        }
        if (late == null) {
            failure = driverSource.leaveMorsel(failure);
        }
        for (int i = late == null ? 0 : late.getEntryStage(), n = operators.size(); i < n; i++) {
            failure = operators.getQuick(i).leaveMorsel(failure);
        }
        return failure;
    }

    /**
     * The next output batch of the morsel for the pipeline that reads this one, whose consumer still reads {@code demand}
     * rows and has enough with {@code enoughRows}, see {@link BatchSource#demand}: one without rows when a step put none
     * out, or null at the end of the morsel.
     */
    public @Nullable BatchView next(long demand, long enoughRows) {
        return switch (drive(nextOutput, outputs, demand, enoughRows)) {
            case OUTPUT -> output;
            case NO_OUTPUT -> NO_ROWS;
            case END -> null;
        };
    }

    /**
     * Opens the claimed morsel, morsel {@code ordinal} of the segment, see {@link BatchOperator#openMorsel}.
     */
    public void openMorsel(int ordinal) {
        endingStage = -1;
        clearDrain();
        setTailGroupMorsel(ordinal);
        if (late == null) {
            final int caller = enterStage(-1);
            try {
                driverSource.openMorsel(ordinal);
            } finally {
                leaveStage(caller);
            }
        }
        // late rows pass none of the stages before the one they enter, see endMorsel
        for (int i = late == null ? 0 : late.getEntryStage(), n = operators.size(); i < n; i++) {
            operators.getQuick(i).openMorsel(ordinal);
        }
    }

    public @Nullable Throwable release(@Nullable Throwable failure) {
        final StageMeter activeMeter = meter;
        meter = null;
        if (activeMeter != null) {
            final MorselScan scan = input.getScan();
            if (scan != null) {
                long dropped = 0;
                for (int i = 0, n = operators.size(); i < n; i++) {
                    dropped += operators.getQuick(i).getDictionaryDroppedRows();
                }
                if (dropped > 0) {
                    activeMeter.getAnalysis().addScanDictionaryDroppedRows(scan, dropped);
                }
            }
        }
        endingStage = -1;
        output = null;
        late = null;
        for (int i = 0, n = lateRows.size(); i < n; i++) {
            failure = lateRows.getQuick(i).release(failure);
        }
        return releaseChain(failure, false);
    }

    @Override
    @Nullable ScanAccess scanAccess(int stage) {
        // a driver reads one morsel at a time, which no stage reads the scan of
        return null;
    }

    void setStopCheck(BooleanSupplier stopCheck) {
        this.stopCheck = stopCheck;
    }

    @Override
    @Nullable BooleanSupplier stopCheck() {
        return stopCheck;
    }

    /**
     * The consumer of the segment keeps the last rows, see {@link BatchSource#resumeAfterErrors()}.
     */
    void resumeAfterErrors() {
        resumeAfterErrors(operators.size());
    }

    /**
     * The consumer of the pipeline takes long batches, see {@link BatchSource#serveLongBatches}.
     */
    void serveLongBatches() {
        if (operators.size() == 0) {
            driverSource.serveLongBatches();
        }
    }

    /**
     * Restores standard {@link BatchRuntime#BATCH_ROW_COUNT} batches when a consumer switches from
     * long batches back to standard batches on a reused execution.
     */
    public void serveNormalBatches() {
        if (operators.size() == 0) {
            driverSource.serveNormalBatches();
        }
    }

    /**
     * Sets the bytes that a stage may write at once, here and in the pipelines that this one reads, 0 for any number.
     */
    public void setBatchByteLimit(long bytes) {
        batchByteLimit = bytes;
        driverSource.setBatchByteLimit(bytes);
    }

    private Step drive(Consumer<BatchView> sink, ObjList<BatchView> stageOutputs, long demand, long enoughRows) {
        final int stageCount = operators.size();
        prepareChain(true);
        this.demand = demand;
        // the consumer may not have counted the last batches of the driver yet
        this.enoughRows = Math.min(this.enoughRows, enoughRows);
        final int stage;
        BatchView input;
        boolean isResumed = false;
        NativeRun resumedRun = null;
        SlicedInput resumedSlice = null;
        if (resumableStages.notEmpty()) {
            stage = resumableStages.pop();
            input = pendingInputs.popLast();
            resumedRun = pendingRuns.popLast();
            resumedSlice = pendingSlices.popLast();
            isResumed = true;
        } else if (drainingStage >= 0 || endingStage >= 0) {
            return advanceTailLoop(drainingStage >= 0, sink, stageOutputs, stageCount);
        } else {
            if (late != null) {
                stage = late.getEntryStage();
                try {
                    input = nextLate(stage - 1, stageOutputs);
                } catch (QueryPendingException pending) {
                    throw pending;
                } catch (RuntimeException e) {
                    failAndStartDrain(stage - 1, e, stageCount);
                    return advanceTailLoop(true, sink, stageOutputs, stageCount);
                }
            } else {
                stage = 0;
                input = pullOrDrain(stageCount);
                if (input == DRAIN_STARTED) {
                    return advanceTailLoop(true, sink, stageOutputs, stageCount);
                }
            }
            if (input == null) {
                // the stages before the one the rows enter carry nothing
                endingStage = stage;
                return advanceTailLoop(false, sink, stageOutputs, stageCount);
            }
            if (input.getRowError() == null && input.getRowCount() == 0) {
                return Step.NO_OUTPUT;
            }
        }
        return runAndDeliver(stage, input, sink, stageOutputs, stageCount, isResumed, resumedRun, resumedSlice);
    }

    private Step advanceTailLoop(boolean isDrain, Consumer<BatchView> sink, ObjList<BatchView> stageOutputs, int stageCount) {
        while (true) {
            final boolean isDraining = isDrain || drainingStage >= 0;
            if ((isDraining ? drainingStage : endingStage) >= stageCount) {
                if (isDraining) {
                    rethrowDeferredError();
                } else {
                    endingStage = -1;
                }
                return Step.END;
            }
            final BatchView output = advanceTailOrDrain(stageOutputs, stageCount, isDraining);
            if (output == DRAIN_STARTED) {
                isDrain = true;
                continue;
            }
            if (output == NO_ROWS) {
                return Step.NO_OUTPUT;
            }
            if (output != null) {
                return runAndDeliver(tailNextStage, output, sink, stageOutputs, stageCount, false, null, null);
            }
        }
    }

    private Step runAndDeliver(
            int stage,
            BatchView input,
            Consumer<BatchView> sink,
            ObjList<BatchView> stageOutputs,
            int stageCount,
            boolean isResumed,
            @Nullable NativeRun resumedRun,
            @Nullable SlicedInput resumedSlice
    ) {
        final BatchView output = runOrDrain(stage, input, stageOutputs, stageCount, isResumed, resumedRun, resumedSlice);
        if (output == DRAIN_STARTED) {
            return advanceTailLoop(true, sink, stageOutputs, stageCount);
        }
        assert finishStage < 0 : "an operator of a driver ended its output early";
        return deliverOutput(sink, output, stageCount) ? Step.OUTPUT : Step.NO_OUTPUT;
    }

    /**
     * The next batch of the late rows of {@code stage}, or null at their end.
     */
    private @Nullable BatchView nextLate(int stage, ObjList<BatchView> stageOutputs) {
        assert late != null;
        final BatchView output = stageOutputs.getQuick(stage);
        final BatchView batch;
        final int caller = enterStage(stage);
        try {
            batch = late.next(output) ? output : null;
        } finally {
            leaveStage(caller);
        }
        if (meter != null) {
            meter.addRows(stage, batch);
        }
        return batch;
    }

    private void openLateRows(BatchOpen open) throws SqlException {
        for (int i = 0, n = lateRows.size(); i < n; i++) {
            lateRows.getQuick(i).open(open);
        }
    }

    enum Step {
        OUTPUT, NO_OUTPUT, END
    }
}
