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

import io.questdb.griffin.batch.agg.FirstObservation;
import io.questdb.griffin.batch.join.RuntimeFilter;
import io.questdb.griffin.batch.scan.MorselScan;
import io.questdb.cairo.CairoException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The rows that drivers put out: those of an input, see {@link SegmentInput}, through the stages that each driver runs
 * over them, then those that stages hold back, such as a RIGHT join its rows that nothing matched, see {@link LateRows}. A
 * {@link DriverSegment} delivers the rows to its consumer, and a {@link UnionInput} hands those of its branches to the
 * stages above the UNION.
 * <p>
 * The drivers read the rows in phases, one after another: those of the input, then one for each such stage, whose rows
 * wait until the drivers completed the phases before. The consumer prepares a phase that reads what other drivers
 * produce, such as the builds of a join or the groups of an aggregation, before the drivers read it, see
 * {@link #prepare}. Owns the input, what the rows prepare and the stages of each driver until its pipeline takes them,
 * see {@link #newPipeline}.
 */
public final class SegmentRows implements QuietCloseable {
    // the stages of the first driver, which its pipeline owns
    private final ObjList<BatchOperator> firstStages;
    // the input, where the drivers of another segment run the stages over its rows, or null
    private final @Nullable HandedOutInput handedInput;
    private final SegmentInput input;
    private final int inputPhaseCount;
    private final boolean isRowPreserving;
    // what the execution leaves to the next one, or null
    private final @Nullable ExecutionMemory memory;
    private final int ownedCount;
    private final long ownedRowBytes;
    private final SegmentSpec spec;
    // the stages of each driver, null once its pipeline took them
    private final ObjList<ObjList<BatchOperator>> stages;
    private final ChainTraits traits;
    private final BatchOpen.Step openPreparationsStep = this::openPreparations;
    // what the execution measures as EXPLAIN ANALYZE runs it, or null
    private @Nullable PlanAnalysis analysis;
    // the first phase of the input that holds a row, once the scheduler prepared the input
    private int firstPhase;
    // the most rows of a morsel of the open input, see #sizeMorsels
    private int morselRowLimit;

    /**
     * {@code stages}: the stages that each driver runs over {@code input}, which declare {@code traits} together.
     * {@code spec}: what the rows prepare and hold besides. {@code memory}: what the execution leaves to the next one, or
     * null. Takes the input, the stages and the spec. Rejects a stage that may end its output early, see
     * {@link BatchTraits#hasEarlyEnd()}, before it takes anything: a driver runs its stages over each morsel to its end, so
     * such a stage would end every later morsel of its driver at once.
     */
    public SegmentRows(SegmentInput input, ObjList<ObjList<BatchOperator>> stages, ChainTraits traits, SegmentSpec spec, @Nullable ExecutionMemory memory) {
        final ObjList<BatchOperator> first = stages.getQuick(0);
        if (traits.getEarlyEndStage() >= 0) {
            throw new IllegalArgumentException("a driver cannot run an operator that ends its output early [operator="
                    + first.getQuick(traits.getEarlyEndStage()).getClass().getSimpleName() + ']');
        }
        this.input = input;
        this.handedInput = input instanceof HandedOutInput handed ? handed : null;
        this.stages = stages;
        this.firstStages = first;
        this.traits = traits;
        this.spec = spec;
        this.memory = memory;
        this.inputPhaseCount = input.getPhaseCount();
        this.ownedCount = spec.getBorrowedFrom() >= 0 ? spec.getBorrowedFrom() : first.size();
        final MorselScan scan = input.getScan();
        this.isRowPreserving = (scan == null || scan.canCountRows()) && traits.isRowPreserving() && !spec.hasWaitingGate();
        final long inputBytes = input.ownedRowBytes();
        this.ownedRowBytes = inputBytes < 0 || traits.ownedRowBytes() < 0 ? -1 : inputBytes + traits.ownedRowBytes();
        if (handedInput == null && input.needsPreparation(0)) {
            spec.getScheduler().add(new InputPreparation(), -1);
        }
    }

    @Override
    public void close() {
        Throwable failure = null;
        for (int i = 0, n = stages.size(); i < n; i++) {
            final ObjList<BatchOperator> driverStages = stages.getQuick(i);
            if (driverStages != null) {
                for (int j = 0, m = Math.min(ownedCount, driverStages.size()); j < m; j++) {
                    final BatchOperator stage = driverStages.getQuick(j);
                    driverStages.setQuick(j, null);
                    failure = Misc.freeBestEffort(failure, stage);
                }
            }
        }
        failure = Misc.freeBestEffort(failure, spec);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, input));
    }

    /**
     * Applies published dynamic runtime filters to this segment's input before drivers start phase 0.
     * Returns {@code false} if an empty filter or empty partition intersection proves phase 0 produces 0 rows.
     */
    boolean applyRuntimeFilters() {
        if (!hasRuntimeFilters()) {
            return true;
        }
        for (int i = 0, n = firstStages.size(); i < n; i++) {
            if (firstStages.getQuick(i).hasEmptyRuntimeFilter()) {
                return false;
            }
        }
        return input.applyRuntimeFilters();
    }

    /**
     * Opens the input, then the preparations of an execution, as steps of {@code open}.
     */
    public void beginOpen(BatchOpen open) throws SqlException {
        firstPhase = 0;
        analysis = PlanAnalysis.of(open.getExecutionContext());
        final int caller = analysis != null ? analysis.enter(input) : 0;
        try {
            input.beginOpen(open);
        } finally {
            if (analysis != null) {
                analysis.leave(caller);
            }
        }
        open.then(openPreparationsStep);
    }

    /**
     * Whether a stage may end the input before its last row, see {@link BatchOperator#canEndInput()}.
     */
    boolean canEndInput() {
        for (int i = 0, n = firstStages.size(); i < n; i++) {
            if (firstStages.getQuick(i).canEndInput()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether a driver may open once the first phase is {@link #prepare prepared}: its open does not wait, and what is
     * prepared is the input alone, see {@link SegmentInput#canOpenLate()}.
     */
    boolean canOpenLate() {
        final SegmentScheduler scheduler = spec.getScheduler();
        if (handedInput != null || waitsAtOpen() || !(scheduler.isEmpty() || scheduler.isSingle() && input.canOpenLate())) {
            return false;
        }
        if (!input.canOpenDriversLate()) {
            return false;
        }
        for (int i = 0, n = firstStages.size(); i < n; i++) {
            if (!firstStages.getQuick(i).canOpenLate()) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether the consumer may {@link #prepare} {@code phase} and do other work while that waits, see
     * {@link SegmentInput#canPrepareAhead}.
     */
    boolean canPrepareAhead(int phase) {
        return phase > 0 && phase < inputPhaseCount && input.canPrepareAhead(phase);
    }

    /**
     * The rows when the snapshot of the input tells them without counting, see {@link BatchSource#calculateSize()}, or -1.
     * {@code isDirectCount}: see {@link SegmentSpec.SizeCalculator}.
     */
    public long calculateSize(boolean isDirectCount) {
        final SegmentSpec.SizeCalculator calculator = spec.getSizeCalculator();
        if (calculator != null) {
            return calculator.calculateSize(isDirectCount);
        }
        return !isRowPreserving ? -1 : isClosed() ? 0 : input.calculateSize();
    }

    /**
     * The consumer has read every row, see {@link SegmentInput#finishRead()}.
     */
    public void finishRead() {
        input.finishRead();
    }

    /**
     * The drivers that work for the preparations of the rows now, see {@link SegmentPreparation#getBusyDriverCount()}.
     */
    public int getBusyDriverCount() {
        return spec.getScheduler().getBusyDriverCount();
    }

    int getDriverCount() {
        return stages.size();
    }

    /**
     * The drivers that find a morsel at most in the open input, or in the rows nothing matched of the steps.
     */
    int getDriverLimit() {
        return Math.max(1, morselCount());
    }

    /**
     * The morsels the open rows have at most, or {@link Integer#MAX_VALUE} when unbounded.
     */
    public int morselCount() {
        if (hasExternalLateRows() && !hasSmallSecondInputs()) {
            return Integer.MAX_VALUE;
        }
        if (isClosed()) {
            return 0;
        }
        return input.morselCount(morselRowLimit);
    }

    /**
     * The input, where the drivers of another segment run the stages over its rows, or null.
     */
    @Nullable HandedOutInput getHandedInput() {
        return handedInput;
    }

    public SegmentInput getInput() {
        return input;
    }

    public int getPhaseCount() {
        return inputPhaseCount + spec.getLateRows().size();
    }

    public SegmentSpec getSpec() {
        return spec;
    }

    ChainTraits getTraits() {
        return traits;
    }

    /**
     * Whether any dynamic runtime filter is attached to this segment's input or driver stages.
     */
    boolean hasRuntimeFilters() {
        if (input.hasRuntimeFilters()) {
            return true;
        }
        for (int i = 0, n = firstStages.size(); i < n; i++) {
            if (firstStages.getQuick(i).isDynamicFilter()) {
                return true;
            }
        }
        return false;
    }

    void collectStageUnbuiltProducedFilters(ObjList<RuntimeFilter> out) {
        spec.getScheduler().collectUnbuiltProducedFilters(out);
    }

    public void collectUnbuiltProducedFilters(ObjList<RuntimeFilter> out) {
        input.collectUnbuiltProducedFilters(out);
        spec.getScheduler().collectUnbuiltProducedFilters(out);
    }

    boolean hasStageUnreadyRuntimeFilter(ObjList<RuntimeFilter> candidates) {
        for (int i = 0, n = firstStages.size(); i < n; i++) {
            if (firstStages.getQuick(i).hasUnreadyRuntimeFilter(candidates)) {
                return true;
            }
        }
        return spec.getScheduler().hasUnreadyRuntimeFilter(candidates);
    }

    /**
     * Whether any still-unbuilt runtime filter in {@code candidates} is consumed by this segment's input, driver
     * stages, or preparations.
     */
    public boolean hasUnreadyRuntimeFilter(ObjList<RuntimeFilter> candidates) {
        return input.hasUnreadyRuntimeFilter(candidates) || hasStageUnreadyRuntimeFilter(candidates);
    }

    /**
     * Whether a step works long for each row, see {@link BatchOperator#hasCostlyRows}.
     */
    boolean hasCostlyRows() {
        if (input.hasCostlyRows()) {
            return true;
        }
        for (int i = 0, n = firstStages.size(); i < n; i++) {
            if (firstStages.getQuick(i).hasCostlyRows()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether a stage joins the rows to those of another input.
     */
    boolean hasSecondInput() {
        for (int i = 0, n = firstStages.size(); i < n; i++) {
            if (firstStages.getQuick(i).hasSecondInput()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether each input that the stages join the rows to has too few rows to share between drivers, see
     * {@link BatchOperator#hasSmallSecondInput()}.
     */
    public boolean hasSmallSecondInputs() {
        for (int i = 0, n = firstStages.size(); i < n; i++) {
            if (!firstStages.getQuick(i).hasSmallSecondInput()) {
                return false;
            }
        }
        return input.hasSmallSecondInputs();
    }

    /**
     * Whether nothing else of the execution waits for what the rows prepare, see
     * {@link SegmentPreparation#isSelfContained()}.
     */
    boolean isSelfContained() {
        return input.isSelfContained() && spec.getScheduler().isSelfContained();
    }

    /**
     * Whether one driver reads the rows of the open input, and what its stages join them to, sooner than several that
     * share them: the execution then runs a single driver, on the consumer.
     */
    public boolean isSmall() {
        if (!hasSmallSecondInputs()) {
            return false;
        }
        final long bound = workBound();
        if (bound < 0) {
            return false;
        }
        final int factor = morselWorkFactor();
        return factor <= 1
                ? BatchRuntime.isSmall(bound)
                : bound <= Math.max(1, BatchRuntime.BATCH_ROW_COUNT / factor);
    }

    int morselWorkFactor() {
        int factor = 1;
        for (int i = 0, n = firstStages.size(); i < n; i++) {
            final int stageFactor = firstStages.getQuick(i).morselWorkFactor();
            if (stageFactor > 1) {
                factor = (int) Math.min((long) factor * stageFactor, SegmentInput.MIN_MORSEL_ROWS);
            }
        }
        return factor;
    }

    /**
     * Whether one driver alone reads {@code phase}, see {@link SegmentPreparation.Host#useOneDriver} and {@link LateRows#isSolo()}.
     */
    public boolean isSolo(int phase) {
        return phase < inputPhaseCount ? input.isSolo(phase) : spec.getLateRows().getQuick(phase - inputPhaseCount).isSolo();
    }

    /**
     * The most rows of a morsel of {@code phase} of the open input, see {@link SegmentInput#morselRowLimit}.
     */
    public int morselRowLimit(int phase) {
        return phase >= inputPhaseCount ? Integer.MAX_VALUE : Math.min(morselRowLimit, input.morselRowLimit(phase));
    }

    /**
     * Whether the consumer must {@link #prepare} {@code phase} before the drivers read it.
     */
    public boolean needsPreparation(int phase) {
        return phase == 0 ? handedInput != null || !spec.getScheduler().isEmpty() || hasRuntimeFilters()
                : phase < inputPhaseCount && input.needsPreparation(phase);
    }

    /**
     * The pipeline of driver {@code driver} over the rows, once per driver, which takes the driver's stages.
     * {@code ownsOutputs}: see {@link DriverPipeline}.
     */
    DriverPipeline newPipeline(int driver, boolean ownsOutputs) {
        final ObjList<LateRows> rows = spec.getLateRows();
        final ObjList<LateRows.Reader> lateRows = new ObjList<>(rows.size());
        for (int i = 0, n = rows.size(); i < n; i++) {
            lateRows.add(rows.getQuick(i).newReader(driver));
        }
        final DriverPipeline pipeline = new DriverPipeline(input, input.newDriverSource(driver), lateRows, stages.getQuick(driver), ownedCount, ownsOutputs,
                driver == 0 ? memory : null);
        stages.setQuick(driver, null);
        return pipeline;
    }

    /**
     * The pipeline of driver {@code driver} over the rows, see {@link #newPipeline}, for the drivers of another segment,
     * which read the rows as its input: they publish batches that read the outputs of the stages, or their own stages keep
     * them.
     */
    DriverPipeline newInputPipeline(int driver) {
        final DriverPipeline pipeline = newPipeline(driver, true);
        pipeline.retainOutput();
        return pipeline;
    }

    /**
     * The bytes the stages declare they write for each row they read, -1 when one of them cannot tell.
     */
    public long ownedRowBytes() {
        return ownedRowBytes;
    }

    /**
     * Completes what the drivers read in {@code phase}, on the consumer before they read it, and returns the phase: what
     * the scheduler runs comes before the first phase, and an input of several phases prepares each other one. Returns a later
     * phase, which the caller prepares next, when the phases before it have no row, and {@link #getPhaseCount()} when none
     * is left. It may return with saved state after registering a task wait, and the next call goes on. {@code host}: the
     * execution the drivers belong to.
     */
    public int prepare(int phase, SegmentPreparation.Host host) {
        if (phase == 0) {
            final SegmentScheduler scheduler = spec.getScheduler();
            if (handedInput != null) {
                if (!takeHandedRows()) {
                    scheduler.endRows(-1);
                }
                // the late rows of the stages are left
                firstPhase = inputPhaseCount;
            } else if (scheduler.isEmpty()) {
                if (!applyRuntimeFilters()) {
                    return Math.min(inputPhaseCount, getPhaseCount());
                }
                return phase;
            } else if (input.reportedSize() == 0) {
                scheduler.endRows(-1);
            }
            noteProbeSizes();
            final int outer = scheduler.run(host);
            if (outer < 0 && firstPhase == 0 && handedInput == null) {
                if (!applyRuntimeFilters()) {
                    scheduler.endRows(-1);
                    final int nextOuter = scheduler.getFirstOuter();
                    return nextOuter < 0 ? getPhaseCount() : Math.min(inputPhaseCount + nextOuter, getPhaseCount());
                }
            }
            return outer < 0 ? firstPhase : Math.min(inputPhaseCount + outer, getPhaseCount());
        }
        return phase < inputPhaseCount ? prepareInput(phase, host) : phase;
    }

    /**
     * Completes what the stages wait for before the drivers of another segment run them, see {@link HandedOutInput}, and
     * returns whether a row can pass them. It may return with saved state after registering a task wait, and the next call
     * goes on.
     */
    boolean prepareStages(SegmentPreparation.Host host) {
        noteProbeSizes();
        return spec.getScheduler().run(host) < 0;
    }

    private void noteProbeSizes() {
        long probeSize = input.reportedSize();
        long probeBound = input.rowBound();
        for (int i = 0, n = firstStages.size(); i < n && (probeSize >= 0 || probeBound >= 0); i++) {
            final BatchOperator stage = firstStages.getQuick(i);
            if (probeSize >= 0) {
                stage.noteBuildProbeSize(probeSize);
                probeSize = stage.reportedSize(probeSize);
            }
            if (probeBound >= 0) {
                stage.noteBuildProbeBound(probeBound);
                probeBound = stage.rowBound(probeBound);
            }
        }
    }

    /**
     * Ends the execution's read of the input and of the late rows, once the pipelines over them released theirs.
     */
    public @Nullable Throwable release(@Nullable Throwable failure) {
        final ObjList<LateRows> lateRows = spec.getLateRows();
        for (int i = 0, n = lateRows.size(); i < n; i++) {
            failure = lateRows.getQuick(i).release(failure);
        }
        return input.release(failure);
    }

    /**
     * Lets go of what the preparations hold, including nested preparations inside the input, before pipelines release.
     */
    public @Nullable Throwable releasePreparations(@Nullable Throwable failure) {
        failure = spec.getScheduler().release(failure);
        return input.releasePreparations(failure);
    }

    /**
     * The phase that follows {@code phase} once it has no more morsels, see {@link SegmentInput#nextPhase}.
     */
    public int nextPhase(int phase) {
        return phase < inputPhaseCount ? input.nextPhase(phase) : phase + 1;
    }

    /**
     * Estimates post-filter rows for a statically filtered scan using a cheap read-only sample, or -1 if unavailable.
     */
    public long estimateFilteredRows(SqlExecutionContext context) {
        if (isRowPreserving || isClosed() || spec.hasWaitingGate() || spec.getLateRows().size() > 0) {
            return -1;
        }
        final MorselScan scan = input.getScan();
        if (scan == null) {
            return -1;
        }
        final long baseBound = scan.preDynamicFilterReportedSize() >= 0
                ? scan.preDynamicFilterReportedSize()
                : scan.rowBound();
        if (baseBound <= 0) {
            return baseBound;
        }
        long estimated = scan.isIndexed() ? scan.estimateRows() : baseBound;
        boolean hasEstimate = scan.isIndexed() && estimated >= 0;
        if (estimated < 0) {
            estimated = baseBound;
        }
        for (int i = 0, n = firstStages.size(); i < n; i++) {
            final BatchOperator stage = firstStages.getQuick(i);
            if (stage.isDynamicFilter()) {
                continue;
            }
            if (stage.traits().rows() == BatchTraits.Rows.SAME) {
                // Projections after filters do not alter row count; stop sampling further filters on remapped columns.
                return hasEstimate ? estimated : -1;
            }
            final long stageEst = stage.estimateFilteredRows(scan, baseBound, context);
            if (stageEst < 0) {
                return -1;
            }
            if (!hasEstimate) {
                estimated = stageEst;
                hasEstimate = true;
            } else {
                estimated = stageEst == 0 ? 0 : Math.max(1L, Math.round((double) estimated * stageEst / baseBound));
            }
        }
        return hasEstimate ? estimated : -1;
    }

    /**
     * The number of rows before any dynamic runtime filter reduces them, or -1. Used by {@code JoinSides#choose}.
     */
    public long preDynamicFilterReportedSize() {
        if (isRowPreserving) {
            return isClosed() ? 0 : input.preDynamicFilterReportedSize();
        }
        final MorselScan scan = input.getScan();
        if ((scan != null && scan.isIndexed()) || spec.hasWaitingGate() || spec.getLateRows().size() > 0) {
            return -1;
        }
        for (int i = 0, n = firstStages.size(); i < n; i++) {
            final BatchOperator stage = firstStages.getQuick(i);
            if (stage.isDynamicFilter()) {
                continue;
            }
            if (stage.traits().rows() != BatchTraits.Rows.SAME) {
                return -1;
            }
        }
        return isClosed() ? 0 : input.preDynamicFilterReportedSize();
    }

    /**
     * The number of rows when it is known without reading any, see {@link BatchSource#reportedSize()}, or -1.
     */
    public long reportedSize() {
        return !isRowPreserving ? -1 : isClosed() ? 0 : input.reportedSize();
    }

    boolean retainsNativePages() {
        return spec.getLateRows().size() == 0 && input.retainsNativePages() && traits.isStream();
    }

    /**
     * The number of rows at most when the open input tells it, see {@link BatchSource#rowBound()}, or -1.
     */
    public long rowBound() {
        return hasExternalLateRows() ? -1 : isClosed() ? 0 : StageChain.rowBound(firstStages, input.rowBound());
    }

    /**
     * Seeds eligible {@link FirstObservation} coordinators from the open scan on the owner thread before drivers start.
     */
    public void seedFirstObservations() {
        final MorselScan scan = input.getScan();
        if (scan != null) {
            final ObjList<LateRows> lateRows = spec.getLateRows();
            for (int i = 0, n = lateRows.size(); i < n; i++) {
                lateRows.getQuick(i).seedFirstObservation(scan);
            }
        }
        input.seedFirstObservations();
    }

    /**
     * Tells how many drivers may read the rows of the open execution, before the first of them opens.
     */
    public void setDriverCount(int driverCount) {
        input.setDriverCount(driverCount);
        final ObjList<LateRows> lateRows = spec.getLateRows();
        for (int i = 0, n = lateRows.size(); i < n; i++) {
            lateRows.getQuick(i).setDriverCount(driverCount);
        }
        final ObjList<SegmentSpec.DriverCountListener> windows = spec.getWindows();
        for (int i = 0, n = windows.size(); i < n; i++) {
            windows.getQuick(i).setDriverCount(driverCount);
        }
    }

    /**
     * Tells that the first driver reads the rows alone until the others join it, see {@link LateRows#setLeading}.
     */
    void setLeading(boolean isLeading) {
        final ObjList<LateRows> lateRows = spec.getLateRows();
        for (int i = 0, n = lateRows.size(); i < n; i++) {
            lateRows.getQuick(i).setLeading(isLeading);
        }
    }

    public void stop() {
        Throwable failure = null;
        try {
            spec.getScheduler().stop();
        } catch (Throwable th) {
            failure = th;
        }
        try {
            input.stop();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Whether the open of a stage can wait, see {@link BatchOperator#waitsAtOpen()}.
     */
    boolean waitsAtOpen() {
        for (int i = 0, n = firstStages.size(); i < n; i++) {
            if (firstStages.getQuick(i).waitsAtOpen()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether {@code phase} waits until every morsel of the phases before it completed, as the rows nothing matched of a
     * step wait for every probe.
     */
    public boolean waitsForEarlierPhases(int phase) {
        return phase >= inputPhaseCount || input.waitsForEarlierPhases(phase);
    }

    /**
     * Sizes the morsels of the open rows for {@code driverCount} drivers, before a driver claims one, and returns the most
     * rows of one, see {@link SegmentInput#sizeMorsels}.
     */
    public int sizeMorsels(int morselRows, int driverCount) {
        return sizeMorsels(morselRows, driverCount, 1);
    }

    public int sizeMorsels(int morselRows, int driverCount, int externalWorkFactor) {
        final int ownFactor = morselWorkFactor();
        final int factor = externalWorkFactor > 1
                ? (int) Math.min((long) ownFactor * externalWorkFactor, SegmentInput.MIN_MORSEL_ROWS)
                : ownFactor;
        return morselRowLimit = input.sizeMorsels(morselRows, driverCount, factor);
    }

    /**
     * The rows the drivers share at most, see {@link SegmentInput#workBound()}, or -1 when those of the input do not tell:
     * a RIGHT or FULL step puts out rows of its other input as well.
     */
    public long workBound() {
        return hasExternalLateRows() && !hasSmallSecondInputs() ? -1 : isClosed() ? 0 : input.workBound();
    }

    private boolean hasExternalLateRows() {
        final ObjList<LateRows> lateRows = spec.getLateRows();
        for (int i = 0, n = lateRows.size(); i < n; i++) {
            if (lateRows.getQuick(i).hasExternalRows()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether a gate of the open rows told that no row of the input passes it.
     */
    private boolean isClosed() {
        final ObjList<Gate> gates = spec.getGates();
        for (int i = 0, n = gates.size(); i < n; i++) {
            if (gates.getQuick(i).isClosed()) {
                return true;
            }
        }
        return false;
    }

    private void openPreparations(BatchOpen open) throws SqlException {
        spec.getScheduler().open(open);
        final ObjList<LateRows> lateRows = spec.getLateRows();
        for (int i = 0, n = lateRows.size(); i < n; i++) {
            lateRows.getQuick(i).open(open.getExecutionContext());
        }
    }

    private int prepareInput(int phase, SegmentPreparation.Host host) {
        if (analysis == null) {
            return input.prepare(phase, host);
        }
        final int caller = analysis.enter(input);
        try {
            return input.prepare(phase, host);
        } finally {
            analysis.leave(caller);
        }
    }

    /**
     * Has the drivers of the other segment run the stages over all rows, see {@link HandedOutInput#takeRows()}.
     */
    private boolean takeHandedRows() {
        if (analysis == null) {
            return handedInput.takeRows();
        }
        final int caller = analysis.enter(input);
        try {
            return handedInput.takeRows();
        } finally {
            analysis.leave(caller);
        }
    }

    /**
     * What an input that other drivers produce completes before the drivers read its first phase.
     */
    private final class InputPreparation implements SegmentPreparation {
        @Override
        public boolean canOverlap() {
            return input.canOverlap();
        }

        @Override
        public long estimateBytes(long limit) {
            return input.estimateBytes(limit);
        }

        @Override
        public int getBusyDriverCount() {
            return input.getBusyDriverCount();
        }

        @Override
        public void collectUnbuiltProducedFilters(ObjList<RuntimeFilter> out) {
            input.collectUnbuiltProducedFilters(out);
        }

        @Override
        public boolean hasUnreadyRuntimeFilter(ObjList<RuntimeFilter> candidates) {
            return input.hasUnreadyRuntimeFilter(candidates);
        }

        @Override
        public boolean isNeeded() {
            return input.needsPreparation(0);
        }

        @Override
        public boolean isSelfContained() {
            return input.isSelfContained();
        }

        @Override
        public boolean prepare(Host host) {
            firstPhase = prepareInput(0, host);
            return firstPhase < inputPhaseCount;
        }

        @Override
        public @Nullable DriverSegment getHandoffSegment() {
            return input instanceof ResultInput resultInput && resultInput.supportsDirectHandoff()
                    ? resultInput.segment
                    : null;
        }

        @Override
        public boolean finishForDirectHandoff() {
            return input instanceof ResultInput resultInput && resultInput.finishForDirectHandoff();
        }

        @Override
        public void stop() {
            input.stop();
        }
    }
}
