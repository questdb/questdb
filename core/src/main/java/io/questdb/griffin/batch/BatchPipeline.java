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
import io.questdb.griffin.batch.join.RuntimeFilter;
import io.questdb.griffin.batch.scan.ParquetStatsRequest;
import io.questdb.griffin.batch.scan.ScanAccess;
import io.questdb.griffin.batch.scan.MorselScan;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.MemoryTracker;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import java.util.function.Consumer;

/**
 * A source and its stages that a consumer pulls batches from, to the end of the input: once the input ends, or a stage
 * ends its output early, the stages after it finish in order. A stage reads the scan of its input in order through the
 * stages before it, see {@link #scanAccess(int)}.
 */
public final class BatchPipeline extends StageChain implements BatchSource {
    // Maximum bounded row count drained inline on a caller/network thread before offloading to the query host.
    public static final int INLINE_MAX_ROWS = 256;
    // Maximum scan input bound allowed for an inline filtered query so selective LIMITs never scan large tables on network threads.
    public static final int INLINE_FILTER_MAX_INPUT_ROWS = 8_192;
    private final Consumer<BatchView> batchReceiver = batch -> received = batch;
    // the access of each stage after the first to the scan of its input, made as the stage first asks for it
    private final ObjList<StageAccess> stageAccesses = new ObjList<>(0);
    // what the stages declare together
    private final ChainTraits traits;
    // the access of the consumer of the pipeline as a source to the scan of its rows, which counts nothing
    private @Nullable StageAccess outputAccess;
    // the budget of the memory limit of the execution, or null without one
    private @Nullable QueryBudget budget;
    private SqlExecutionCircuitBreaker circuitBreaker;
    // explicit per-batch byte cap imposed by an outer composite operator (0 = none)
    private long explicitBatchByteLimit;
    private BatchView received;
    // the rows the consumer of the pipeline as a source still reads, see BatchSource#demand
    private long sourceDemand = Long.MAX_VALUE;

    public BatchPipeline(BatchSource source, ObjList<BatchOperator> operators) {
        this(source, operators, operators.size());
    }

    /**
     * The pipeline of {@code operators} over {@code source}, of which it owns the first {@code ownedCount}: a live view
     * owns the others, see {@link SegmentSpec#borrowFrom}.
     */
    public BatchPipeline(BatchSource source, ObjList<BatchOperator> operators, int ownedCount) {
        this(source, operators, ownedCount, null);
    }

    /**
     * {@code memory}: see {@link StageChain}.
     */
    public BatchPipeline(BatchSource source, ObjList<BatchOperator> operators, int ownedCount, @Nullable ExecutionMemory memory) {
        super(source, operators, ownedCount, true, memory);
        this.traits = ChainTraits.ofOperators(operators, operators.size());
    }

    /**
     * A pipeline of {@code stages} over {@code source}, which owns both: over a pipeline, a new pipeline of its source
     * and of its stages, then {@code stages}, which the pipeline it replaces no longer owns. {@code memory}: see
     * {@link StageChain}.
     */
    public static BatchPipeline of(BatchSource source, ObjList<BatchOperator> stages, @Nullable ExecutionMemory memory) {
        if (source instanceof BatchPipeline pipeline) {
            final ObjList<BatchOperator> operators = new ObjList<>(pipeline.operators.size() + stages.size());
            operators.addAll(pipeline.operators);
            operators.addAll(stages);
            final BatchPipeline joined = new BatchPipeline(pipeline.source, operators, operators.size(), memory);
            pipeline.disown();
            return joined;
        }
        return new BatchPipeline(source, stages, stages.size(), memory);
    }

    public boolean advance(Consumer<BatchView> sink) {
        return advance(sink, Long.MAX_VALUE);
    }

    /**
     * Delivers the next output batch to {@code sink}, whose consumer still reads {@code rows} rows of the output; an
     * operator whose evaluation the consumer could observe evaluates no row beyond them.
     */
    public boolean advance(Consumer<BatchView> sink, long rows) {
        return drive(sink, true, rows);
    }

    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        circuitBreaker = open.getExecutionContext().getCircuitBreaker();
        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        final MemoryTracker tracker = open.getExecutionContext().getMemoryTracker();
        budget = tracker != null && tracker.hasLimit() ? tracker.getBudget() : null;
        beginChain(open);
    }

    @Override
    public long calculateSize() {
        return reportedSize >= 0 ? reportedSize : calculatedSize(operators.size(), false);
    }

    @Override
    public void demand(long rows, long enoughRows) {
        sourceDemand = rows;
        this.enoughRows = enoughRows;
    }

    @Override
    public int deliveredOrdinal() {
        return source.deliveredOrdinal();
    }

    @Override
    public void drain(Consumer<BatchView> sink) {
        drive(sink, false, Long.MAX_VALUE);
    }

    @Override
    public void finishRead() {
        source.finishRead();
    }

    /**
     * The scan of the driver segment the pipeline only reads, when every row of the scan reaches the pipeline's output,
     * or null.
     */
    @Override
    public @Nullable TableScan getFrameScan() {
        return operators.size() == 0 ? source.getFrameScan() : null;
    }

    @Override
    public int getScanDirection() {
        return operators.size() == 0 ? source.getScanDirection() : RecordCursorFactory.SCAN_DIRECTION_OTHER;
    }

    @Override
    public boolean hasDeferredProjection() {
        boolean isDeferred = source.hasDeferredProjection();
        for (int i = 0, n = operators.size(); i < n; i++) {
            isDeferred = operators.getQuick(i).hasDeferredProjection(isDeferred);
        }
        return isDeferred;
    }

    @Override
    public @Nullable BatchView next() {
        return advance(batchReceiver, sourceDemand) ? received : null;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        return release(failure, false);
    }

    /**
     * The rows of the pipeline when its source and its operators tell them without producing a row, or -1. Call it
     * after {@link #beginOpen} and before the first {@link #next()}.
     */
    @Override
    public void collectUnbuiltProducedFilters(ObjList<RuntimeFilter> out) {
        source.collectUnbuiltProducedFilters(out);
        for (int i = 0, n = operators.size(); i < n; i++) {
            operators.getQuick(i).collectUnbuiltProducedFilters(out);
        }
    }

    @Override
    public boolean hasUnreadyRuntimeFilter(ObjList<RuntimeFilter> candidates) {
        if (source.hasUnreadyRuntimeFilter(candidates)) {
            return true;
        }
        for (int i = 0, n = operators.size(); i < n; i++) {
            if (operators.getQuick(i).hasUnreadyRuntimeFilter(candidates)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Estimates post-filter rows for a statically filtered pipeline using a cheap read-only sample, or -1 if unavailable.
     */
    public long estimateFilteredRows(SqlExecutionContext context) {
        if (reportedSize >= 0) {
            return reportedSize;
        }
        final MorselScan scan = source.getMorselScan();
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
        for (int i = 0, n = operators.size(); i < n; i++) {
            final BatchOperator stage = operators.getQuick(i);
            if (stage.isDynamicFilter()) {
                continue;
            }
            if (stage.traits().rows() == BatchTraits.Rows.SAME) {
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

    @Override
    public long preDynamicFilterReportedSize() {
        if (reportedSize >= 0) {
            return reportedSize;
        }
        long size = source.preDynamicFilterReportedSize();
        for (int i = 0, n = operators.size(); i < n && size >= 0; i++) {
            final BatchOperator op = operators.getQuick(i);
            if (op.isDynamicFilter()) {
                continue;
            }
            size = op.reportedSize(size);
        }
        return size;
    }

    @Override
    public long reportedSize() {
        return reportedSize;
    }

    /**
     * Whether each output column that is a native page of a table belongs to the scan of the driver segment the
     * pipeline reads, which keeps those pages mapped: the segment retains its pages and every operator passes input
     * rows on in order.
     */
    @Override
    public boolean retainsNativePages() {
        return traits.isStream() && source.retainsNativePages();
    }

    /**
     * Whether this pipeline is structurally eligible to execute inline on a network thread for tiny bounded queries.
     */
    boolean isInlineEligible() {
        if (hasWaitingOperator() || hasDeferredProjection()) {
            return false;
        }
        boolean hasInlineLimit = false;
        for (int i = 0, n = operators.size(); i < n; i++) {
            final BatchOperator op = operators.getQuick(i);
            if (!op.isInlineSafe()) {
                return false;
            }
            if (op.isLimit()) {
                hasInlineLimit = true;
            }
        }
        if (source instanceof DriverSegment segment) {
            return segment.isInlineEligible(hasInlineLimit);
        }
        return source.isInlineSource();
    }

    /**
     * Whether the open pipeline is proven tiny ({@code <= INLINE_MAX_ROWS} rows, single direct driver, non-Parquet)
     * and safe to drain directly on the caller's network thread.
     */
    boolean isInlineReady() {
        if (!isInlineEligible()) {
            return false;
        }
        if (source instanceof DriverSegment segment) {
            if (!segment.isInlineReady()) {
                return false;
            }
        } else if (!source.isInlineSource()) {
            return false;
        }
        final long bound = rowBound();
        if (bound < 0 || bound > INLINE_MAX_ROWS) {
            return false;
        }
        for (int i = 0, n = operators.size(); i < n; i++) {
            final BatchOperator op = operators.getQuick(i);
            if (!op.isInlineReady(INLINE_MAX_ROWS)) {
                return false;
            }
            if (op.isInlineFilter()) {
                final long inputRows = source.rowBound();
                if (inputRows < 0 || inputRows > INLINE_FILTER_MAX_INPUT_ROWS) {
                    return false;
                }
            }
        }
        return true;
    }

    @Override
    public long rowBound() {
        // the exact size is the least bound: that of a LIMIT from the end follows from the size of its input
        return reportedSize >= 0 ? reportedSize : rowBound(operators, source.rowBound());
    }

    @Override
    public void resumeAfterErrors() {
        if (traits.canReadTail()) {
            resumeAfterErrors(operators.size());
        }
    }

    /**
     * The access of the pipeline's consumer to the scan whose rows the pipeline delivers in order, through every stage,
     * see {@link #scanAccess(int)}: it reads the tail, or serves a range of rows, and counts nothing, as only the
     * stages of a pipeline count the rows of its own source.
     */
    @Override
    public @Nullable ScanAccess scanAccess() {
        if (source.scanAccess() == null) {
            return null;
        }
        if (outputAccess == null) {
            outputAccess = new StageAccess(operators.size(), false);
        }
        return outputAccess;
    }

    @Override
    public void setBatchByteLimit(long bytes) {
        explicitBatchByteLimit = bytes;
        batchByteLimit = bytes;
        source.setBatchByteLimit(bytes);
    }

    @Override
    public void setOutputRetained(boolean retained) {
        if (retained) {
            retainOutput();
        }
    }

    /**
     * Starts the scan of the driver segment the pipeline reads before the first batch is asked for, when the operators
     * read every row of it.
     */
    @Override
    public void startScanAhead() {
        if (traits.isProjection()) {
            source.startScanAhead();
        }
    }

    @Override
    public void stop() {
        source.stop();
    }

    @Nullable Throwable release(@Nullable Throwable failure, boolean retainFixedColumns) {
        failure = releaseChain(failure, retainFixedColumns);
        received = null;
        explicitBatchByteLimit = 0;
        sourceDemand = enoughRows = Long.MAX_VALUE;
        return failure;
    }

    /**
     * The access of stage {@code stage} to the scan its input reads in order: the access of the pipeline's source for
     * the first stage, and for a later one the source's through the stages before it, see {@link StageAccess}.
     */
    @Override
    @Nullable ScanAccess scanAccess(int stage) {
        final ScanAccess scan = source.scanAccess();
        if (scan == null || stage == 0) {
            return scan;
        }
        StageAccess access = stageAccesses.getQuiet(stage);
        if (access == null) {
            access = new StageAccess(stage, true);
            stageAccesses.extendAndSet(stage, access);
        }
        return access;
    }

    private boolean hasAlwaysEmptyInputStage() {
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

    private boolean drive(Consumer<BatchView> sink, boolean stopAfterBatch, long rows) {
        prepareChain(false);
        if (finishStage < 0 && hasAlwaysEmptyInputStage()) {
            final ScanAccess access = source.scanAccess();
            if (access != null && access.frameScan() != null) {
                finishStage = 0;
            }
        }
        demand = rows;
        final long budgetLimit = budget != null ? budget.getBatchShare() : 0;
        batchByteLimit = explicitBatchByteLimit > 0
                ? (budgetLimit > 0 ? Math.min(explicitBatchByteLimit, budgetLimit) : explicitBatchByteLimit)
                : budgetLimit;
        return driveStages(sink, stopAfterBatch, operators.size());
    }

    private boolean driveStages(Consumer<BatchView> sink, boolean stopAfterBatch, int stageCount) {
        while (true) {
            final int stage;
            BatchView input;
            boolean isResumed = false;
            NativeRun resumedRun = null;
            SlicedInput resumedSlice = null;
            if (resumableStages.notEmpty()) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                stage = resumableStages.pop();
                input = pendingInputs.popLast();
                resumedRun = pendingRuns.popLast();
                resumedSlice = pendingSlices.popLast();
                isResumed = true;
            } else if (finishStage >= 0) {
                clearDrain();
                if (finishStage == stageCount) {
                    source.finishRead();
                    return false;
                }
                if (finishStage == 0 || lastFinishStage < 0 || finishStage == lastFinishStage) {
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                }
                lastFinishStage = finishStage;
                stage = finishStage;
                input = null;
            } else if (drainingStage >= 0) {
                if (drainingStage == stageCount) {
                    rethrowDeferredError();
                }
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                input = advanceTailOrDrain(outputs, stageCount, true);
                if (input == null || input == NO_ROWS || input == DRAIN_STARTED) {
                    continue;
                }
                stage = tailNextStage;
            } else {
                stage = 0;
                input = pullOrDrain(stageCount);
                if (input == DRAIN_STARTED) {
                    continue;
                }
                if (input == null) {
                    finishStage = 0;
                    continue;
                }
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            input = runOrDrain(stage, input, outputs, stageCount, isResumed, resumedRun, resumedSlice);
            if (input != DRAIN_STARTED && deliverOutput(sink, input, stageCount) && stopAfterBatch) {
                return true;
            }
        }
    }

    /**
     * The access of a stage, or of the pipeline's consumer, to the scan of the pipeline's source through the stages
     * before it: the tail reads ahead through stages that can evaluate rows before they are asked for, and a count reads
     * the source's rows through stages that run to the same output a second time, which it reads to their end, then
     * starts over. Only a stage of the pipeline counts, see {@link BatchPipeline#scanAccess()}. The other members pass
     * the source's access on: the plan reads the range of the scan and its size through stages that keep every row.
     */
    private final class StageAccess implements ScanAccess {
        private final Consumer<BatchView> counter = this::count;
        private final boolean isCounting;
        private final int stageCount;
        // what the stages before the access declare together
        private final ChainTraits traits;
        private long countedRows;

        private StageAccess(int stageCount, boolean isCounting) {
            this.stageCount = stageCount;
            this.isCounting = isCounting;
            this.traits = ChainTraits.ofOperators(operators, stageCount);
        }

        @Override
        public long calculateSize() {
            return scan().calculateSize();
        }

        @Override
        public boolean canCount() {
            return isCounting && traits.canReplay() && scan().canCount();
        }

        @Override
        public long countRows() {
            assert canCount();
            driveStages(counter, false, stageCount);
            final long rows = countedRows;
            countedRows = 0;
            rewind();
            return rows;
        }

        @Override
        public int deliveredOrdinal() {
            return scan().deliveredOrdinal();
        }

        @Override
        public boolean canLimitRows() {
            return scan().canLimitRows();
        }

        @Override
        public boolean isExactRowLimit() {
            return scan().isExactRowLimit();
        }

        @Override
        public @Nullable TableScan frameScan() {
            return traits.isColumnSelection() ? scan().frameScan() : null;
        }

        @Override
        public boolean tryReadParquetColumnStats(
                ParquetStatsRequest request,
                SqlExecutionCircuitBreaker circuitBreaker,
                @Nullable MemoryTracker tracker
        ) {
            if (!traits.isProjection() || !traits.canReadAhead()) {
                return false;
            }
            for (int s = stageCount - 1; s >= 0; s--) {
                final BatchTraits stageTraits = operators.getQuick(s).traits();
                for (int i = 0, n = request.getColumnCount(); i < n; i++) {
                    final int mapped = stageTraits.inputColumn(request.getMappedColumn(i));
                    if (mapped < 0) {
                        return false;
                    }
                    request.setMappedColumn(i, mapped);
                }
            }
            return scan().tryReadParquetColumnStats(request, circuitBreaker, tracker);
        }

        @Override
        public boolean tryReadTimestampEndpoints(
                long[] out,
                TableScan.ParquetSliceScratch sliceScratch,
                SqlExecutionCircuitBreaker circuitBreaker,
                @Nullable MemoryTracker tracker
        ) {
            return traits.isColumnSelection() && scan().tryReadTimestampEndpoints(out, sliceScratch, circuitBreaker, tracker);
        }

        @Override
        public void limitRows(long lo, long hi) {
            scan().limitRows(lo, hi);
        }

        @Override
        public boolean openTail(SqlExecutionContext context) throws SqlException {
            return traits.canReadTail() && scan().openTail(context);
        }

        @Override
        public void rewind() {
            assert isCounting;
            scan().rewind();
            resetStages();
            rewindMeter();
        }

        @Override
        public void stopAfter(int ordinal) {
            scan().stopAfter(ordinal);
        }

        private void count(BatchView batch) {
            countedRows += batch.getRowCount();
        }

        private ScanAccess scan() {
            final ScanAccess scan = source.scanAccess();
            assert scan != null;
            return scan;
        }
    }
}
