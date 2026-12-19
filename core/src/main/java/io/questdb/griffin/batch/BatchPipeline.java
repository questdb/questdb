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

import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import java.util.function.Consumer;

/**
 * A source and its stages that a consumer pulls batches from, to the end of the input: once the input ends, or a stage
 * ends its output early, the stages after it finish in order. A stage reads the scan of its input in order through the
 * stages before it, see {@link #scanAccess(int)}.
 */
public final class BatchPipeline extends StageChain implements BatchSource {
    private final Consumer<BatchView> batchReceiver = batch -> received = batch;
    // the access of each stage after the first to the scan of its input, made as the stage first asks for it
    private final ObjList<StageAccess> stageAccesses = new ObjList<>();
    // what the stages declare together
    private final ChainTraits traits;
    // the access of the consumer of the pipeline as a source to the scan of its rows, which counts nothing
    private @Nullable StageAccess outputAccess;
    private SqlExecutionCircuitBreaker circuitBreaker;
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
    BatchPipeline(BatchSource source, ObjList<BatchOperator> operators, int ownedCount) {
        super(source, operators, ownedCount, true);
        this.traits = ChainTraits.ofOperators(operators, operators.size());
    }

    /**
     * A pipeline of {@code stages} over {@code source}, which owns both: over a pipeline, a new pipeline of its source
     * and of its stages, then {@code stages}, which the pipeline it replaces no longer owns.
     */
    static BatchPipeline of(BatchSource source, ObjList<BatchOperator> stages) {
        if (source instanceof BatchPipeline pipeline) {
            final ObjList<BatchOperator> operators = new ObjList<>(pipeline.operators.size() + stages.size());
            operators.addAll(pipeline.operators);
            operators.addAll(stages);
            final BatchPipeline joined = new BatchPipeline(pipeline.source, operators);
            pipeline.disown();
            return joined;
        }
        return new BatchPipeline(source, stages);
    }

    void preferOwnerForSmallJoinScan() {
        if (source instanceof DriverSegment segment && traits.isRowSelection()) {
            segment.preferOwnerForSmallJoinScan();
        }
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
        beginChain(open);
    }

    @Override
    public long calculateSize() {
        return reportedSize >= 0 ? reportedSize : calculatedSize(operators.size(), false);
    }

    @Override
    public void demand(long rows) {
        sourceDemand = rows;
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
    public @Nullable BatchView nextBuffered() {
        // A pipeline with no stages passes the source's published view straight through.
        if (operators.size() == 0 && sourceDemand == Long.MAX_VALUE && pendingInjection == null) {
            return source.nextBuffered();
        }
        return null;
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
    public long reportedSize() {
        return reportedSize;
    }

    /**
     * Keeps the rows of the table scan whose rows the pipeline delivers, see {@link BatchSource#retainScanRows}: the
     * stages pass on the source's rows and its columns {@code columns} map to; null when an operator computes a column
     * or cannot tell what it reads.
     */
    @Override
    public @Nullable RetainedRows retainScanRows(@Nullable IntList columns) {
        final int n = operators.size();
        if (n == 0) {
            return source.retainScanRows(columns);
        }
        final IntList mapping;
        if (columns != null) {
            mapping = new IntList(columns);
        } else {
            final int columnCount = operators.getQuick(n - 1).getColumnCount();
            mapping = new IntList(columnCount);
            for (int i = 0; i < columnCount; i++) {
                mapping.add(i);
            }
        }
        return mapScanColumns(mapping, new IntHashSet()) ? source.retainScanRows(mapping) : null;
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
        sourceDemand = Long.MAX_VALUE;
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

    private boolean drive(Consumer<BatchView> sink, boolean stopAfterBatch, long rows) {
        if (needsInputCheck) {
            for (int i = prepareStage; i >= 0; i = --prepareStage) {
                if (!operators.getQuick(i).prepareInput()) {
                    finishStage = i;
                    break;
                }
            }
            needsInputCheck = false;
        }
        demand = rows;
        return driveStages(sink, stopAfterBatch, operators.size());
    }

    private boolean driveStages(Consumer<BatchView> sink, boolean stopAfterBatch, int stageCount) {
        final TaskWait.Sink waitSink = TaskWait.current();
        while (true) {
            final int stage;
            BatchView input;
            if (resumableStages.notEmpty()) {
                stage = resumableStages.pop();
                input = pendingInputs.popLast();
            } else if (finishStage >= 0) {
                if (finishStage == stageCount) {
                    source.finishRead();
                    return false;
                }
                stage = finishStage;
                input = null;
            } else {
                stage = 0;
                source.demand(tellDemand(0, stageCount));
                ProgressWait.injectPending(pendingInjection, this, waitSink, -1);
                input = source.next();
                if (input == null) {
                    finishStage = 0;
                    continue;
                }
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            input = runStages(stage, input, outputs, stageCount, waitSink);
            if (input != null) {
                try {
                    ProgressWait.injectPending(pendingInjection, this, waitSink, stageCount);
                    sink.accept(input);
                } catch (QueryPendingException pending) {
                    resumableStages.push(stageCount);
                    pendingInputs.add(input);
                    throw pending;
                }
                if (stopAfterBatch) {
                    return true;
                }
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
        public void limitRows(long lo, long hi) {
            scan().limitRows(lo, hi);
        }

        @Override
        public boolean openTail(SqlExecutionContext context) throws SqlException {
            return traits.canReadAhead() && scan().openTail(context);
        }

        @Override
        public void rewind() {
            assert isCounting;
            scan().rewind();
            resetStages();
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
