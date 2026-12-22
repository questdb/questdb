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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The description of a {@link BatchBlockJoin} of a block join step: the copy of the input it does not drive by, which
 * the drivers of the step share by handle, and its ON residual. Each execution builds the residual's kernel of each
 * driver's join. The segment of the step builds the copy before its stages, from its description, and owns it, see
 * {@link Copy} and {@link JoinSegmentDescriptor}.
 */
final class BlockJoinDescriptor extends OperatorDescriptor<BatchBlockJoin> {
    private final Handle<BatchBlockJoin.Table> copy;
    private final int drivingColumns;
    private final boolean isMirrored;
    private final boolean isPreserved;
    private final RecordMetadata metadata;
    private final @Nullable BoundExpression residual;
    private final @Nullable OutputSchema residualInput;
    // the copy that EXPLAIN shows under the join, which the segment of the join owns, or null
    private @Nullable Copy shownCopy;

    /**
     * A join of rows of {@code drivingColumns} columns to the copy under {@code copy}, as rows of {@code metadata},
     * filtered by {@code residual} over rows of {@code residualInput}, or every pair when null. {@code isPreserved}:
     * the join keeps a driving row nothing matched; {@code isMirrored}: the driving rows are the right input's, which
     * the output places after the copy's columns.
     */
    BlockJoinDescriptor(Handle<BatchBlockJoin.Table> copy, int drivingColumns, RecordMetadata metadata, @Nullable BoundExpression residual,
                        @Nullable OutputSchema residualInput, boolean isPreserved, boolean isMirrored) {
        // the join evaluates the residual over blocks of pairs, which no wait for WAL progress interrupts: a step whose
        // residual waits runs on one driver, as a hash join that evaluates it one pair at a time, see
        // JoinStepRules#blockReason
        super(BatchTraits.BLOCKING);
        assert residual == null || !SqlExecutionRequirements.requiresLiveWalProgress(residual);
        this.copy = copy;
        this.drivingColumns = drivingColumns;
        this.metadata = metadata;
        this.residual = residual;
        this.residualInput = residualInput;
        this.isPreserved = isPreserved;
        this.isMirrored = isMirrored;
    }

    /**
     * What EXPLAIN shows of the join: its labels over {@code input}, the driving rows, and the copy, in the order of the
     * join's inputs, see {@link #showCopy}.
     */
    @Override
    ExplainNode explain(ExplainNode input, int workers) {
        if (shownCopy == null) {
            return explainOver(input, null, workers);
        }
        final ExplainNode copied = shownCopy.explain();
        return isMirrored ? explainOver(copied, input, workers) : explainOver(input, copied, workers);
    }

    /**
     * Shows {@code copy}, the copy the join reads, under the join's labels in EXPLAIN, which the join's segment owns.
     */
    void showCopy(Copy copy) {
        checkDescribing();
        shownCopy = copy;
    }

    @Override
    BatchBlockJoin build(ExecutionScope scope, int driver) throws SqlException {
        final BatchBlockJoin.Table table = scope.get(copy);
        BatchExpression kernel = null;
        try {
            if (residual != null) {
                kernel = BatchExpression.compilePredicate(residual, residualInput, metadata, scope.getFunctionInstantiator(), scope.getExecutionContext());
            }
            return new BatchBlockJoin(drivingColumns, table, kernel, isPreserved, isMirrored);
        } catch (Throwable th) {
            Misc.free(kernel, th);
            throw th;
        }
    }

    /**
     * The copy a block join step shares among its drivers, see {@link BatchBlockJoin.Table}: the rows of a pipeline,
     * see {@link CopiedRows}, or the frames of a table scan, whose rows the filter of the scan selects, see
     * {@link ScanFrameRows}. Each execution builds the copy and its input and puts the copy in its scope under the
     * copy's handle, where the joins of the step's drivers find it. The tables a replayable pipeline reads keep one
     * snapshot for the execution, so the copy reads the same rows again by block, see {@link ReplayedRows}.
     */
    static final class Copy extends Described<BatchBlockJoin.Table> {
        private final CairoConfiguration configuration;
        private final @Nullable BoundExpression filter;
        private final @Nullable OutputSchema filterInput;
        private final Handle<BatchBlockJoin.Table> handle = new Handle<>("copy of a block join input");
        private final boolean isFull;
        private final boolean isReplayable;
        private final @Nullable PipelineDescriptor rows;
        private final @Nullable RecordMetadata rowsMetadata;
        private final @Nullable JoinScan scan;

        /**
         * The copy of the rows of {@code rows}, which the copy reads again by block where its share of the query
         * memory limit cannot hold them when {@code isReplayable}. {@code isFull}: the copy keeps the rows nothing
         * matched for a FULL step. Takes {@code rows}.
         */
        Copy(CairoConfiguration configuration, PipelineDescriptor rows, RecordMetadata rowsMetadata, boolean isFull, boolean isReplayable) {
            this.configuration = configuration;
            this.rows = rows;
            this.rowsMetadata = rowsMetadata;
            this.isFull = isFull;
            this.isReplayable = isReplayable;
            this.scan = null;
            this.filter = null;
            this.filterInput = null;
        }

        /**
         * The copy of the frames of {@code scan}, of the rows {@code filter} selects over rows of {@code filterInput},
         * or every row when null. Takes {@code scan}.
         */
        Copy(CairoConfiguration configuration, JoinScan scan, boolean isFull, @Nullable BoundExpression filter, @Nullable OutputSchema filterInput) {
            // a step whose copied input waits for WAL progress runs on one driver, see JoinStepRules#blockReason
            assert filter == null || !SqlExecutionRequirements.requiresLiveWalProgress(filter);
            this.configuration = configuration;
            this.scan = scan;
            this.isFull = isFull;
            this.filter = filter;
            this.filterInput = filterInput;
            this.rows = null;
            this.rowsMetadata = null;
            this.isReplayable = false;
        }

        /**
         * What EXPLAIN shows of the copied input: the scan, or the pipeline of the rows.
         */
        ExplainNode explain() {
            return scan != null ? scan.explain() : rows.explain();
        }

        @Override
        public void close() {
            final Throwable failure = Misc.freeBestEffort(null, rows);
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, scan));
        }

        /**
         * The handle under which the execution finds the copy.
         */
        Handle<BatchBlockJoin.Table> getHandle() {
            return handle;
        }

        RecordMetadata getMetadata() {
            return scan != null ? scan.getMetadata() : rowsMetadata;
        }

        /**
         * Builds the copy of the execution of {@code scope} and puts it in the scope under the copy's handle.
         */
        @Override
        BatchBlockJoin.Table build(ExecutionScope scope, int driver) throws SqlException {
            final BatchBlockJoin.Table table = scan != null ? scanCopy(scope) : rowsCopy(scope);
            try {
                scope.put(handle, table);
            } catch (Throwable th) {
                Misc.free(table, th);
                throw th;
            }
            return table;
        }

        private BatchBlockJoin.Table rowsCopy(ExecutionScope scope) throws SqlException {
            assert rows != null;
            final int scanLo = scope.getTableScanCount();
            final BatchPipeline pipeline = rows.instantiate(scope);
            final CopiedRows copied;
            try {
                if (isReplayable) {
                    for (int i = scanLo, n = scope.getTableScanCount(); i < n; i++) {
                        scope.getTableScan(i).requireSnapshot();
                    }
                }
                copied = isReplayable ? new ReplayedRows(pipeline, rowsMetadata) : new CopiedRows(pipeline, rowsMetadata);
            } catch (Throwable th) {
                Misc.free(pipeline, th);
                throw th;
            }
            return new BatchBlockJoin.Table(copied, rowsMetadata, isFull);
        }

        private BatchBlockJoin.Table scanCopy(ExecutionScope scope) throws SqlException {
            assert scan != null;
            final TableScan tableScan = scan.instantiate(scope);
            BatchExpression predicate = null;
            final ScanFrameRows frames;
            try {
                if (filter != null) {
                    predicate = BatchExpression.compilePredicate(filter, filterInput, tableScan.getMetadata(), scope.getFunctionInstantiator(),
                            scope.getExecutionContext());
                }
                frames = new ScanFrameRows(configuration, tableScan, predicate);
            } catch (Throwable th) {
                Misc.free(predicate, th);
                Misc.free(tableScan, th);
                throw th;
            }
            return new BatchBlockJoin.Table(frames, tableScan.getMetadata(), isFull);
        }
    }
}
