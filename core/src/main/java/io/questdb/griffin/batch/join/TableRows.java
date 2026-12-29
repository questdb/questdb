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

package io.questdb.griffin.batch.join;

import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchPipeline;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.griffin.batch.StageChain;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import io.questdb.griffin.batch.kernel.NativeSlices;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The rows of a table that one driver of a join by time reads in place, a slice of the table at a time, and the stages that
 * they go through. The kernel says which rows these are, see {@link NativeSlices}. The caller resets the stages before each
 * slice.
 */
public final class TableRows implements QuietCloseable {
    private final boolean isDrainedSynchronously;
    private final @Nullable ExecutionMemory memory;
    private final BatchPipeline pipeline;
    private final Rows rows;
    private final FrameReader table;
    // the slices of the driver, which the kernel owns
    private long slices;

    /**
     * Takes {@code table} and {@code stages}. {@code memory}: see {@link StageChain}.
     */
    TableRows(FrameReader table, ObjList<BatchOperator> stages, @Nullable ExecutionMemory memory) {
        this(table, stages, memory, false);
    }

    /**
     * Takes {@code table} and {@code stages}. When {@code isDrainedSynchronously} is true, the caller drains
     * {@link #getPipeline()} to completion inside a single {@link #enterStep}/{@link #exitStep} without pausing
     * between batches, so decoded Parquet columns do not need eager copying under a memory limit.
     */
    TableRows(
            FrameReader table,
            ObjList<BatchOperator> stages,
            @Nullable ExecutionMemory memory,
            boolean isDrainedSynchronously
    ) {
        this.isDrainedSynchronously = isDrainedSynchronously;
        this.memory = memory;
        this.table = table;
        this.rows = new Rows();
        this.pipeline = new BatchPipeline(rows, stages, stages.size(), memory);
        table.setAttachedRows(this);
    }

    @Override
    public void close() {
        pipeline.close();
    }

    /**
     * Starts a step of the driver that reads rows of {@code slices}, which {@link #exitStep()} ends. It may wait, see
     * {@link FrameReader#enterStep()}.
     */
    public void enterStep(long slices) {
        this.slices = slices;
        table.enterStep();
        if (table.takeReleased()) {
            NativeSlices.closeFrame(slices);
        }
    }

    public void exitStep() {
        table.exitStep();
    }

    /**
     * The rows behind the stages, which close with the object.
     */
    public BatchPipeline getPipeline() {
        return pipeline;
    }

    /**
     * What reads the rows, before the stages.
     */
    Object getSource() {
        return pipeline.physicalSource();
    }

    public FrameReader getTable() {
        return table;
    }

    void clearTransientBatch() {
        rows.hasTransientBatch = false;
    }

    boolean hasPendingFrameBatch() {
        return rows.hasTransientBatch && pipeline.hasPendingInput(rows.batch);
    }

    /**
     * Releases any temporary buffer used to copy transient decoded-frame columns for downstream stages in the
     * finished morsel so memory returns immediately to the query tracker.
     */
    public @Nullable Throwable releaseCopied(@Nullable Throwable failure) {
        return rows.releaseCopied(failure);
    }

    /**
     * The rows of the slice, with the columns of the table.
     */
    private final class Rows implements BatchSource {
        private final JoinedColumns columns = table.newColumns();
        private final BatchView batch = new BatchView(columns.getColumnCount());
        private SqlExecutionCircuitBreaker circuitBreaker;
        private @Nullable BatchView copied;
        private boolean hasTransientBatch;
        private boolean isCopiedOpen;
        private @Nullable MemoryTracker tracker;

        @Override
        public void beginOpen(BatchOpen open) throws SqlException {
            final SqlExecutionContext executionContext = open.getExecutionContext();
            circuitBreaker = executionContext.getCircuitBreaker();
            tracker = executionContext.getMemoryTracker();
            batch.open(tracker, memory);
            table.open(open);
            columns.open(table.getSymbols(), null);
        }

        @Override
        public void close() {
            Throwable failure = release(null);
            failure = Misc.freeBestEffort(failure, copied);
            copied = null;
            failure = Misc.freeBestEffort(failure, batch);
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, table));
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return columns.getSymbolTable(columnIndex);
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return columns.newSymbolTable(columnIndex);
        }

        @Override
        public @Nullable BatchView next() {
            hasTransientBatch = false;
            final NativeOutputs output = batch.getNativeOutputs(NativeOutputs.Kind.ROWS);
            final long address = output.getAddress();
            while (true) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                switch (NativeSlices.next(slices, table.getRows(), address)) {
                    case NativeRowBatch.PROGRESS_NEEDS_INPUT ->
                            NativeSlices.openFrame(slices, table.getRows(), table.openFrame(NativeSlices.frame(slices)));
                    case NativeRowBatch.PROGRESS_HAS_OUTPUT -> {
                        columns.publish(output, 0, batch, 0);
                        final BufferOwner symbolOwner = table.getSymbolOwner();
                        boolean hasTransient = false;
                        for (int i = 0, n = batch.getColumnCount(); i < n; i++) {
                            final ColumnView column = batch.getColumn(i);
                            final BufferOwner pages = table.getPages(i);
                            if (pages != null) {
                                column.isNativePage = true;
                                column.setDataOwner(pages);
                            } else if (column.isTransient()) {
                                hasTransient = true;
                            }
                            if (symbolOwner != null && column.getSymbolTable() != null) {
                                column.setSymbolOwner(symbolOwner);
                            }
                        }
                        final int rowCount = NativeRowBatch.rowCount(address);
                        batch.setRowCount(rowCount);
                        if (hasTransient && !isDrainedSynchronously && table.isLimited() && rowCount > 0 && !pipeline.hasNoStages()) {
                            hasTransientBatch = false;
                            return copyTransientColumns(batch, rowCount);
                        }
                        hasTransientBatch = hasTransient;
                        return batch;
                    }
                    default -> {
                        hasTransientBatch = false;
                        return null;
                    }
                }
            }
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            slices = 0;
            hasTransientBatch = false;
            failure = releaseCopied(failure);
            tracker = null;
            return batch.release(table.release(columns.release(failure)));
        }

        @Nullable Throwable releaseCopied(@Nullable Throwable failure) {
            isCopiedOpen = false;
            if (copied != null) {
                failure = copied.release(failure);
            }
            return failure;
        }

        /**
         * The table stays open, and its pages mapped, for as long as the execution.
         */
        @Override
        public boolean retainsNativePages() {
            return true;
        }

        /**
         * Copies transient decoded-frame columns (e.g. Parquet) into buffers owned by this reader so downstream
         * stages never dereference buffers freed by {@link FrameReader#releaseFrames()} under a memory limit.
         */
        private BatchView copyTransientColumns(BatchView source, int rowCount) {
            if (copied == null) {
                copied = BatchView.ofBatches(source.getColumnCount());
            }
            if (!isCopiedOpen) {
                copied.open(tracker, memory);
                isCopiedOpen = true;
            }
            final RecordMetadata metadata = table.getMetadata();
            for (int i = 0, n = source.getColumnCount(); i < n; i++) {
                final ColumnView input = source.getColumn(i);
                final ColumnView output = copied.getColumn(i);
                if (!input.isTransient()) {
                    output.copyFrom(input);
                } else {
                    final ColumnBuffer buffer = copied.getBuffer(i, metadata.getColumnType(i));
                    buffer.clear();
                    buffer.appendColumnKeepingErrors(input, 0, rowCount, 0, false);
                    final SymbolTable symbols = input.getSymbolTable();
                    buffer.publish(output, symbols != null ? symbols : output.getSymbolTable());
                    if (symbols != null && output.getSymbolTable() == symbols) {
                        output.setSymbolOwner(input.getSymbolOwner());
                    }
                }
            }
            copied.setRowCount(rowCount);
            return copied;
        }
    }
}
