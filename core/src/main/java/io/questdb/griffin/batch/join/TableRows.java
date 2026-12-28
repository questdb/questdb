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
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.ExchangeEvidence;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.griffin.batch.StageChain;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import io.questdb.griffin.batch.kernel.NativeSlices;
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
    private final @Nullable ExecutionMemory memory;
    private final BatchPipeline pipeline;
    private final FrameReader table;
    // the slices of the driver, which the kernel owns
    private long slices;

    /**
     * Takes {@code table} and {@code stages}. {@code memory}: see {@link StageChain}.
     */
    TableRows(FrameReader table, ObjList<BatchOperator> stages, @Nullable ExecutionMemory memory) {
        this.memory = memory;
        this.table = table;
        this.pipeline = new BatchPipeline(new Rows(), stages, stages.size(), memory);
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

    /**
     * The rows of the slice, with the columns of the table.
     */
    private final class Rows implements BatchSource {
        private final JoinedColumns columns = table.newColumns();
        private final BatchView batch = new BatchView(columns.getColumnCount());
        private SqlExecutionCircuitBreaker circuitBreaker;

        @Override
        public void beginOpen(BatchOpen open) throws SqlException {
            final SqlExecutionContext executionContext = open.getExecutionContext();
            circuitBreaker = executionContext.getCircuitBreaker();
            batch.open(executionContext.getMemoryTracker(), memory);
            table.open(open);
            columns.open(table.getSymbols(), null);
        }

        @Override
        public void close() {
            final Throwable failure = release(null);
            Misc.free(batch);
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
                        for (int i = 0, n = batch.getColumnCount(); i < n; i++) {
                            final ColumnView column = batch.getColumn(i);
                            final BufferOwner pages = table.getPages(i);
                            if (pages != null) {
                                column.isNativePage = true;
                                column.setDataOwner(pages);
                            }
                            if (symbolOwner != null && column.getSymbolTable() != null) {
                                column.setSymbolOwner(symbolOwner);
                            }
                        }
                        batch.setRowCount(NativeRowBatch.rowCount(address));
                        return batch;
                    }
                    default -> {
                        return null;
                    }
                }
            }
        }

        @Override
        public void readEvidence(ExchangeEvidence sink) {
            table.readEvidence(sink);
            sink.addSearch(table.getDecodeCount(), 0);
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            slices = 0;
            return batch.release(table.release(columns.release(failure)));
        }

        /**
         * The table stays open, and its pages mapped, for as long as the execution.
         */
        @Override
        public boolean retainsNativePages() {
            return true;
        }
    }
}
