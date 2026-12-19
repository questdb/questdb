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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Window functions whose every window reads only rows its input delivers before the current one, over input whose
 * rows keep their order: the rows of a batch update their partitions through the window's kernels, see
 * {@link WindowKernels#stream}, or each row updates legacy's functions, which then give the row's results; the rows
 * leave in the batch they came in.
 */
final class StreamingWindow implements BatchOperator {
    // a streamed window passes its consumer's demand on to its input, see #demand
    static final BatchTraits TRAITS = BatchTraits.BLOCKING.demandTransparent();
    private final ObjList<ColumnBuffer> buffers = new ObjList<>();
    private final AsyncQueryErrorState error = new AsyncQueryErrorState();
    private final WindowCalls calls;
    // the output column of each function's results
    private final IntList functionColumns;
    // legacy's functions, null where the kernels evaluate the calls
    private final @Nullable WindowFunctions functions;
    private final @Nullable WindowKernels kernels;
    // the window evaluates no row its consumer does not read: its functions wait, so the consumer can observe the
    // evaluation of a row
    private final boolean isDemandBound;
    private final BatchRecord record = new BatchRecord();
    // the rows the consumer still reads from the output, see BatchOperator#demand
    private long demand = Long.MAX_VALUE;
    // the input row of the first row of the output, past the rows of the outputs emitted from the input before
    private int firstRow;
    private @Nullable BatchView kernelOutput;
    private int kernelOutputRows;
    private int kernelPendingRows;
    private boolean isOpen;

    /**
     * Streams {@code calls}, which the window owns once constructed. {@code waitsForWal}: a function waits for WAL
     * progress.
     */
    StreamingWindow(WindowCalls calls, boolean waitsForWal) {
        this.calls = calls;
        this.functions = calls instanceof WindowFunctions legacy ? legacy : null;
        this.kernels = calls instanceof WindowKernels set ? set : null;
        this.isDemandBound = waitsForWal;
        final int functionCount = calls.getCallCount();
        functionColumns = new IntList(functionCount);
        functionColumns.setPos(functionCount);
        for (int i = 0, n = calls.getColumnCount(); i < n; i++) {
            final int source = calls.getSource(i);
            if (source < 0) {
                functionColumns.setQuick(-source - 1, i);
            }
        }
        buffers.setPos(functionCount);
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, calls);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, record));
    }

    @Override
    public long demand(long outputRows) {
        demand = outputRows;
        return outputRows;
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        if (error.hasError()) {
            error.throwError();
        }
        if (kernels != null) {
            return executeKernels(kernels, input, output);
        }
        assert functions != null;
        final int rowCount = input.getRowCount();
        final int functionCount = functions.getCallCount();
        final WindowFunctions.SavedPosition saved = functions.getSaved();
        // a resumed call appends to the results of the rows before the suspended one
        final boolean isResumed = saved != null && (saved.row > firstRow || saved.output > 0);
        for (int i = 0; i < functionCount; i++) {
            final int column = functionColumns.getQuick(i);
            final ColumnBuffer buffer = output.getBuffer(column, functions.getMetadata().getColumnType(column));
            if (!isResumed) {
                buffer.clear();
            }
            buffers.setQuick(i, buffer);
        }
        record.of(input);
        int row = saved == null ? firstRow : Math.max(saved.row, firstRow);
        // the output stops at the rows the consumer still reads, past the row a resumed call completes
        final long lastRow = isDemandBound && demand < rowCount - firstRow
                ? Math.min(rowCount, Math.max(firstRow + Math.max(demand, 1), row + 1)) : rowCount;
        try {
            for (; row < lastRow; row++) {
                record.setRow(row);
                if (saved == null) {
                    WindowFunction.computeNext(functions.getFunctions(), record);
                    for (int i = 0; i < functionCount; i++) {
                        buffers.getQuick(i).append(functions.getFunction(i), record);
                    }
                } else {
                    for (; saved.function < functionCount; saved.function++) {
                        functions.getFunction(saved.function).computeNext(record);
                        saved.clearArguments();
                    }
                    for (; saved.output < functionCount; saved.output++) {
                        buffers.getQuick(saved.output).append(functions.getFunction(saved.output), record);
                        saved.clearArguments();
                    }
                    saved.function = 0;
                    saved.output = 0;
                    saved.row = row + 1;
                }
            }
            if (saved != null && row == rowCount) {
                saved.row = 0;
            }
        } catch (QueryPendingException pending) {
            throw pending;
        } catch (RuntimeException e) {
            BatchOperator.deferRowError(error, row - firstRow, e);
        }
        for (int i = 0, n = functions.getColumnCount(); i < n; i++) {
            final int source = functions.getSource(i);
            if (source >= 0) {
                output.getColumn(i).copyFrom(input.getColumn(source), firstRow);
            }
        }
        for (int i = 0; i < functionCount; i++) {
            buffers.getQuick(i).publish(output.getColumn(functionColumns.getQuick(i)), functions.getResultSymbolTable(i));
        }
        output.setRowCount(row - firstRow);
        if (error.hasError()) {
            firstRow = 0;
            return Progress.HAVE_MORE_OUTPUT;
        }
        if (row < rowCount) {
            firstRow = row;
            return Progress.HAVE_MORE_OUTPUT;
        }
        firstRow = 0;
        return Progress.NEED_INPUT;
    }

    /**
     * Streams the rows of {@code input} through the kernels; a row that fails stops the output before it, and the next
     * execution raises its error.
     */
    private Progress executeKernels(WindowKernels kernels, BatchView input, BatchView output) {
        final int functionCount = kernels.getCallCount();
        final int rowCount = input.getRowCount();
        final WindowKernels.Pass pass = kernels.getPasses().getQuick(0);
        // A row cursor can observe a sequence between advances. A batch consumer asks for its whole prefix.
        final boolean resuming = pass.waitingRow >= 0;
        final int count = resuming ? kernelPendingRows : pass.readsVolatile() ? (int) Math.min(rowCount - firstRow, Math.max(1L, demand)) : rowCount;
        final boolean continues = firstRow > 0 && kernelOutput == output;
        kernelPendingRows = count;
        for (int i = 0; !resuming && i < functionCount; i++) {
            final int column = functionColumns.getQuick(i);
            // A downstream owner may have retained this buffer. getBuffer supplies a writable one for this prefix.
            final ColumnBuffer buffer = output.getBuffer(column, kernels.getMetadata().getColumnType(column));
            final ColumnView view = output.getColumn(column);
            if (continues && kernelOutputRows == count && buffer == buffers.getQuick(i)) {
                kernels.setOutput(i, view.getDataAddress());
            } else {
                buffer.clear();
                kernels.setOutput(i, buffer.appendFixedRows(count));
                buffers.setQuick(i, buffer);
                buffer.publish(view, kernels.getResultSymbolTable(i));
            }
        }
        final int stop = kernels.stream(pass, input, firstRow, count);
        if (stop < count) {
            try {
                kernels.raise(pass, stop);
            } catch (RuntimeException e) {
                BatchOperator.deferRowError(error, stop, e);
            }
        }
        for (int i = 0, n = kernels.getColumnCount(); i < n; i++) {
            final int source = kernels.getSource(i);
            if (source >= 0) {
                final ColumnView view = output.getColumn(i);
                if (continues) {
                    view.skipRows(kernelOutputRows);
                } else {
                    view.copyFrom(input.getColumn(source), firstRow);
                }
            }
        }
        kernelOutput = output;
        kernelOutputRows = stop;
        output.setRowCount(stop);
        firstRow += stop;
        if (error.hasError() || firstRow < rowCount) {
            return Progress.HAVE_MORE_OUTPUT;
        }
        firstRow = 0;
        return Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        output.setRowCount(0);
        return Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return calls.getColumnCount();
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return calls.getSymbolTable(columnIndex);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return calls.newSymbolTable(columnIndex);
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen batchOpen) throws SqlException {
        final SqlExecutionContext executionContext = batchOpen.getExecutionContext();
        isOpen = true;
        calls.open(input, executionContext, executionContext.getCircuitBreaker());
    }

    @Override
    public long reportedSize(long inputSize) {
        return inputSize;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        if (isOpen) {
            isOpen = false;
            demand = Long.MAX_VALUE;
            kernelOutput = null;
            firstRow = 0;
            error.clear();
            failure = calls.release(failure);
        }
        return failure;
    }

    @Override
    public BatchTraits traits() {
        return TRAITS;
    }
}
