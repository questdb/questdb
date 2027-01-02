/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.MemoryTurns;
import io.questdb.griffin.batch.NativeBatch;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.griffin.batch.ProgressWait;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import io.questdb.griffin.batch.kernel.NativeUnnest;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * An UNNEST step on one driver, which the Rust kernel runs: each row of the input comes out once for each element of its
 * lists, columns that the stage before computes, see {@link PhysicalUnnest}.
 */
final class BatchUnnest implements BatchOperator, ExecutionMemory.Kept, MemoryTurns.Holder {
    // to measure the lists of so few rows costs no more than the call
    private static final int MIN_ROWS = 32;
    private final PhysicalUnnest physical;
    private final @Nullable MemoryTurns documentTurns;
    // that of the kernel, which stays for the next execution then, or null
    private final @Nullable ExecutionMemory memory;
    private final NativeBatch rows;
    private SqlExecutionCircuitBreaker circuitBreaker;
    // the rows the consumer still reads from the output, see BatchOperator#demand
    private long demand = Long.MAX_VALUE;
    // the most rows that it reads, see BatchOperator#enoughRows
    private long enoughRows = Long.MAX_VALUE;
    private long handle;
    private SymbolTableSource input;
    // whether the kernel has rows of the batch that are not out
    private boolean isBegun;
    private boolean isResumingAfterErrors;
    // that of the driver, see MemoryTurns.Holder#getMorsel
    private volatile int morsel = Integer.MAX_VALUE;
    private int rowHi;
    // the kernel has the rows of the batch from here to rowHi
    private int rowLo;
    private @Nullable MemoryTracker tracker;
    // the turns of the drivers while the query has a memory limit and documents to parse, else null
    private @Nullable MemoryTurns turns;
    private @Nullable ProgressWait wait;

    /**
     * {@code inputMetadata}: the rows of the input with their lists. {@code documentTurns}: the turns that the drivers take at
     * the memory for documents, or null for arrays alone. {@code memory}: see {@link ExecutionScope#getDriverMemory}.
     */
    BatchUnnest(PhysicalUnnest physical, RecordMetadata inputMetadata, @Nullable MemoryTurns documentTurns, @Nullable ExecutionMemory memory) {
        this.physical = physical;
        this.documentTurns = documentTurns;
        this.memory = memory;
        this.rows = new NativeBatch(inputMetadata, memory);
        if (documentTurns != null) {
            documentTurns.add(this);
        }
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        tracker = executionContext.getMemoryTracker();
        this.input = input;
        circuitBreaker = executionContext.getCircuitBreaker();
        demand = Long.MAX_VALUE;
        enoughRows = Long.MAX_VALUE;
        isBegun = false;
        rowHi = 0;
        rowLo = 0;
        rows.open(tracker);
        if (documentTurns != null && tracker != null && tracker.hasLimit()) {
            assert turns == null;
            turns = documentTurns;
            turns.open();
            if (wait == null) {
                wait = turns.newWait();
            }
            wait.of(executionContext);
        }
    }

    @Override
    public boolean canOpenLate() {
        return documentTurns == null;
    }

    @Override
    public void close() {
        final Throwable failure = release(null);
        destroy();
        rows.close();
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * An input row expands to any number of output rows, none included, so the row that yields the next output row may
     * be any of them.
     */
    @Override
    public long demand(long outputRows) {
        demand = outputRows;
        return outputRows == Long.MAX_VALUE ? outputRows : 1;
    }

    @Override
    public void destroy() {
        if (handle != 0) {
            NativeUnnest.destroy(handle);
            handle = 0;
            if (memory != null) {
                memory.remove(this);
            }
        }
    }

    /**
     * As a row may have no elements, no number of them is surely enough.
     */
    @Override
    public long enoughRows(long outputRows) {
        enoughRows = outputRows;
        return Long.MAX_VALUE;
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        final NativeOutputs outputs = output.getNativeOutputs(NativeOutputs.Kind.ROWS);
        final int progress = turns != null ? nextInTurn(input, outputs) : next(input, outputs);
        if (progress == NativeRowBatch.PROGRESS_FAILED) {
            throw NativeExpressions.cellError(NativeRowBatch.failure(outputs.getAddress()));
        }
        publish(input, outputs, output);
        if (progress == NativeRowBatch.PROGRESS_NEEDS_INPUT) {
            isBegun = false;
            rowLo = rowHi;
            if (rowLo == input.getRowCount()) {
                rowLo = 0;
                return Progress.NEED_INPUT;
            }
        }
        return Progress.HAVE_MORE_OUTPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        output.setRowCount(0);
        return Progress.FINISHED;
    }

    @Override
    public boolean freeMemory(boolean isForced) {
        return handle == 0 || NativeUnnest.freeDocuments(handle, isForced);
    }

    @Override
    public int getColumnCount() {
        return physical.getColumnCount();
    }

    @Override
    public int getMorsel() {
        return morsel;
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return columnIndex < physical.getPassedCount() ? input.getSymbolTable(columnIndex) : null;
    }

    @Override
    public @Nullable Throwable leaveMorsel(@Nullable Throwable failure) {
        if (isBegun) {
            isBegun = false;
            if (turns != null) {
                turns.drop(this);
            }
        }
        rowHi = 0;
        rowLo = 0;
        morsel = Integer.MAX_VALUE;
        return failure;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return columnIndex < physical.getPassedCount() ? input.newSymbolTable(columnIndex) : null;
    }

    @Override
    public void openMorsel(int ordinal) {
        morsel = ordinal;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        if (memory == null) {
            destroy();
        }
        if (turns != null) {
            turns.release();
            Misc.free(wait);
            turns = null;
        }
        input = null;
        demand = Long.MAX_VALUE;
        enoughRows = Long.MAX_VALUE;
        isBegun = false;
        isResumingAfterErrors = false;
        morsel = Integer.MAX_VALUE;
        rowHi = 0;
        rowLo = 0;
        return rows.release(failure);
    }

    @Override
    public void renew() {
        NativeUnnest.renew(handle, memory.getExcessBytes());
    }

    @Override
    public boolean resumeAfterErrors() {
        isResumingAfterErrors = true;
        return true;
    }

    @Override
    public BatchTraits traits() {
        return physical.traits();
    }

    private void createKernel() {
        handle = physical.createKernel(ExecutionMemory.allocator(memory, MemoryTag.NATIVE_DEFAULT, tracker));
        if (memory != null) {
            memory.add(this);
        }
    }

    private int next(BatchView input, NativeOutputs outputs) {
        if (handle == 0) {
            createKernel();
        }
        if (!isBegun) {
            rowHi = Math.min(input.getRowCount(), rowLo + nextRowCount());
            NativeUnnest.begin(handle, rows.describe(input, rowLo), rows.getColumnCount(), rowHi - rowLo, isResumingAfterErrors);
            isBegun = true;
        }
        return NativeUnnest.next(handle, outputs.getAddress(), Math.min(demand, enoughRows));
    }

    /**
     * As {@link #next}, for a query with a memory limit: the parser of a large document takes many times its size, so the
     * drivers call one after another once it was too much.
     */
    private int nextInTurn(BatchView input, NativeOutputs outputs) {
        while (true) {
            final boolean isAlone = turns.begin(this, wait);
            boolean isShort = false;
            try {
                return next(input, outputs);
            } catch (CairoException e) {
                if (isAlone || !e.isOutOfMemory()) {
                    throw e;
                }
                isShort = true;
            } finally {
                turns.end(this, isShort);
            }
        }
    }

    /**
     * The rows that the kernel takes next. It measures the lists of all of them first, so for a consumer that reads few rows
     * it takes as many, since most lists have an element, and as many as all before it in the batch once those had too few.
     */
    private int nextRowCount() {
        return (int) Math.clamp(Math.min(demand, enoughRows), Math.max(MIN_ROWS, Math.min(rowLo, BatchRuntime.BATCH_ROW_COUNT)), BatchRuntime.BATCH_ROW_COUNT);
    }

    @Override
    public boolean mayWaitDuringExecution() {
        return true;
    }

    private void publish(BatchView input, NativeOutputs outputs, BatchView output) {
        final long batch = outputs.getAddress();
        final int rowCount = NativeRowBatch.rowCount(batch);
        output.setRowCount(rowCount);
        if (rowCount == 0) {
            // the kernel describes no columns
            return;
        }
        final int passedCount = physical.getPassedCount();
        for (int i = 0, n = physical.getColumnCount(); i < n; i++) {
            final long column = NativeRowBatch.column(batch, i);
            if (i < passedCount) {
                output.getColumn(i).ofPicked(input.getColumn(i), input.getRowCount(), column, outputs.allocation);
            } else {
                output.getColumn(i).ofDescriptor(column, outputs.allocation, null);
            }
        }
        output.clearRowIds();
    }
}
