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
package io.questdb.griffin.batch.agg;

import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.KeptDriver;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.NullIncludingSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativeFills;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The FILL of a SAMPLE BY without a key, over the rows of its buckets in the order of the buckets: it puts out the rows
 * as they come, and between them those of the buckets without one, see {@link NativeFills}. It keeps a batch of rows at
 * most. The buckets of each key are filled by drivers, see {@link KeyedFill}.
 */
final class BatchFill implements BatchOperator {
    static final BatchTraits TRAITS = BatchTraits.expandingRows().earlyEnd();
    private final NativeFill fill;
    // cached NullIncludingSymbolTable wrappers for columns whose gap rows can synthesize NULL
    private final ObjList<NullIncludingSymbolTable> nullSymbolTables = new ObjList<>(0);
    private final NativeFill.Data rows;
    private final KeptDriver state;
    private final ObjList<SymbolTable> symbols = new ObjList<>();
    private boolean hasGrid;
    private SymbolTableSource input;
    // the kernel took the rows of the input batch of the call that comes again
    private boolean isInputTaken;
    private boolean isInputDone;
    private long stream;

    /**
     * Takes {@code fill}. {@code memory}: see {@link ExecutionScope#getDriverMemory}.
     */
    BatchFill(NativeFill fill, @Nullable ExecutionMemory memory) {
        this.fill = fill;
        this.rows = fill.new Data(memory);
        this.state = new KeptDriver(memory, MemoryTag.NATIVE_SAMPLE_BY_LONG_LIST) {
            @Override
            public long create(long allocator) {
                return NativeFills.createStream(fill.getSpec(), allocator);
            }

            @Override
            public void destroy(long address) {
                NativeFills.destroyStream(address);
            }

            @Override
            public void renew(long address, long excess) {
                NativeFills.renewStream(address, excess);
            }
        };
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) throws SqlException {
        this.input = input;
        hasGrid = isInputTaken = isInputDone = false;
        fill.open(input, open.getExecutionContext());
        fill.readSymbols(input, symbols);
        for (int i = 0, n = symbols.size(); i < n; i++) {
            final SymbolTable st = symbols.getQuick(i);
            if (st != null && fill.isNullSynthesizable(i)) {
                symbols.setQuick(i, NullIncludingSymbolTable.wrapBorrowed(st, i, nullSymbolTables));
            }
        }
        stream = state.open(open.getExecutionContext());
        if (fill.hasConstants()) {
            state.setBusy(true);
            fill.setStreamConstants(stream);
            state.setBusy(false);
        }
    }

    @Override
    public void close() {
        Throwable failure = Misc.freeBestEffort(release(null), state);
        failure = Misc.freeBestEffort(failure, rows);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, fill));
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        final NativeOutputs outputs = output.getNativeOutputs(NativeOutputs.Kind.ROWS);
        final long batch = outputs.getAddress();
        final int progress;
        if (isInputTaken) {
            state.setBusy(true);
            progress = NativeFills.nextOfStream(stream, batch);
            state.setBusy(false);
        } else {
            progress = push(input, batch);
        }
        if (NativeRowBatch.writtenBytes(batch) == 0 && NativeRowBatch.rowCount(batch) > 0) {
            // no bucket lacks a row
            for (int i = 0, n = fill.getColumnCount(); i < n; i++) {
                output.getColumn(i).copyFrom(input.getColumn(i));
                final SymbolTable st = symbols.getQuick(i);
                if (st != null && fill.isNullSynthesizable(i)) {
                    output.getColumn(i).setSymbolTable(st);
                }
            }
            output.setRowCount(input.getRowCount());
        } else {
            fill.publish(outputs, output, symbols);
        }
        isInputTaken = progress == NativeRowBatch.PROGRESS_HAS_OUTPUT;
        return switch (progress) {
            case NativeRowBatch.PROGRESS_HAS_OUTPUT -> Progress.HAVE_MORE_OUTPUT;
            case NativeRowBatch.PROGRESS_DONE_EARLY -> Progress.FINISHED;
            default -> Progress.NEED_INPUT;
        };
    }

    @Override
    public Progress finish(BatchView output) {
        if (!isInputDone) {
            if (!hasGrid) {
                layGrid(false);
            }
            state.setBusy(true);
            NativeFills.finishStream(stream);
            state.setBusy(false);
            isInputDone = true;
        }
        final NativeOutputs outputs = output.getNativeOutputs(NativeOutputs.Kind.ROWS);
        state.setBusy(true);
        final int progress = NativeFills.nextOfStream(stream, outputs.getAddress());
        state.setBusy(false);
        fill.publish(outputs, output, symbols);
        return progress == NativeRowBatch.PROGRESS_HAS_OUTPUT ? Progress.HAVE_MORE_OUTPUT : Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return fill.getColumnCount();
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        final SymbolTable st = input.getSymbolTable(columnIndex);
        return fill.isNullSynthesizable(columnIndex) ? NullIncludingSymbolTable.wrapBorrowed(st, columnIndex, nullSymbolTables) : st;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        final SymbolTable st = input.newSymbolTable(columnIndex);
        return fill.isNullSynthesizable(columnIndex) ? NullIncludingSymbolTable.wrapOwned(st) : st;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        stream = 0;
        state.release();
        rows.release();
        symbols.clear();
        nullSymbolTables.clear();
        input = null;
        return fill.release(failure);
    }

    @Override
    public BatchTraits traits() {
        return TRAITS;
    }

    @Override
    public boolean waitsAtOpen() {
        return fill.waitsAtOpen();
    }

    private void layGrid(boolean hasRows) {
        final long grid = fill.describeGrid(hasRows);
        state.setBusy(true);
        NativeFills.layStreamGrid(stream, grid);
        state.setBusy(false);
        hasGrid = true;
    }

    private int push(BatchView input, long batch) {
        final long data = rows.describe(input, 0);
        state.setBusy(true);
        int progress = NativeFills.pushToStream(stream, data, batch);
        if (progress == NativeRowBatch.PROGRESS_EVALUATE) {
            NativeFills.streamFirstBucket(stream, fill.getFirstBucketAddress());
            state.setBusy(false);
            layGrid(true);
            state.setBusy(true);
            progress = NativeFills.pushToStream(stream, data, batch);
        }
        if (progress == NativeRowBatch.PROGRESS_FAILED) {
            throw NativeExpressions.cellError(NativeFills.streamFailure(stream));
        }
        state.setBusy(false);
        return progress;
    }
}
