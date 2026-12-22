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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.std.BitSet;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Passes input columns on and computes the other columns through their kernels. A constant's kernel writes one row,
 * which every row of the column maps.
 */
public final class BatchProjection implements BatchOperator, LiveViewWalInput.ScratchRetaining {
    // the type of the buffer of each column: its own type, or STRING for a SYMBOL column lowered as text
    private final IntList bufferTypes;
    // a failure other than a value's, raised after the rows before the row that failed are out, as a row-at-a-time
    // execution raises it; a value that fails is an error of its cell, which a reader of the cell raises
    private final AsyncQueryErrorState error = new AsyncQueryErrorState();
    private final IntList inputIndexes;
    private final boolean isRowByRow;
    // the kernel of each computed column, null where the column passes an input column on; null for a selection
    private final @Nullable ObjList<BatchExpression> kernels;
    private final BatchTraits traits;
    private SymbolTableSource input;
    private int startedColumns;

    /**
     * A projection that selects input columns and computes none.
     */
    BatchProjection(RecordMetadata metadata, IntList inputIndexes) {
        this(metadata, inputIndexes, null, false, null);
    }

    /**
     * {@code isRowByRow}: the kernels are called row by row, each row's left to right, as legacy calls its functions,
     * because a call can see what an earlier call did. {@code textColumns}: the computed SYMBOL columns whose consumers
     * read only their text, which the projection writes instead of keys, so their dictionaries mint no key; null for none.
     */
    BatchProjection(RecordMetadata metadata, IntList inputIndexes, @Nullable ObjList<BatchExpression> kernels, boolean isRowByRow,
                    @Nullable BitSet textColumns) {
        this.kernels = kernels;
        this.isRowByRow = isRowByRow;
        this.inputIndexes = inputIndexes;
        final boolean selection = kernels == null;
        // every computed column has a kernel
        assert selection || kernels.size() == inputIndexes.size();
        this.bufferTypes = new IntList(inputIndexes.size());
        for (int i = 0, n = inputIndexes.size(); i < n; i++) {
            assert (inputIndexes.getQuick(i) < 0) == (kernels != null && kernels.getQuick(i) != null);
            assert textColumns == null || !textColumns.get(i) || inputIndexes.getQuick(i) < 0 && ColumnType.isSymbol(metadata.getColumnType(i));
            bufferTypes.add(textColumns != null && textColumns.get(i) ? ColumnType.STRING : metadata.getColumnType(i));
        }
        this.traits = traits(metadata, inputIndexes, selection, canReadAhead(), textColumns);
    }

    /**
     * The traits of a projection of rows of {@code metadata} whose columns pass on the input columns at
     * {@code inputIndexes}, -1 for a computed column, see {@link #BatchProjection(RecordMetadata, IntList, ObjList, boolean, BitSet)}:
     * with {@code isSelection}, the projection has no kernel. {@code canReadAhead}: no computed column fails or reads
     * text, unless it is a constant, see {@link BatchExpression#canReadAhead()}.
     */
    static BatchTraits traits(RecordMetadata metadata, IntList inputIndexes, boolean isSelection, boolean canReadAhead, @Nullable BitSet textColumns) {
        return BatchTraits.sameRows().selection(isSelection).inputColumns(inputIndexes).readAhead(canReadAhead).replay(isSelection)
                .rowBytes(ownedRowBytes(metadata, inputIndexes, textColumns)).demandTransparent();
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(releaseKernels(null, false), kernels));
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        if (error.hasError()) {
            error.throwError();
        }
        int rowCount = input.getRowCount();
        final int columnCount = inputIndexes.size();
        for (int i = 0; i < columnCount; i++) {
            final int inputIndex = inputIndexes.getQuick(i);
            if (inputIndex >= 0) {
                output.getColumn(i).copyFrom(input.getColumn(inputIndex));
            } else {
                final int type = bufferTypes.getQuick(i);
                final BatchExpression kernel = kernels.getQuick(i);
                final ColumnBuffer buffer = kernel.isConstant() ? output.getBuffer(i, type, 1) : output.getBuffer(i, type);
                buffer.clear();
                if (isRowByRow) {
                    kernel.bind(input);
                }
            }
        }
        if (isRowByRow) {
            int row = 0;
            try {
                for (; row < rowCount; row++) {
                    for (int i = 0; i < columnCount; i++) {
                        if (inputIndexes.getQuick(i) < 0) {
                            final BatchExpression kernel = kernels.getQuick(i);
                            if (row == 0 || !kernel.isConstant()) {
                                kernel.append(row, output.getBuffer(i, bufferTypes.getQuick(i)));
                            }
                        }
                    }
                }
            } catch (RuntimeException e) {
                BatchOperator.deferRowError(error, row, e);
                rowCount = row;
            }
        } else {
            // a column stops at the first row that failed so far: a later column's earlier row fails first in row order
            for (int i = 0; i < columnCount; i++) {
                if (inputIndexes.getQuick(i) < 0) {
                    final BatchExpression kernel = kernels.getQuick(i);
                    final ColumnBuffer buffer = output.getBuffer(i, bufferTypes.getQuick(i));
                    if (!kernel.isConstant()) {
                        rowCount = kernel.write(input, rowCount, buffer, error);
                    } else if (rowCount > 0) {
                        // a constant reads no row of the batch
                        kernel.append(0, buffer);
                    }
                }
            }
        }
        output.passRows(input, rowCount);
        for (int i = 0; i < columnCount; i++) {
            if (inputIndexes.getQuick(i) < 0) {
                final int type = bufferTypes.getQuick(i);
                final ColumnView column = output.getColumn(i);
                output.getBuffer(i, type).publish(column, ColumnType.isSymbol(type) ? symbolFunction(i) : null);
                if (kernels.getQuick(i).isConstant() && !ColumnType.isNull(type)) {
                    column.mapConstant();
                }
            }
        }
        return error.hasError() ? Progress.HAVE_MORE_OUTPUT : Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        output.setRowCount(0);
        return Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return inputIndexes.size();
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        final int inputIndex = inputIndexes.getQuick(columnIndex);
        return inputIndex >= 0 ? input.getSymbolTable(inputIndex) : symbolFunction(columnIndex);
    }

    @Override
    public BatchTraits traits() {
        return traits;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        final int inputIndex = inputIndexes.getQuick(columnIndex);
        return inputIndex >= 0 ? input.newSymbolTable(inputIndex) : symbolFunction(columnIndex).newSymbolTable();
    }

    /**
     * The fixed-width bytes of the computed columns of a row, or -1 when one of them has a variable width: each column
     * of {@code textColumns} writes STRING, see {@link #bufferTypes}.
     */
    private static long ownedRowBytes(RecordMetadata metadata, IntList inputIndexes, @Nullable BitSet textColumns) {
        long bytes = 0;
        for (int i = 0, n = inputIndexes.size(); i < n; i++) {
            if (inputIndexes.getQuick(i) < 0) {
                final int type = textColumns != null && textColumns.get(i) ? ColumnType.STRING : metadata.getColumnType(i);
                final int size = ColumnType.sizeOf(type);
                if (size <= 0 && type != ColumnType.NULL) {
                    return -1;
                }
                bytes += size;
            }
        }
        return bytes;
    }

    private boolean canReadAhead() {
        for (int i = 0; i < inputIndexes.size(); i++) {
            if (inputIndexes.getQuick(i) < 0) {
                final BatchExpression kernel = kernels.getQuick(i);
                if (!kernel.isConstant() && !kernel.canReadAhead()) {
                    return false;
                }
            }
        }
        return true;
    }

    private SymbolFunction symbolFunction(int index) {
        return kernels.getQuick(index).symbol().dictionary();
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen batchOpen) throws SqlException {
        final SqlExecutionContext executionContext = batchOpen.getExecutionContext();
        this.input = input;
        if (kernels != null) {
            while (startedColumns < kernels.size()) {
                final BatchExpression kernel = kernels.getQuick(startedColumns++);
                if (kernel != null) {
                    kernel.open(input, executionContext);
                }
            }
        }
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        return releaseScratch(failure, false);
    }

    @Override
    public @Nullable Throwable releaseScratch(@Nullable Throwable failure, boolean retainScratch) {
        return releaseKernels(failure, retainScratch);
    }

    @Override
    public long reportedSize(long inputSize) {
        return inputSize;
    }

    private @Nullable Throwable releaseKernels(@Nullable Throwable failure, boolean retainScratch) {
        for (int i = 0; i < startedColumns; i++) {
            final BatchExpression kernel = kernels.getQuick(i);
            if (kernel != null) {
                failure = kernel.release(failure, retainScratch);
            }
        }
        error.clear();
        input = null;
        startedColumns = 0;
        return failure;
    }
}
