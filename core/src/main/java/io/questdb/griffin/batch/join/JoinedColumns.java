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

import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.KeptRecords;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.NullIncludingSymbolTable;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * The columns of an input of a join in the rows that a kernel puts out, for one thread: with symbol tables of its own over
 * those of the input.
 */
final class JoinedColumns implements SymbolTableSource {
    // the columns of the input that the join puts out, in the order of the output, or null for all of them
    private final @Nullable IntList columns;
    // whether unmatched rows can extend this side with NULL values
    private final boolean isNullExtended;
    // optional join keys and left metadata for wrapping a dynamic right key over a static left key
    private final @Nullable JoinKeyColumns keys;
    private final @Nullable RecordMetadata leftMetadata;
    // the columns of the input
    private final RecordMetadata metadata;
    // by column, null for a column of another type than SYMBOL
    private final ObjList<SymbolTable> symbols;
    // by output column: left key column index when wrapped over left's static symbol table, or -1
    private final IntList wrappedLeftColumns;
    private boolean hasWrappedKeys;
    private SymbolTableSource input;
    private @Nullable SymbolTableSource leftInput;
    // the values of the RECORD columns of the input, or null when it has none
    private @Nullable KeptRecords records;

    JoinedColumns(RecordMetadata metadata) {
        this(metadata, null, false, null, null);
    }

    JoinedColumns(RecordMetadata metadata, @Nullable IntList columns) {
        this(metadata, columns, false, null, null);
    }

    JoinedColumns(RecordMetadata metadata, @Nullable IntList columns, boolean isNullExtended) {
        this(metadata, columns, isNullExtended, null, null);
    }

    JoinedColumns(
            RecordMetadata metadata,
            @Nullable IntList columns,
            boolean isNullExtended,
            @Nullable JoinKeyColumns keys,
            @Nullable RecordMetadata leftMetadata
    ) {
        this.metadata = metadata;
        this.columns = columns;
        this.isNullExtended = isNullExtended;
        this.keys = keys;
        this.leftMetadata = leftMetadata;
        final int count = getColumnCount();
        this.symbols = new ObjList<>(count);
        this.wrappedLeftColumns = new IntList(count);
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return symbols.getQuick(columnIndex);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        final int leftCol = columnIndex < wrappedLeftColumns.size() ? wrappedLeftColumns.getQuick(columnIndex) : -1;
        final SymbolTable table = leftCol >= 0
                ? leftInput.newSymbolTable(leftCol)
                : input.newSymbolTable(inputColumn(columnIndex));
        return isNullExtended ? NullIncludingSymbolTable.wrapOwned(table) : table;
    }

    int getColumnCount() {
        return columns != null ? columns.size() : metadata.getColumnCount();
    }

    boolean hasWrappedKeys() {
        return hasWrappedKeys;
    }

    /**
     * Takes the symbol tables of {@code input}, which is open, and {@code records}, the values of its RECORD columns, or null
     * when it has none.
     */
    void open(SymbolTableSource input, @Nullable KeptRecords records) {
        open(input, records, null);
    }

    /**
     * Opens with optional {@code leftInput} so dynamic SYMBOL join key outputs can wrap a static left key's dictionary.
     */
    void open(SymbolTableSource input, @Nullable KeptRecords records, @Nullable SymbolTableSource leftInput) {
        this.input = input;
        this.records = records;
        this.leftInput = leftInput;
        this.hasWrappedKeys = false;
        this.wrappedLeftColumns.clear();
        for (int i = 0, n = getColumnCount(); i < n; i++) {
            final int inputCol = inputColumn(i);
            int wrappedLeftCol = -1;
            SymbolTable table = null;
            if (ColumnType.isSymbol(metadata.getColumnType(inputCol))) {
                table = input.newSymbolTable(inputCol);
                if (keys != null && leftInput != null && leftMetadata != null && !(table instanceof StaticSymbolTable)) {
                    final int leftCol = findStaticLeftKey(inputCol, leftInput);
                    if (leftCol >= 0) {
                        Misc.freeIfCloseable(table);
                        table = leftInput.newSymbolTable(leftCol);
                        wrappedLeftCol = leftCol;
                        hasWrappedKeys = true;
                    }
                }
                if (isNullExtended) {
                    table = NullIncludingSymbolTable.wrapOwned(table);
                }
            }
            wrappedLeftColumns.add(wrappedLeftCol);
            symbols.add(table);
        }
    }

    /**
     * Rewrites wrapped right SYMBOL key columns into output buffers with left's static keys for matched rows.
     */
    void remapWrappedKeys(BatchView leftBatch, int leftRowOffset, BatchView output, int outputColumn, int rowCount) {
        if (!hasWrappedKeys || rowCount == 0) {
            return;
        }
        for (int i = 0, n = wrappedLeftColumns.size(); i < n; i++) {
            final int leftCol = wrappedLeftColumns.getQuick(i);
            if (leftCol < 0) {
                continue;
            }
            final int outColIdx = outputColumn + i;
            final ColumnView outCol = output.getColumn(outColIdx);
            if (outCol.getLayout() == ColumnView.LAYOUT_ABSENT) {
                continue;
            }
            final ColumnView srcCol = leftBatch.getColumn(leftCol);
            final ColumnBuffer buf = output.getBuffer(outColIdx, ColumnType.SYMBOL, rowCount);
            buf.clear();
            for (int r = 0; r < rowCount; r++) {
                final long outCell = outCol.fixedAddress(r, 2);
                if (outCell == 0 || Unsafe.getInt(outCell) == SymbolTable.VALUE_IS_NULL) {
                    buf.appendSymbolKey(SymbolTable.VALUE_IS_NULL);
                } else {
                    final long srcAddr = srcCol.fixedAddress(leftRowOffset + r, 2);
                    buf.appendSymbolKey(srcAddr != 0 ? Unsafe.getInt(srcAddr) : SymbolTable.VALUE_IS_NULL);
                }
            }
            buf.publish(outCol, symbols.getQuick(i));
            outCol.setSymbolOwner(srcCol.getSymbolOwner());
        }
    }

    /**
     * Makes the columns of {@code output} from {@code outputColumn} on those in {@code rows}, a batch of rows that has them
     * from {@code firstColumn} on.
     */
    void publish(NativeOutputs rows, int firstColumn, BatchView output, int outputColumn) {
        publish(rows.getAddress(), rows.allocation, firstColumn, null, output, outputColumn);
    }

    /**
     * Does the same for rows that a kernel wrote to {@code batch}, see {@link NativeRowBatch}, into the memory of
     * {@code owner}, or its own when that is null, until it writes the next ones. {@code inputRows}: the batch of the input
     * that the rows come from, for RECORD columns whose values nobody keeps.
     */
    void publish(long batch, @Nullable BufferOwner owner, int firstColumn, @Nullable BatchView inputRows, BatchView output, int outputColumn) {
        for (int i = 0, n = getColumnCount(); i < n; i++) {
            final int inputColumn = inputColumn(i);
            final ColumnView column = output.getColumn(outputColumn + i);
            column.ofDescriptor(NativeRowBatch.column(batch, firstColumn + i), owner, symbols.getQuick(i));
            if (records != null) {
                records.publish(inputColumn, column);
            } else if (inputRows != null && ColumnType.tagOf(metadata.getColumnType(inputColumn)) == ColumnType.RECORD) {
                final ColumnView values = inputRows.getColumn(inputColumn);
                column.setRecords(values.getRecordFields(), values.getRecordCopier());
            }
        }
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        input = null;
        leftInput = null;
        records = null;
        hasWrappedKeys = false;
        wrappedLeftColumns.clear();
        failure = Misc.freeObjListIfCloseableBestEffort(failure, symbols);
        symbols.clear();
        return failure;
    }

    private int findStaticLeftKey(int rightColumn, SymbolTableSource leftSource) {
        for (int k = 0, n = keys.size(); k < n; k++) {
            if (keys.getRightColumn(k) == rightColumn) {
                final int leftCol = keys.getLeftColumn(k);
                if (ColumnType.isSymbol(leftMetadata.getColumnType(leftCol))
                        && leftSource.getSymbolTable(leftCol) instanceof StaticSymbolTable) {
                    return leftCol;
                }
            }
        }
        return -1;
    }

    private int inputColumn(int column) {
        return columns != null ? columns.getQuick(column) : column;
    }
}
