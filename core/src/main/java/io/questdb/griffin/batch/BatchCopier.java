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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypeDriver;
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * Appends rows of borrowed batches in order. Operators copying within one execution keep the keys bound to their input
 * dictionaries. Independently materialized SYMBOL columns keep the keys of a dictionary a pin retains while every row
 * comes from it, and translate them into a dictionary of their own once rows of another dictionary arrive. A copy reads
 * no value: the error of a row's value stays with the copy of the value, which raises it when a reader reads it.
 */
public final class BatchCopier {
    private final int @Nullable [] columns;
    // the copies take the row-identity channel of their rows, see BatchView#getRowId
    private final boolean isCopyingRowIds;
    private final RecordMetadata metadata;
    private final boolean ownSymbols;

    public BatchCopier(RecordMetadata metadata) {
        this(metadata, true, null);
    }

    private BatchCopier(RecordMetadata metadata, boolean ownSymbols, int @Nullable [] columns) {
        this(metadata, ownSymbols, columns, true);
    }

    private BatchCopier(RecordMetadata metadata, boolean ownSymbols, int @Nullable [] columns, boolean isCopyingRowIds) {
        this.columns = columns;
        this.metadata = metadata;
        this.ownSymbols = ownSymbols;
        this.isCopyingRowIds = isCopyingRowIds;
    }

    static BatchCopier forExecution(RecordMetadata metadata) {
        return new BatchCopier(metadata, false, null);
    }

    static BatchCopier forExecution(RecordMetadata metadata, int[] columns) {
        return new BatchCopier(metadata, false, columns);
    }

    /**
     * A copier for one execution whose copies take the values of the rows and leave the row-identity channel behind:
     * for an owner whose readers read no row id of its copies, and whose input defers no projection.
     */
    static BatchCopier forValues(RecordMetadata metadata) {
        return new BatchCopier(metadata, false, null, false);
    }

    /**
     * {@link #forValues(RecordMetadata)} for the columns {@code columns} of {@code metadata}.
     */
    static BatchCopier forValues(RecordMetadata metadata, int[] columns) {
        return new BatchCopier(metadata, false, columns, false);
    }

    public void append(BatchView source, int rowLo, int rowHi, BatchView target) {
        append(source, rowLo, rowHi, target, ownSymbols);
    }

    void append(BatchView source, int rowLo, int rowHi, BatchView target, boolean ownSymbols) {
        assert rowLo <= rowHi && rowHi <= source.getRowCount();
        // the materialization of a deferred projection passes the row ids on as it writes the values
        assert isCopyingRowIds || source.deferredProjection == null;
        try {
            if (source.deferredProjection != null) {
                source.deferredProjection.materialize(source, rowLo, rowHi, target, this, ownSymbols);
            } else {
                appendColumns(source, rowLo, rowHi, target, ownSymbols);
            }
        } catch (Throwable th) {
            try {
                target.truncateOwnedRows(target.getRowCount());
            } catch (Throwable cleanup) {
                Misc.foldCleanupFailure(th, cleanup);
            }
            throw th;
        }
    }

    private void appendColumns(BatchView source, int lo, int hi, BatchView target, boolean ownSymbols) {
        final int first = target.getRowCount();
        for (int k = 0, n = getColumnCount(); k < n; k++) {
            final int i = getColumnIndex(k);
            final ColumnView input = source.getColumn(i);
            final ColumnBuffer buffer = target.getBuffer(i, metadata.getColumnType(i));
            buffer.appendColumnKeepingErrors(input, lo, hi, first, ownSymbols);
            final ColumnView output = target.getColumn(i);
            final SymbolTable symbols = input.getSymbolTable();
            buffer.publish(output, symbols != null ? symbols : output.getSymbolTable());
            if (symbols != null && output.getSymbolTable() == symbols) {
                output.setSymbolOwner(input.getSymbolOwner());
            }
        }
        if (isCopyingRowIds) {
            target.appendRowIds(source, lo, hi);
        }
        target.setRowCount(first + hi - lo);
    }

    int getColumnCount() {
        return columns == null ? metadata.getColumnCount() : columns.length;
    }

    int getColumnIndex(int index) {
        return columns == null ? index : columns[index];
    }

    long fixedRowBytes() {
        long bytes = 0;
        for (int i = 0, n = getColumnCount(); i < n; i++) {
            final int type = metadata.getColumnType(getColumnIndex(i));
            final int size = ColumnType.sizeOf(type);
            if (size <= 0 && !ColumnType.isNull(type)) {
                return -1;
            }
            bytes += Math.max(0, size);
        }
        return bytes;
    }

    /**
     * The bytes a copy of rows {@code [lo, hi)} of the column takes, its values and their auxiliary entries.
     */
    static long copyBytes(ColumnView col, int type, int lo, int hi) {
        if (!ColumnType.isVarSize(type)) {
            return (long) (hi - lo) * ColumnType.sizeOf(type);
        }
        final ColumnTypeDriver driver = ColumnType.getDriver(type);
        long bytes = driver.getAuxVectorSize(hi - lo);
        for (int r = lo; r < hi; r++) {
            final long row = col.mappedRow(r);
            if (col.getLayout() == ColumnView.LAYOUT_VARCHAR_SLICE) {
                final int size = VarcharTypeDriver.getSliceValueSize(col.getAuxAddress(), row);
                bytes += size > VarcharTypeDriver.VARCHAR_MAX_BYTES_FULLY_INLINED ? size : 0;
            } else {
                bytes += driver.getDataVectorSize(col.getAuxAddress(), row, row);
            }
        }
        return bytes;
    }

    public void clear(BatchView target) {
        for (int k = 0, n = getColumnCount(); k < n; k++) {
            final int i = getColumnIndex(k);
            target.getBuffer(i, metadata.getColumnType(i)).clear();
        }
        target.setRowCount(0);
    }

    /**
     * Whether every column the copier copies holds values of a fixed size, or none, as a NULL column does: a copy of
     * rows then takes the same bytes for each, which {@link #reserve} makes room for.
     */
    boolean isFixedSize() {
        return fixedRowBytes() >= 0;
    }

    /**
     * Makes room in the columns of {@code target} that the copier copies for {@code rows} rows in all, at once, see
     * {@link ColumnBuffer#reserve}; the copier copies values of fixed size alone, see {@link #isFixedSize}.
     */
    void reserve(BatchView target, long rows) {
        assert isFixedSize();
        for (int k = 0, n = getColumnCount(); k < n; k++) {
            final int i = getColumnIndex(k);
            target.getBuffer(i, metadata.getColumnType(i)).reserve(rows);
        }
    }
}
