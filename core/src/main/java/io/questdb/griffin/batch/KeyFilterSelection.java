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

import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.std.DirectIntList;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * The claimed rows whose value of a SYMBOL column has its index key in the bit set of an index read that filters the
 * frames by its keys, in the direction of the index. The batches of a native frame each take the rows they select into
 * storage of their own, through a {@link KeyCursorSelection}; those of a Parquet frame decoded whole read its storage,
 * which holds the rows they select; and a Parquet morsel decoded in windows selects the rows of each window, which the
 * window's storage keeps for its batches.
 */
final class KeyFilterSelection extends RowSelection {
    private final KeyRows keyRows = new KeyRows();
    private int keyBitCount;
    private long keyBits;
    private int keyColumnIndex;
    // the claimed rows the windows have not decoded yet, or the rows of a frame decoded whole the batches have not read
    private int row;
    private int rowHi;
    // the rows of the decoded window its batches published, and those it selected
    private int selected;
    private int selectedHi;

    KeyFilterSelection(MorselSource source) {
        super(source);
    }

    @Override
    boolean isWindowable() {
        return true;
    }

    @Override
    @Nullable BatchView next() {
        final MorselSource source = this.source;
        if (windows.isOpen()) {
            while (selected == selectedHi) {
                if (row == rowHi) {
                    return null;
                }
                decodeWindow();
            }
            final int rowCount = Math.min(source.batchRows, selectedHi - selected);
            source.publishRows(rowsAddress(selected), rowCount, windows.hi());
            source.servedRows += rowCount;
            selected += rowCount;
            return source.batch;
        }
        if (row == rowHi) {
            return null;
        }
        final int rowCount = Math.min(source.batchRows, rowHi - row);
        source.servedRows += rowCount;
        source.publishRows(rowsAddress(row), rowCount, source.claimedRowHi);
        row += rowCount;
        return source.batch;
    }

    /**
     * Selects the claimed rows whose value of SYMBOL column {@code keyColumnIndex} has its index key in the bit set at
     * {@code keyBits}, of {@code keyBitCount} bits.
     */
    KeyFilterSelection of(int keyColumnIndex, long keyBits, int keyBitCount) {
        this.keyColumnIndex = keyColumnIndex;
        this.keyBits = keyBits;
        this.keyBitCount = keyBitCount;
        return this;
    }

    @Override
    void open() {
        final MorselSource source = this.source;
        if (source.isWindowedMorsel()) {
            final boolean isBackward = source.scan.isRowBackward();
            windows.beginProgress(isBackward);
            row = source.claimedRowLo;
            rowHi = source.claimedRowHi;
            selected = selectedHi = 0;
            // the first read decodes the first window, at the end of the morsel the filter reads first
            windows.begin(isBackward ? rowHi : row);
            source.frameMemory = null;
            return;
        }
        final PageFrameMemory memory = source.wholeFrameMemory();
        source.frameMemory = memory;
        keyRows.of(memory.getPageAddress(keyColumnIndex), source.claimedRowLo, source.claimedRowHi);
        if (!source.isDecoded) {
            // the batches of a native frame each take the rows they select into storage of their own
            source.streamRows(keyRows);
            return;
        }
        // the batches of a frame decoded whole read its storage, which holds the rows they select
        final DirectIntList rows = source.storages.storage().rows;
        rows.clear();
        keyRows.drain(rows);
        row = 0;
        rowHi = (int) rows.size();
    }

    @Override
    long pendingPageBytes(int rows) {
        final MorselSource source = this.source;
        final boolean isBackward = source.scan.isRowBackward();
        final int lo;
        if (!windows.isOpen()) {
            lo = isBackward ? source.claimedRowHi - rows : source.claimedRowLo;
            windows.beginProgress(isBackward);
        } else {
            lo = isBackward ? rowHi - rows : row;
        }
        return pageBytes(lo, lo + rows);
    }

    @Override
    int pendingWindowRows() {
        if (windows.isOpen()) {
            return selected == selectedHi && row < rowHi ? windows.sizeNext(rowHi - row, null) : 0;
        }
        return super.pendingWindowRows();
    }

    /**
     * Decodes the next window of the rows of the morsel, the rows the scan reads first, and selects the rows of the
     * window whose key the filter keeps, which the window's storage keeps for its batches.
     */
    private void decodeWindow() {
        final int rows = windows.sizeNext(rowHi - row, null);
        final int lo;
        final int hi;
        if (source.scan.isRowBackward()) {
            hi = rowHi;
            lo = hi - rows;
            rowHi = lo;
        } else {
            lo = row;
            hi = lo + rows;
            row = hi;
        }
        final PageFrameMemory memory = windows.decode(null, lo, hi);
        source.frameMemory = memory;
        final DirectIntList selection = source.storages.storage().rows;
        selection.clear();
        keyRows.of(memory.getPageAddress(keyColumnIndex), lo, hi);
        keyRows.drain(selection);
        selected = 0;
        selectedHi = (int) selection.size();
    }

    private long rowsAddress(int position) {
        return source.storages.storage().rows.getAddress() + ((long) position << 2);
    }

    /**
     * The rows of a frame whose value of the key column has its index key in the filter's bit set, in delivery order.
     */
    private final class KeyRows implements RowCursor {
        private long address;
        private int end;
        private int next;
        private int row;
        // the first claimed row, which the rows the cursor returns are relative to
        private int rowLo;
        private int step;

        @Override
        public boolean hasNext() {
            for (; row != end; row += step) {
                final int value = address == 0 ? SymbolTable.VALUE_IS_NULL : Unsafe.getInt(address + ((long) row << 2));
                final int key = value == SymbolTable.VALUE_IS_NULL ? 0 : value + 1;
                // the rows of the snapshot hold only the symbols of its symbol table
                assert key < keyBitCount;
                if (IndexScan.hasBit(keyBits, key)) {
                    next = row;
                    row += step;
                    return true;
                }
            }
            return false;
        }

        @Override
        public long next() {
            return next - rowLo;
        }

        private void drain(DirectIntList rows) {
            while (hasNext()) {
                rows.add(next);
            }
        }

        /**
         * Reads rows {@code [lo, hi)} of the key column's values at {@code address}, 0 for a column without values.
         */
        private void of(long address, int lo, int hi) {
            this.address = address;
            rowLo = source.claimedRowLo;
            if (source.scan.isRowBackward()) {
                row = hi - 1;
                end = lo - 1;
                step = -1;
            } else {
                row = lo;
                end = hi;
                step = 1;
            }
        }
    }
}
