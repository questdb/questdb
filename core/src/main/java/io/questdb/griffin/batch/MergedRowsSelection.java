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

import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * The claimed rows an index read selected, listed in delivery order: the rows of several keys merge into row order. A
 * claim lists them when the partition's reader needs a single owner; the other selections of an index read list theirs
 * as the morsel opens, or once they have read their keys, and hand the read over. The batches of a native frame, or the
 * row ids of a deferred read, each take theirs into storage of their own, through a {@link KeyCursorSelection}; the
 * windows of a decoded frame decode them packed, each window the next rows of the list, which its storage keeps, so no
 * window holds the frame; and the batches of a frame decoded whole read its storage, which holds them.
 */
final class MergedRowsSelection extends RowSelection {
    // the rows of several keys, a bit per claimed row, which merge into row order
    private final DirectLongList bits = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT, true);
    private final ListCursor cursor = new ListCursor();
    private final DirectIntList list = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
    private boolean isMerging;
    // the positions in the list of the rows the source has not published yet
    private int row;
    private int rowHi;

    MergedRowsSelection(MorselSource source) {
        super(source);
    }

    @Override
    @Nullable BatchView next() {
        if (row == rowHi) {
            return null;
        }
        final MorselSource source = this.source;
        if (!windows.isOpen()) {
            final int rowCount = Math.min(source.batchRows, rowHi - row);
            source.servedRows += rowCount;
            source.publishRows(source.storages.storage().rows.getAddress() + (long) row * Integer.BYTES, rowCount, source.claimedRowHi);
            row += rowCount;
            return source.batch;
        }
        if (row == windows.hi()) {
            decodeWindow();
        }
        final int lo = windows.lo();
        final int hi = windows.hi();
        final int rowCount = Math.min(source.batchRows, hi - row);
        source.servedRows += rowCount;
        // the packed rows of a window ascend whatever the order of the list, and the window's storage keeps the frame
        // rows of the window alone
        final boolean isDescending = list.get(lo) > list.get(hi - 1);
        source.publishPacked(isDescending ? hi - 1 - row : row - lo, isDescending ? -1 : 1, source.storages.storage().rows.getAddress() + (long) (row - lo) * Integer.BYTES,
                rowCount, hi - lo, source.candidateColumns());
        row += rowCount;
        return source.batch;
    }

    @Override
    void open() {
        deliver();
    }

    @Override
    long pendingPageBytes(int rows) {
        if (!windows.isOpen()) {
            return super.pendingPageBytes(rows);
        }
        final int first = list.get(row);
        final int last = list.get(row + rows - 1);
        return pageBytes(Math.min(first, last), Math.max(first, last) + 1);
    }

    @Override
    int pendingWindowRows() {
        if (windows.isOpen()) {
            return row == windows.hi() && row < rowHi ? windows.sizeNext(rowHi - row, null) : 0;
        }
        return super.pendingWindowRows();
    }

    @Override
    @Nullable Throwable release(@Nullable Throwable failure) {
        row = rowHi = 0;
        list.close();
        Misc.free(bits);
        return failure;
    }

    /**
     * Adds frame row {@code row}, in delivery order unless the list merges the rows of several keys.
     */
    void addRow(int row) {
        if (isMerging) {
            IndexScan.setBit(bits.getAddress(), row - source.claimedRowLo);
        } else {
            list.add(row);
        }
    }

    /**
     * Clears the list and returns it, for the caller to list rows in delivery order.
     */
    DirectIntList beginList() {
        list.clear();
        return list;
    }

    /**
     * Begins a list of the rows of {@code keyCount} keys, see {@link #addRow}.
     */
    void beginRows(int keyCount) {
        list.clear();
        isMerging = keyCount > 1;
        if (isMerging) {
            final MorselSource source = this.source;
            IndexScan.clearBits(bits, source.claimedRowHi - source.claimedRowLo);
        }
    }

    /**
     * Reads the morsel's rows from the list: the selection of the source from now on.
     */
    void deliver() {
        final MorselSource source = this.source;
        source.selection = this;
        row = rowHi = 0;
        if (list.size() == 0) {
            return;
        }
        if (!source.isDecoded || source.isDeferredRows()) {
            source.streamRows(cursor.of());
            return;
        }
        if (source.isWindowedMorsel()) {
            rowHi = (int) list.size();
            windows.beginProgress(rowHi > 1 && list.get(0) > list.get(rowHi - 1));
            // the first read decodes the first window
            windows.begin(0);
            source.frameMemory = null;
            return;
        }
        source.frameMemory = windows.decodeSelected(list);
        rowHi = (int) list.size();
    }

    /**
     * Ends the list: the rows of several keys merge into row order, and the rows listed in ascending order, when
     * {@code isAscending}, reverse for a backward read.
     */
    void endRows(boolean isAscending) {
        final MorselSource source = this.source;
        if (isMerging) {
            final int rowLo = source.claimedRowLo;
            final long address = bits.getAddress();
            for (int word = 0, n = (int) bits.size(); word < n; word++) {
                long value = Unsafe.getLong(address + ((long) word << 3));
                while (value != 0) {
                    list.add(rowLo + (word << 6) + Long.numberOfTrailingZeros(value));
                    value &= value - 1;
                }
            }
        }
        if (isAscending && source.scan.isRowBackward()) {
            list.reverse();
        }
    }

    /**
     * Lists the claimed rows of keys {@code [keyLo, keyHi)} of {@code keys} through {@code reader}, which reads the
     * partition whose first row is index row {@code indexRowLo}, now.
     */
    MergedRowsSelection readRows(IndexReader reader, IntList keys, int keyLo, int keyHi, long indexRowLo) {
        final MorselSource source = this.source;
        beginRows(keyHi - keyLo);
        final int rowLo = source.claimedRowLo;
        final long lo = indexRowLo + rowLo;
        final long hi = indexRowLo + source.claimedRowHi - 1;
        for (int i = keyLo; i < keyHi; i++) {
            try (RowCursor rows = rowIdCursor(reader, keys.getQuick(i), lo, hi)) {
                while (rows.hasNext()) {
                    addRow(rowLo + (int) rows.next());
                }
            }
        }
        endRows(isMerging);
        return this;
    }

    void setMemoryTracker(MemoryTracker tracker) {
        list.setMemoryTracker(tracker);
        bits.setMemoryTracker(tracker);
    }

    /**
     * Decodes the next window of the list packed, through the progress of the morsel, so each page of the frame
     * decompresses once. The winners of a latest read decode the columns its candidate predicate leaves, and copy the
     * values of the others out of the columns its candidates decoded.
     */
    private void decodeWindow() {
        final MorselSource source = this.source;
        final int lo = row;
        final int hi = lo + windows.sizeNext(rowHi - row, null);
        final IntHashSet copiedColumns = source.candidateColumns();
        source.frameMemory = windows.decodePacked(list, lo, hi, copiedColumns);
        if (copiedColumns != null) {
            source.latest.copyCandidates(hi - lo);
        }
    }

    /**
     * The rows of the list, relative to the first claimed row, in delivery order.
     */
    private final class ListCursor implements RowCursor {
        private int position;
        // the first claimed row, which the rows the cursor returns are relative to
        private int rowLo;

        @Override
        public boolean hasNext() {
            return position < list.size();
        }

        @Override
        public long next() {
            return list.get(position++) - rowLo;
        }

        private ListCursor of() {
            position = 0;
            rowLo = source.claimedRowLo;
            return this;
        }
    }
}
