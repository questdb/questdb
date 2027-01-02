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

package io.questdb.griffin.batch.scan;

import io.questdb.griffin.batch.BatchView;
import io.questdb.std.DirectIntList;
import io.questdb.std.IntHashSet;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import org.jetbrains.annotations.Nullable;

/**
 * The rows of a decoded frame that an index read selected, see {@link KeySelections#keyRows}, which the selection lists as it
 * opens: the windows of the frame decode them packed, each window the next rows of the list, which its storage keeps, so no
 * window holds the frame; and the batches of a frame decoded whole read its storage, which holds them.
 */
final class ListedRowsSelection extends RowSelection {
    private final DirectIntList list = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
    private final KeySelections selections;
    // the positions in the list of the rows the source has not published yet
    private int row;
    private int rowHi;

    ListedRowsSelection(MorselSource source, KeySelections selections) {
        super(source);
        this.selections = selections;
    }

    @Override
    @Nullable BatchView next() {
        if (row == rowHi) {
            return null;
        }
        final MorselSource source = this.source;
        if (!windows.isOpen()) {
            final int rowCount = Math.min(source.batchRows, rowHi - row);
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
        // the packed rows of a window ascend whatever the order of the list, and the window's storage keeps the frame
        // rows of the window alone
        final boolean isDescending = list.get(lo) > list.get(hi - 1);
        source.publishPacked(isDescending ? hi - 1 - row : row - lo, isDescending ? -1 : 1, source.storages.storage().rows.getAddress() + (long) (row - lo) * Integer.BYTES,
                rowCount, hi - lo, source.candidateColumns(), source.decodedColumns());
        row += rowCount;
        return source.batch;
    }

    @Override
    void open() {
        final MorselSource source = this.source;
        final boolean isWindowed = source.isWindowedMorsel();
        // the storage of a frame decoded whole holds its rows
        final DirectIntList rows = isWindowed ? list : source.storages.storage().rows;
        rows.clear();
        selections.keyRows.next(rows, Integer.MAX_VALUE);
        row = 0;
        rowHi = (int) rows.size();
        if (rowHi == 0) {
            return;
        }
        if (isWindowed) {
            windows.beginProgress(source.scan.isRowBackward());
            // the first read decodes the first window
            windows.begin(0);
            source.frameMemory = null;
            return;
        }
        source.frameMemory = windows.decodeSelected();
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
        return failure;
    }

    void setMemoryTracker(MemoryTracker tracker) {
        list.setMemoryTracker(tracker);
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
            selections.latest.copyCandidates(hi - lo);
        }
    }
}
