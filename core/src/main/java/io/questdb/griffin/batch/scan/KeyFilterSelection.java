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
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import org.jetbrains.annotations.Nullable;

/**
 * The claimed rows whose value of a SYMBOL column is one of the keys of an index read that filters the frames by them, in
 * the direction of the index. The batches of a native frame each take the rows they select into storage of their own, see
 * {@link StreamedRowsSelection}; those of a Parquet frame decoded whole read its storage, which holds the rows they select;
 * and a Parquet morsel decoded in windows selects the rows of each window, which the window's storage keeps for its batches.
 */
final class KeyFilterSelection extends RowSelection {
    private final KeySelections selections;
    private DirectLongList keyBits;
    private int keyColumnIndex;
    private int keyHi;
    private int keyLo;
    private DirectIntList keys;
    // the claimed rows the windows have not decoded yet, or the rows of a frame decoded whole the batches have not read
    private int row;
    private int rowHi;
    // the rows of the decoded window its batches published, and those it selected
    private int selected;
    private int selectedHi;

    KeyFilterSelection(MorselSource source, KeySelections selections) {
        super(source);
        this.selections = selections;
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
            selected += rowCount;
            return source.batch;
        }
        if (row == rowHi) {
            return null;
        }
        final int rowCount = Math.min(source.batchRows, rowHi - row);
        source.publishRows(rowsAddress(row), rowCount, source.claimedRowHi);
        row += rowCount;
        return source.batch;
    }

    /**
     * Selects the claimed rows whose value of SYMBOL column {@code keyColumnIndex} is one of {@code keys}, which have a bit
     * each in {@code keyBits} if they are many, see {@link KeyRows#beginSymbols}.
     */
    KeyFilterSelection of(int keyColumnIndex, DirectIntList keys, DirectLongList keyBits) {
        return of(keyColumnIndex, keys, 0, (int) keys.size(), keyBits);
    }

    KeyFilterSelection of(int keyColumnIndex, DirectIntList keys, int keyLo, int keyHi, DirectLongList keyBits) {
        this.keyColumnIndex = keyColumnIndex;
        this.keys = keys;
        this.keyLo = keyLo;
        this.keyHi = keyHi;
        this.keyBits = keyBits;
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
        beginRows(memory, source.claimedRowLo, source.claimedRowHi);
        if (!source.isDecoded) {
            source.readKeyRows();
            return;
        }
        row = 0;
        rowHi = selectRows();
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

    private void beginRows(PageFrameMemory memory, int lo, int hi) {
        selections.keyRows.beginSymbols(memory.getPageAddress(keyColumnIndex), keys, keyLo, keyHi, keyBits, lo, hi, source.scan.isRowBackward());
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
        beginRows(memory, lo, hi);
        selected = 0;
        selectedHi = selectRows();
    }

    private long rowsAddress(int position) {
        return source.storages.storage().rows.getAddress() + ((long) position << 2);
    }

    /**
     * Lists the rows that the storage of the frame, or of the window, keeps for its batches, and returns their number.
     */
    private int selectRows() {
        final DirectIntList rows = source.storages.storage().rows;
        rows.clear();
        selections.keyRows.next(rows, Integer.MAX_VALUE);
        return (int) rows.size();
    }
}
