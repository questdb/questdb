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

import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.cairo.idx.AbstractPostingIndexReader;
import io.questdb.cairo.idx.CoveringRowCursor;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.std.DirectIntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The claimed rows of keys {@code [keyLo, keyHi)} of a covering index read, whose values the frozen posting reader of the
 * partition has, too. The index lists the rows of one key in the order of the read, with their values in the same order, so
 * each batch takes its rows into storage of its own, as those of {@link StreamedRowsSelection} do. The rows of several keys
 * are put in order all at once, for which the storage of the morsel holds them, and the batches read them by their places
 * there. A covered latest read hands its read over once it has the row of each key, see {@link #order}.
 */
final class CoveredSelection extends RowSelection {
    private final KeySelections selections;
    private @Nullable CoveredIndexRows covered;
    // the rows of the only key, or null where the storage holds all rows of the morsel
    private @Nullable CoveringRowCursor cursor;
    private long indexRowLo;
    // whether storage.values.getIntList(0) holds row permutation places; false for dense latest output
    private boolean isIndexed;
    private boolean isLatestMode;
    private int keyHi;
    private int keyLo;
    private DirectIntList keys;
    private @Nullable AbstractPostingIndexReader reader;
    private int @Nullable [] requiredIncludes;
    // the rows the storage holds that the source has not published yet
    private int row;
    private int rowHi;
    // the rows of several keys, one key after the other
    private @Nullable DirectIntList unsorted;

    CoveredSelection(MorselSource source, KeySelections selections) {
        super(source);
        this.selections = selections;
    }

    @Override
    boolean isWindowable() {
        return false;
    }

    @Override
    @Nullable BatchView next() {
        final MorselSource source = this.source;
        if (cursor != null) {
            return nextOfKey();
        }
        if (row == rowHi) {
            return null;
        }
        final int rowCount = Math.min(source.batchRows, rowHi - row);
        if (!isIndexed && covered.usesLatestSlab()) {
            source.publishCoveredSlab(covered, row, rowCount);
        } else {
            final long places = isIndexed ? source.storages.storage().values.getIntList(0).getAddress() + ((long) row << 2) : 0;
            source.publishCovered(covered, places, row, rowCount);
        }
        row += rowCount;
        return source.batch;
    }

    /**
     * Reads the claimed rows of keys {@code [keyLo, keyHi)} of {@code keys} and the values of {@code requiredIncludes}
     * through the frozen posting reader {@code reader} when the morsel opens.
     */
    CoveredSelection of(AbstractPostingIndexReader reader, DirectIntList keys, int keyLo, int keyHi, long indexRowLo, int[] requiredIncludes) {
        this.reader = reader;
        this.keys = keys;
        this.keyLo = keyLo;
        this.keyHi = keyHi;
        this.indexRowLo = indexRowLo;
        this.requiredIncludes = requiredIncludes;
        return this;
    }

    @Override
    void open() {
        final MorselSource source = this.source;
        if (keyHi - keyLo == 1) {
            cursor = cursorOf(keyLo);
            return;
        }
        final DirectIntList rows = begin();
        for (int i = keyLo; i < keyHi; i++) {
            final CoveringRowCursor cursor = cursorOf(i);
            int count;
            do {
                count = appendRun(cursor, symbolOf(keys.get(i)), rows, BatchRuntime.BATCH_ROW_COUNT);
            } while (count > 0);
        }
        order();
    }

    @Override
    @Nullable Throwable release(@Nullable Throwable failure) {
        if (covered != null) {
            covered.release();
        }
        cursor = null;
        isIndexed = false;
        isLatestMode = false;
        keys = null;
        reader = null;
        requiredIncludes = null;
        unsorted = null;
        row = rowHi = 0;
        return failure;
    }

    static int symbolOf(int key) {
        return key == 0 ? SymbolTable.VALUE_IS_NULL : key - 1;
    }

    /**
     * Appends row {@code first} of the run that {@code cursor} read last, row {@code row} of the frame, to the rows of the
     * morsel.
     */
    void append(CoveringRowCursor cursor, int symbolKey, int first, int row) {
        covered.append(source.storages.storage().values, cursor, symbolKey, first, 1, source.scan.isRowBackward());
        unsorted.add(row);
    }

    /**
     * Begins the rows of the morsel, the values of all of which its storage holds, and returns the empty list of them.
     */
    DirectIntList begin() {
        cursor = null;
        isIndexed = true;
        isLatestMode = false;
        covered.begin(source.storages.storage().values);
        unsorted = selections.keyRows.beginSort();
        return unsorted;
    }

    void close() {
        covered = Misc.free(covered);
    }

    /**
     * Begins dense single-row latest collection into pre-sized storage buffers without sorting.
     */
    void beginLatest(int expectedRows) {
        cursor = null;
        isIndexed = false;
        isLatestMode = true;
        final FrameStorages.FrameStorage storage = source.storages.storage();
        if (!covered.beginLatest(storage.values, expectedRows)) {
            storage.rows.clear();
            if (expectedRows > 0) {
                storage.rows.ensureCapacity(expectedRows);
            }
        }
    }

    /**
     * Appends one latest covered row directly into the dense buffers opened by {@link #beginLatest}.
     */
    void appendLatest(CoveringRowCursor cursor, int symbolKey, int row) {
        covered.appendLatest(cursor, symbolKey, row);
        if (!covered.usesLatestSlab()) {
            source.storages.storage().rows.add(row);
        }
    }

    /**
     * Finishes dense latest collection and publishes directly without indirection or sorting.
     */
    void finishLatest() {
        final MorselSource source = this.source;
        covered.finishLatest();
        source.selection = this;
        row = 0;
        rowHi = covered.usesLatestSlab() ? covered.latestCount() : (int) source.storages.storage().rows.size();
    }

    boolean isLatestMode() {
        return isLatestMode;
    }

    /**
     * Opens the covered values of an execution, of the {@code symbolTables} of the source's columns.
     */
    void openRows(int[] coveringMapping, ObjList<SymbolTable> symbolTables, @Nullable BufferOwner symbolOwner, @Nullable ExecutionMemory memory, @Nullable MemoryTracker tracker, boolean allowLatestSlab) {
        if (covered == null) {
            covered = new CoveredIndexRows(source.metadata, coveringMapping);
        }
        covered.open(symbolTables, symbolOwner, memory, tracker, allowLatestSlab);
    }

    /**
     * Puts the rows appended since {@link #begin()} in the order of the read, and reads the batches of the morsel from
     * them: the selection of the source from now on.
     */
    void order() {
        final MorselSource source = this.source;
        source.selection = this;
        final FrameStorages.FrameStorage storage = source.storages.storage();
        selections.keyRows.sort(storage.rows, storage.values.getIntList(0), source.claimedRowLo, source.claimedRowHi, source.scan.isRowBackward());
        row = 0;
        rowHi = (int) storage.rows.size();
    }

    CoveredIndexRows rows() {
        return covered;
    }

    /**
     * Appends the next run of {@code cursor}, at most {@code limit} rows, to {@code rows} and their values to the storage,
     * and returns the number of its rows.
     */
    private int appendRun(CoveringRowCursor cursor, int symbolKey, DirectIntList rows, int limit) {
        rows.ensureCapacity(limit);
        final int count = cursor.readRun(rows.getAddress() + (rows.size() << 2), limit, source.claimedRowLo);
        if (count > 0) {
            rows.setPos(rows.size() + count);
            covered.append(source.storages.storage().values, cursor, symbolKey, 0, count, source.scan.isRowBackward());
        }
        return count;
    }

    private CoveringRowCursor cursorOf(int keyIndex) {
        return selections.posting.of(reader, keys.get(keyIndex), indexRowLo + source.claimedRowLo, indexRowLo + source.claimedRowHi - 1, requiredIncludes);
    }

    /**
     * The next batch of the only key, in storage of its own.
     */
    private @Nullable BatchView nextOfKey() {
        final MorselSource source = this.source;
        final FrameStorages.FrameStorage storage = source.storages.takeWindow();
        covered.begin(storage.values);
        final DirectIntList rows = storage.rows;
        rows.clear();
        final int limit = source.batchRows;
        int count = 1;
        while (count > 0 && rows.size() < limit) {
            count = appendRun(cursor, symbolOf(keys.get(keyLo)), rows, limit - (int) rows.size());
        }
        if (rows.size() == 0) {
            return null;
        }
        source.publishCovered(covered, 0, 0, (int) rows.size());
        return source.batch;
    }
}
