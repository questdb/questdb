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

import io.questdb.cairo.idx.CoveringRowCursor;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The claimed rows of keys {@code [keyLo, keyHi)} of a covering index read, whose values the covering sidecar of the
 * partition's frozen posting reader holds: the morsel reads them as it opens, into the storage of the morsel, and its
 * batches publish them in the direction of the index; the rows of several keys merge into row order. A covered latest
 * read hands its read over once it has read the rows of its keys, see {@link #order}.
 */
final class CoveredSelection extends RowSelection {
    private @Nullable CoveredIndexRows covered;
    private long indexRowLo;
    private int keyHi;
    private int keyLo;
    private IntList keys;
    private @Nullable IndexReader reader;
    private int @Nullable [] requiredIncludes;
    // the rows of the morsel the source has not published yet
    private int row;
    private int rowHi;

    CoveredSelection(MorselSource source) {
        super(source);
    }

    @Override
    boolean isWindowable() {
        return false;
    }

    @Override
    @Nullable BatchView next() {
        if (row == rowHi) {
            return null;
        }
        final MorselSource source = this.source;
        final int rowCount = Math.min(source.batchRows, rowHi - row);
        source.servedRows += rowCount;
        source.publishCovered(covered, row, rowCount);
        row += rowCount;
        return source.batch;
    }

    /**
     * Reads the claimed rows of keys {@code [keyLo, keyHi)} of {@code keys} and the values of {@code requiredIncludes}
     * through the frozen posting reader {@code reader} when the morsel opens.
     */
    CoveredSelection of(IndexReader reader, IntList keys, int keyLo, int keyHi, long indexRowLo, int[] requiredIncludes) {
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
        final CoveredIndexRows covered = begin();
        final int rowLo = source.claimedRowLo;
        final long lo = indexRowLo + rowLo;
        final long hi = indexRowLo + source.claimedRowHi - 1;
        final boolean isBackward = source.scan.isRowBackward();
        for (int i = keyLo; i < keyHi; i++) {
            final int key = keys.getQuick(i);
            try (RowCursor cursor = reader.getDetachedCursor(key, lo, hi, requiredIncludes)) {
                if (cursor instanceof CoveringRowCursor sidecar) {
                    covered.appendRuns(sidecar, key == 0 ? SymbolTable.VALUE_IS_NULL : key - 1, rowLo, isBackward);
                }
            }
        }
        order(keyHi - keyLo > 1);
    }

    @Override
    @Nullable Throwable release(@Nullable Throwable failure) {
        if (covered != null) {
            covered.release();
        }
        keys = null;
        reader = null;
        requiredIncludes = null;
        row = rowHi = 0;
        return failure;
    }

    /**
     * Begins the rows of the morsel, whose values the storage of the morsel holds, and returns the rows to append to.
     */
    CoveredIndexRows begin() {
        covered.bind(source.storages.storage().values);
        covered.clear();
        return covered;
    }

    void close() {
        covered = Misc.free(covered);
    }

    /**
     * Opens the covered values of an execution, of the {@code symbolTables} of the source's columns.
     */
    void openRows(int[] coveringMapping, ObjList<SymbolTable> symbolTables, MemoryTracker tracker) {
        if (covered == null) {
            covered = new CoveredIndexRows(source.metadata, coveringMapping);
        }
        covered.open(symbolTables, tracker);
    }

    /**
     * Orders the rows appended since {@link #begin()}, of several keys when {@code hasMultipleKeys}, and reads the
     * morsel's rows from them: the selection of the source from now on.
     */
    void order(boolean hasMultipleKeys) {
        final MorselSource source = this.source;
        source.selection = this;
        final FrameStorages.FrameStorage storage = source.storages.storage();
        covered.order(storage.rows, hasMultipleKeys, hasMultipleKeys && source.scan.isRowBackward());
        row = 0;
        rowHi = (int) storage.rows.size();
    }

    CoveredIndexRows rows() {
        return covered;
    }
}
