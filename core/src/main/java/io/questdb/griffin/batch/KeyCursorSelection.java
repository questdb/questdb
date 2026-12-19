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
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The claimed rows a key cursor streams, rows relative to the first claimed row in delivery order: the rows of one key
 * of an index read, which the claim reads through the partition's index reader, or the rows another selection streams
 * as the morsel opens. Each batch takes its rows into storage of its own, which holds a batch of rows: a batch that is
 * still read keeps its rows, and its storage keeps their memory for a later batch once released. The batches of a
 * deferred read publish the row ids of the rows, which its fetch reads, rather than their values. A decoded morsel the
 * source decodes in windows lists the rows the cursor streams in a {@link MergedRowsSelection} instead, which decodes
 * them packed.
 */
final class KeyCursorSelection extends RowSelection {
    private @Nullable RowCursor cursor;
    // the rows of the batch the storage holds that the source has not published yet
    private int row;
    private int rowHi;

    KeyCursorSelection(MorselSource source) {
        super(source);
    }

    @Override
    @Nullable BatchView next() {
        final MorselSource source = this.source;
        if (row == rowHi) {
            if (cursor == null) {
                return null;
            }
            final FrameStorages.FrameStorage storage = source.storages.takeWindow();
            final DirectIntList rows = storage.rows;
            rows.clear();
            final int rowLo = source.claimedRowLo;
            final int batchRows = source.batchRows;
            while (rows.size() < batchRows && cursor.hasNext()) {
                rows.add(rowLo + (int) cursor.next());
            }
            row = 0;
            rowHi = (int) rows.size();
            if (rowHi == 0) {
                cursor = Misc.free(cursor);
                return null;
            }
            // a deferred read publishes the row ids of a decoded frame, which its fetch reads
            source.frameMemory = source.isDeferredRows() ? null : source.wholeFrameMemory();
        }
        final int rowCount = Math.min(source.batchRows, rowHi - row);
        source.servedRows += rowCount;
        final long rowsAddress = source.storages.storage().rows.getAddress() + (long) row * Integer.BYTES;
        if (source.isDeferredRows()) {
            source.publishRowIds(rowsAddress, rowCount);
        } else {
            source.publishRows(rowsAddress, rowCount, source.claimedRowHi);
        }
        row += rowCount;
        return source.batch;
    }

    /**
     * Streams the claimed rows of index key {@code key} through {@code reader}, which reads the partition whose first
     * row is index row {@code indexRowLo}.
     */
    KeyCursorSelection of(IndexReader reader, int key, long indexRowLo) {
        final MorselSource source = this.source;
        return of(reader.getCursor(key, indexRowLo + source.claimedRowLo, indexRowLo + source.claimedRowHi - 1));
    }

    /**
     * Streams the rows of {@code cursor}, which the selection owns.
     */
    KeyCursorSelection of(RowCursor cursor) {
        assert this.cursor == null;
        this.cursor = cursor;
        row = rowHi = 0;
        return this;
    }

    @Override
    void open() {
        if (source.isWindowedMorsel()) {
            // the rows of a decoded frame decode packed in windows: the cursor streams no batch of its own
            final MergedRowsSelection merged = source.merged;
            final DirectIntList selection = merged.beginList();
            final int rowLo = source.claimedRowLo;
            while (cursor.hasNext()) {
                selection.add(rowLo + (int) cursor.next());
            }
            cursor = Misc.free(cursor);
            merged.deliver();
        }
    }

    @Override
    @Nullable Throwable release(@Nullable Throwable failure) {
        failure = Misc.freeBestEffort(failure, cursor);
        cursor = null;
        row = rowHi = 0;
        return failure;
    }
}
