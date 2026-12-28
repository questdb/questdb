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
import org.jetbrains.annotations.Nullable;

/**
 * The rows of a native frame, or the row ids of a deferred read, that an index read selected, see
 * {@link KeySelections#keyRows}. Each batch takes its rows into storage of its own, which holds a batch of rows: a batch that
 * is still read keeps its rows, and its storage keeps their memory for a later batch once released. A batch of rows that
 * follow each other is a range of the frame, whose values the consumers read without an indirection.
 */
final class StreamedRowsSelection extends RowSelection {
    private final KeySelections selections;
    private boolean hasMore;
    // the rows of the batch the storage holds that the source has not published yet
    private int row;
    private int rowHi;

    StreamedRowsSelection(MorselSource source, KeySelections selections) {
        super(source);
        this.selections = selections;
    }

    @Override
    @Nullable BatchView next() {
        final MorselSource source = this.source;
        if (row == rowHi) {
            if (!hasMore) {
                return null;
            }
            final DirectIntList rows = source.storages.takeWindow().rows;
            rows.clear();
            hasMore = selections.keyRows.next(rows, source.batchRows);
            row = 0;
            rowHi = (int) rows.size();
            if (rowHi == 0) {
                return null;
            }
            // a deferred read publishes the row ids of a decoded frame, which its fetch reads
            source.frameMemory = source.isDeferredRows() ? null : source.wholeFrameMemory();
        }
        final int rowCount = Math.min(source.batchRows, rowHi - row);
        final DirectIntList rows = source.storages.storage().rows;
        final long rowsAddress = rows.getAddress() + ((long) row << 2);
        final int first = rows.get(row);
        final int last = rows.get(row + rowCount - 1);
        row += rowCount;
        if (source.isDeferredRows()) {
            source.publishRowIds(rowsAddress, rowCount);
        } else if (Math.abs(last - first) == rowCount - 1) {
            source.publishRange(first, last < first ? -1 : 1, rowCount, source.claimedRowHi, null);
        } else {
            source.publishRows(rowsAddress, rowCount, source.claimedRowHi);
        }
        return source.batch;
    }

    @Override
    void open() {
        hasMore = true;
        row = rowHi = 0;
    }
}
