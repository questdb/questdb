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
import io.questdb.std.IntHashSet;
import org.jetbrains.annotations.Nullable;

/**
 * The rows of the morsel a {@link MorselSource} claimed, and how the source reads them: a range of the frame, which the
 * claim chooses, or the rows the index read that claimed the morsel selects, which its {@code of*} call chooses. Each
 * selection owns the cursors it reads. The read of some selections hands over to another as the morsel opens, or once
 * it has read its keys: the rows of a native frame, or the row ids of a deferred read, stream through a
 * {@link KeyCursorSelection}; the rows an index read selects in a decoded frame, a {@link MergedRowsSelection}; the
 * covered rows of a latest read, a {@link CoveredSelection}.
 * <p>
 * Before the morsel opens, the selection of an index read answers for the first decode window of the morsel, which
 * decodes the rows the read selects packed: its rows and pages are those of the whole morsel, as the read has not yet
 * selected any.
 */
abstract sealed class RowSelection permits CoveredSelection, ImplicitNullSelection, IndexKeySelection, KeyCursorSelection,
        KeyFilterSelection, LatestSelection, MergedRowsSelection, RangeSelection {
    final MorselSource source;
    final DecodeWindows windows;

    RowSelection(MorselSource source) {
        this.source = source;
        this.windows = source.windows;
    }

    /**
     * Whether the batches of the morsel read storage of the source, see {@link DriverSource#isHeld()}.
     */
    boolean isHeld() {
        return true;
    }

    /**
     * Whether the selection reads a decoded morsel in decode windows, through a decoder that resumes the frame's row
     * group: the rows an index read selects decode packed, unless the read defers them to a fetch.
     */
    boolean isWindowable() {
        return !source.scan.isIndexRowsDeferred();
    }

    /**
     * Returns the next batch of the rows of the morsel, or null after the last.
     */
    abstract @Nullable BatchView next();

    /**
     * Opens the claimed morsel: reads the rows it selects now, or begins the read that selects them.
     */
    abstract void open();

    /**
     * The bytes of the pages that the next window of {@code rows} rows holds while it decodes, see
     * {@link DriverSource#pendingPageBytes}: the first window of a morsel that reads the rows an index selects measures
     * every row of the morsel.
     */
    long pendingPageBytes(int rows) {
        final MorselSource source = this.source;
        windows.beginProgress(source.scan.isRowBackward());
        return pageBytes(source.claimedRowLo, source.claimedRowHi);
    }

    /**
     * The rows the next read of the morsel decodes into new storage, see {@link DriverSource#pendingWindowRows()}: those
     * of its first window, which decodes the rows an index read selects packed.
     */
    int pendingWindowRows() {
        return source.isWindowedMorsel() ? windows.rowsOf(source.claimedRowHi - source.claimedRowLo) : 0;
    }

    /**
     * Lets go of the cursors the selection holds.
     */
    @Nullable Throwable release(@Nullable Throwable failure) {
        return failure;
    }

    /**
     * The bytes of the pages the packed window of the rows of an index read that span frame rows {@code [lo, hi)} holds
     * while it decodes: the winners of a latest read decode the columns of its candidate predicate apart, which they
     * copy, through the progress of the payload.
     */
    final long pageBytes(int lo, int hi) {
        final IntHashSet candidateColumns = source.candidateColumns();
        return windows.pageBytes(candidateColumns, lo, hi, candidateColumns != null);
    }

    /**
     * The cursor of the rows of index key {@code key} in index rows {@code [lo, hi]} of {@code reader}: a detached cursor
     * of a frozen reader, which drivers share.
     */
    static RowCursor rowIdCursor(IndexReader reader, int key, long lo, long hi) {
        return reader.isFrozen() ? reader.getDetachedCursor(key, lo, hi, null) : reader.getCursor(key, lo, hi);
    }
}
