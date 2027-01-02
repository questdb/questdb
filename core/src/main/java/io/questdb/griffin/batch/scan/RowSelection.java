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
import io.questdb.griffin.batch.DriverSource;
import org.jetbrains.annotations.Nullable;

/**
 * The rows of the morsel a {@link MorselSource} claimed, and how the source reads them: a range of the frame, which the
 * claim chooses, or the rows the index read that claimed the morsel selects, which its {@code of*} call chooses. An index
 * read hands over as the morsel opens, or once it has read its keys, to the selection that delivers the rows it found, see
 * {@link MorselSource#readKeyRows()}, or to a {@link CoveredSelection} for the covered rows of a latest read.
 * <p>
 * Before the morsel opens, the selection of an index read answers for the first decode window of the morsel, which
 * decodes the rows the read selects packed: its rows and pages are those of the whole morsel, as the read has not yet
 * selected any.
 */
abstract sealed class RowSelection permits CoveredSelection, IndexKeySelection, KeyFilterSelection, LatestSelection,
        ListedRowsSelection, RangeSelection, StreamedRowsSelection {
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
     * The bytes of the pages a dictionary-filter test of the claimed morsel holds while it runs, see
     * {@link DriverSource#pendingDictionaryPageBytes()}; 0 unless a range selection tests dictionaries.
     */
    long pendingDictionaryPageBytes() {
        return 0;
    }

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
     * Lets go of what the selection holds for the execution.
     */
    @Nullable Throwable release(@Nullable Throwable failure) {
        return failure;
    }

    /**
     * The bytes of the pages the packed window of the rows of an index read that span frame rows {@code [lo, hi)} holds
     * while it decodes.
     */
    final long pageBytes(int lo, int hi) {
        return windows.pageBytes(null, lo, hi);
    }
}
