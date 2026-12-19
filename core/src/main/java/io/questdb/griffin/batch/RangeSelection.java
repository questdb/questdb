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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.griffin.engine.table.SelectivityStats;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import org.jetbrains.annotations.Nullable;

/**
 * The claimed rows of the frame, in scan order: the last first for a backward scan. A Parquet morsel decodes whole or in
 * windows, see {@link DecodeWindows}. A filter that reads its columns first, see {@link LateFilterRows}, has the frame
 * or each window decode them alone, and the payload of the rows it keeps once it has read them all: a frame decoded
 * whole decodes the payload beside the filter columns, and the rows a window keeps decode theirs packed, in parts that
 * the window budget holds. The filter reads its columns first in a whole Parquet frame while it keeps few of the rows
 * of the whole Parquet frames it sampled. A scan whose window functions read its early columns first decodes those
 * alone.
 */
final class RangeSelection extends RowSelection {
    // the share of the rows of the frames it sampled that the late filter kept, which decides whether it collects the
    // rows of the next frame
    private final SelectivityStats filterSelectivity = new SelectivityStats();
    // the rows the late filter examined and kept of the frame it samples
    private int filterExamined;
    private int filterMatched;
    // whether the late filter samples its selectivity in the frame: a whole Parquet frame
    private boolean isSamplingFilter;
    private int row;
    private int rowHi;

    RangeSelection(MorselSource source) {
        super(source);
    }

    @Override
    boolean isHeld() {
        return source.isDecoded;
    }

    @Override
    boolean isWindowable() {
        return true;
    }

    @Override
    @Nullable BatchView next() {
        if (row == rowHi) {
            return null;
        }
        if (isWindowRead()) {
            decodeWindow();
        }
        final MorselSource source = this.source;
        final boolean isBackward = source.scan.isBackward();
        final boolean isWindowed = windows.isOpen();
        final int rowCount = Math.min(source.batchRows, !isWindowed ? rowHi - row : isBackward ? rowHi - windows.lo() : windows.hi() - row);
        final boolean isPredicateOnly = isCollecting();
        // a filter that collects the rows it keeps serves them once it decodes their payload, see emitFilterRows
        if (!isPredicateOnly) {
            source.servedRows += rowCount;
        }
        source.publishRange(isBackward ? rowHi - 1 : row, isBackward ? -1 : 1, rowCount, isWindowed ? windows.hi() : source.claimedRowHi, isPredicateOnly);
        if (isBackward) {
            rowHi -= rowCount;
        } else {
            row += rowCount;
        }
        return source.batch;
    }

    @Override
    void open() {
        final MorselSource source = this.source;
        row = source.claimedRowLo;
        rowHi = source.claimedRowHi;
        final LateFilterRows filter = source.lateFilter;
        final IntHashSet earlyColumns = source.scan.earlyColumns();
        if (source.isWindowedMorsel()) {
            final boolean isBackward = source.scan.isBackward();
            windows.beginProgress(isBackward);
            // a scan whose window reads its early columns reads them first, not those of a filter
            if (filter != null && earlyColumns == null) {
                beginFilterFrame(true, source.isWholeFrame());
            }
            // the first read decodes the first window, at the end of the morsel the scan reads first
            windows.begin(isBackward ? rowHi : row);
            source.frameMemory = null;
            return;
        }
        IntHashSet columns = source.isDecoded ? earlyColumns : null;
        if (columns == null && filter != null && beginFilterFrame(source.isDecoded, source.isWholeFrame())) {
            columns = filter.columns;
        }
        if (columns != null) {
            source.frameMemory = source.storages.storage().decoder().decode(source.morselFrame, columns, 0, Integer.MAX_VALUE, null);
        } else {
            source.frameMemory = source.isDecoded ? source.storages.storage().decoder().decode(source.morselFrame, null, row, rowHi, null)
                    : source.morselFrame;
        }
    }

    @Override
    long pendingPageBytes(int rows) {
        final MorselSource source = this.source;
        final boolean isBackward = source.scan.isBackward();
        final boolean isFirst = !windows.isOpen();
        final int lo;
        if (isFirst) {
            lo = isBackward ? source.claimedRowHi - rows : source.claimedRowLo;
            // the decode of the window's columns through the progress resumes the chunks the measure begins
            windows.beginProgress(isBackward);
        } else {
            lo = isBackward ? rowHi - rows : row;
        }
        final LateFilterRows filter = source.lateFilter;
        final IntHashSet earlyColumns = source.scan.earlyColumns();
        if (filter != null && earlyColumns == null && (isFirst ? collectsFilterFrame(true, source.isWholeFrame()) : filter.isCollecting)) {
            return windows.pageBytes(filter.columns, lo, lo + rows, true);
        }
        return windows.pageBytes(earlyColumns, lo, lo + rows, false);
    }

    @Override
    int pendingWindowRows() {
        if (windows.isOpen()) {
            return isWindowRead() && row < rowHi ? sizeNextWindow() : 0;
        }
        return super.pendingWindowRows();
    }

    /**
     * Publishes the next batch of the kept rows of the filter from {@code offset} on, in scan order, into
     * {@code output}: the filter columns its predicate batches read, and the payload, which a window decodes for the
     * part of its kept rows that the batch begins. Returns the rows published.
     */
    int emitFilterRows(BatchView output, DirectLongList keptRows, int offset) {
        final MorselSource source = this.source;
        final IntHashSet filterColumns = source.lateFilter.columns;
        final boolean isBackward = source.scan.isBackward();
        final int size = (int) keptRows.size();
        final boolean isWindowed = windows.isOpen();
        if (isWindowed && offset == windows.getPayloadHi()) {
            windows.decodePayload(keptRows, offset, isBackward, filterColumns);
        }
        final int count = Math.min(Math.min(size - offset, source.batchRows), isWindowed ? windows.getPayloadHi() - offset : Integer.MAX_VALUE);
        source.servedRows += count;
        final int first = isBackward ? size - 1 - offset : offset;
        final int step = isBackward ? -1 : 1;
        windows.addCopiedBytes(source.lateFilter.mapFilterColumns(output, source.batch, source.metadata, first, step, count,
                isWindowed && windows.isSparsePayload()));
        final PageFrameMemory memory = source.frameMemory;
        final PageFrameMemory payload = windows.getPayloadMemory();
        final boolean canUseJit = !memory.hasColumnTypeCasts() && !memory.hasColumnTops()
                && (payload == null || !payload.hasColumnTypeCasts() && !payload.hasColumnTops());
        // the kept rows of the part whose payload the packed storage holds ascend from the first in their order
        final int partFirst = isBackward ? size - windows.getPayloadHi() : windows.getPayloadLo();
        final FrameStorages.FrameStorage payloadStorage = windows.getPayloadStorage();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            final ColumnView view = output.getColumn(i);
            if (!filterColumns.contains(i)) {
                if (isWindowed) {
                    source.publish(i, windows.getPayloadHi() - windows.getPayloadLo(), view, payload, payloadStorage, payloadStorage);
                    view.mapIdentity(first - partFirst, step);
                } else {
                    source.publish(i, size, view, memory, source.storages.storage(), source.storageOwner());
                    view.mapIdentity(first, step);
                }
            }
            view.jitIneligible = !canUseJit;
        }
        final ColumnView ids = source.setRowIds(output, source.morselFrame.getRowIdOffset());
        if (ids != null) {
            // the rows of the window, as the filter columns map them
            ids.mapIndexed(output.getIntList(0));
        }
        output.setRowCount(count);
        return count;
    }

    /**
     * Whether the filter has read its last batch of the morsel, or of its window.
     */
    boolean isLastFilterInput() {
        return windows.isOpen() ? isWindowRead() : row == rowHi;
    }

    /**
     * Prepares the payload of the rows the filter keeps, {@code keptRows}. A frame decoded whole decodes it beside the
     * filter columns now. The rows a window keeps decode their payload packed, in parts its budget holds, into storage
     * of their own, as the window emits them, through a progress of their own, so each part shares the pages of the part
     * before it. The batches of a dense window read the filter columns of the window; those of a sparse window, see
     * {@link LateFilterRows#isSparseWindow}, copy the filter values of their rows, so they keep their rows and not the
     * window, whose storage the next window reuses.
     */
    void readFilterPayload(DirectLongList keptRows) {
        if (!windows.isOpen()) {
            source.frameMemory.populateRemainingColumns(source.lateFilter.columns, keptRows, false);
            return;
        }
        windows.beginPayload(keptRows.size());
    }

    /**
     * Forgets the rows of the last morsel, so that the source reads none until it claims the next.
     */
    void reset() {
        row = rowHi = 0;
    }

    /**
     * Forgets the selectivity the late filter sampled: an execution, or a rewound count, samples it anew.
     */
    void resetFilterSamples() {
        filterSelectivity.clear();
        isSamplingFilter = false;
    }

    /**
     * Samples the rows {@code selection} names of {@code input}, the batch the late filter evaluated, whether it collects
     * them or not, in a frame it samples, see {@link LateFilterSource#sampleFilterRows}.
     */
    void sampleFilterRows(BatchView input, DirectIntList selection, boolean isFailed) {
        if (isSamplingFilter) {
            filterExamined += input.getRowCount();
            filterMatched += (int) selection.size();
            // the last batch of the frame
            if (!isFailed && row == rowHi) {
                filterSelectivity.update(filterMatched, filterExamined);
            }
        }
    }

    /**
     * Begins a frame for the late filter, which samples its selectivity in a whole Parquet frame, and returns whether it
     * collects the rows it keeps of the frame, see {@link #collectsFilterFrame}.
     */
    private boolean beginFilterFrame(boolean isParquet, boolean isWhole) {
        filterExamined = filterMatched = 0;
        isSamplingFilter = isParquet && isWhole;
        final boolean isCollecting = collectsFilterFrame(isParquet, isWhole);
        source.lateFilter.beginWindow(isCollecting);
        return isCollecting;
    }

    /**
     * Whether the late filter collects the rows it keeps of a frame that {@link #beginFilterFrame} begins with the same
     * arguments: a whole Parquet frame, while the filter keeps few of the rows it sampled.
     */
    private boolean collectsFilterFrame(boolean isParquet, boolean isWhole) {
        return isParquet && isWhole && filterSelectivity.shouldUseLateMaterialization();
    }

    /**
     * Decodes the next window of the morsel into storage no batch reads: the batches of the window before it keep its
     * storage. A forward scan reads the windows of a morsel in ascending order, a backward one in descending order. A
     * filter that reads its columns first decodes those of the window, and the payload of the rows it keeps once it has
     * read them all; a scan whose window functions read its early columns first decodes those alone.
     */
    private void decodeWindow() {
        final int rows = sizeNextWindow();
        final int lo = source.scan.isBackward() ? rowHi - rows : row;
        CairoException.rethrowCleanupFailure(windows.releasePayload(null));
        final LateFilterRows filter = source.lateFilter;
        final IntHashSet columns;
        if (filter != null && filter.isCollecting) {
            filter.beginWindow(true);
            columns = filter.columns;
        } else {
            columns = source.scan.earlyColumns();
        }
        source.frameMemory = windows.decode(columns, lo, lo + rows);
    }

    private boolean isCollecting() {
        final LateFilterRows filter = source.lateFilter;
        return filter != null && filter.isCollecting;
    }

    /**
     * Whether the source has read the rows of the decoded window: the morsel's next read decodes the window after it.
     */
    private boolean isWindowRead() {
        return windows.isOpen() && (source.scan.isBackward() ? rowHi == windows.lo() : row == windows.hi());
    }

    /**
     * The rows of the window after the one the source has read: of a window that held the filter columns alone, a
     * window takes the rows its budget holds were each kept.
     */
    private int sizeNextWindow() {
        final LateFilterRows filter = source.lateFilter;
        return windows.sizeNext(rowHi - row, filter != null && filter.isCollecting ? filter.columns : null);
    }
}
