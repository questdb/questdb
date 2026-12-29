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

import io.questdb.griffin.batch.BatchMapping;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import org.jetbrains.annotations.Nullable;

/**
 * The claimed rows of the frame, in scan order: the last first for a backward scan. A Parquet morsel decodes whole or in
 * windows, see {@link DecodeWindows}. A filter that reads its columns first, see {@link LateFilterRows}, has the frame
 * or each window decode them alone, and the payload of the rows it keeps once it has read them all: a frame decoded
 * whole decodes the payload beside the filter columns, and the rows a window keeps decode theirs packed, in parts that
 * the window budget holds. The filter reads its columns first in a window of a whole Parquet frame when it kept few of
 * the rows of the window before, and in the first one of an execution, which is short. A scan whose window functions
 * read its early columns first decodes those alone.
 * <p>
 * The dictionaries of a Parquet morsel that decodes in windows may decide conjuncts of the filter before the morsel
 * decodes any row, see {@link DictionaryConjuncts}. When they drop many rows and the others form few runs, the source
 * lists those and reads the list as it reads a range: a window decodes the next rows of the list packed, and a row of a
 * window is its place there.
 */
final class RangeSelection extends RowSelection {
    // A morsel lists the rows that the dictionaries left when they are at most so many percent of its rows: a list of more
    // takes memory and saves no time.
    private static final int MAX_LISTED_PERCENT = 75;
    // And when they form at most one run in so many rows: a decode of listed rows starts over at each run, in the time that
    // a decode of all rows takes for so many. Measured from scattered rows, one in 16, to half of the rows, in runs of 8.
    private static final int ROWS_PER_LISTED_RUN = 16;
    // the late filter collects the rows of a window where it kept less than one row in so many of the window before
    private static final int ROWS_PER_COLLECTED_ROW = 5;
    // the batches of the first window of an execution, which tells what the late filter keeps
    private static final int SAMPLE_BATCHES = 4;
    // reusable set holding earlyColumns \ filterColumns for two-phase late filtering when earlyColumns != null
    private final IntHashSet filterPayloadColumns = new IntHashSet();
    // reusable set holding decidedEarlyColumns intersect consumedColumns when dictionaries decide the filter
    private final IntHashSet decidedColumns = new IntHashSet();
    // the frame rows the dictionaries left, in scan order, while isListed
    private final DirectIntList listedRows = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
    // the rows the late filter examined and kept of the window it samples, or of the frame that decodes whole
    private int filterExamined;
    private int filterMatched;
    // whether the late filter has sampled a window of the execution
    private boolean isFilterSampled;
    // whether it kept few of the rows of the last window it sampled, or has sampled none
    private boolean isFilterSelective = true;
    // whether the source reads the listed rows of the morsel, which row and rowHi then are places of
    private boolean isListed;
    // whether the late filter samples the windows of the frame: those of a whole Parquet frame
    private boolean isSamplingFilter;
    // whether the dictionaries of the claimed morsel had their say
    private boolean isTested;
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
        final boolean isBackward = isReadFromEnd();
        final boolean isWindowed = windows.isOpen();
        // the filter of decoded rows collects or tests the rows of each batch by itself;
        // respect a narrowed batchRows when a downstream stage demanded fewer rows (e.g. LIMIT with observed tests)
        final boolean isLong = source.hasLongBatches && source.batchRows == source.batchRowCount
                && (!source.isDecoded || source.lateFilter == null && source.dictionaries == null);
        final int batchRows = isLong ? BatchRuntime.LONG_BATCH_ROW_COUNT : source.batchRows;
        final int rowCount = Math.min(batchRows, !isWindowed ? rowHi - row : isBackward ? rowHi - windows.lo() : windows.hi() - row);
        final boolean isPredicateOnly = isCollecting();
        final IntHashSet columns = isPredicateOnly ? source.lateFilter.columns : decodedColumns();
        if (isListed) {
            // the rows of a window ascend whatever the order of the list
            final int lo = windows.lo();
            final int windowRows = windows.hi() - lo;
            final boolean isDescending = source.scan.isBackward();
            source.publishPacked(isDescending ? windowRows - 1 - (row - lo) : row - lo, isDescending ? -1 : 1,
                    source.storages.storage().rows.getAddress() + (long) (row - lo) * Integer.BYTES, rowCount, windowRows, null, columns);
            source.dictionaries.setKeptBatch();
        } else {
            final int first = isBackward ? rowHi - 1 : row;
            source.publishRange(first, isBackward ? -1 : 1, rowCount, isWindowed ? windows.hi() : source.claimedRowHi, columns);
            if (source.dictionaries != null) {
                source.dictionaries.setRangeBatch(first - source.claimedRowLo, isBackward);
            }
        }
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
        testDictionaries();
        final LateFilterRows filter = source.lateFilter;
        if (source.isWindowedMorsel()) {
            windows.beginProgress(source.scan.isBackward());
            if (filter != null) {
                beginFilterFrame(true, source.isWholeFrame());
            }
            // the first read decodes the first window, at the end of the morsel the scan reads first
            windows.begin(isReadFromEnd() ? rowHi : row);
            source.frameMemory = null;
            return;
        }
        final IntHashSet columns = filter != null && beginFilterFrame(source.isDecoded, source.isWholeFrame()) ? filter.columns
                : source.decodedColumns();
        if (columns != null) {
            source.frameMemory = source.decodeNonWindowed(columns, 0, Integer.MAX_VALUE);
        } else {
            source.frameMemory = source.isDecoded ? source.decodeNonWindowed(null, row, rowHi) : source.morselFrame;
        }
    }

    @Override
    long pendingDictionaryPageBytes() {
        if (isTested) {
            return 0;
        }
        final MorselSource source = this.source;
        final DictionaryConjuncts dictionaries = source.dictionaries;
        if (dictionaries == null || !source.isWindowedMorsel()) {
            return 0;
        }
        final int lo = source.claimedRowLo;
        final int hi = Math.min(lo + 1, source.claimedRowHi);
        if (lo >= hi) {
            return 0;
        }
        final @Nullable IntHashSet filterColumns = dictionaries.getFilterColumns();
        if (filterColumns != null && filterColumns.size() == 0) {
            return 0;
        }
        windows.beginProgress(source.scan.isBackward());
        if (source.chunks != null) {
            windows.readProbe(filterColumns, lo, hi);
        }
        return windows.pageBytes(filterColumns, lo, hi);
    }

    @Override
    long pendingPageBytes(int rows) {
        final MorselSource source = this.source;
        final boolean isFirst = !windows.isOpen();
        if (isFirst) {
            // the decode of the window's columns through the progress resumes the chunks the measure begins
            windows.beginProgress(source.scan.isBackward());
        }
        int lo = isReadFromEnd() ? rowHi - rows : row;
        int hi = lo + rows;
        final LateFilterRows filter = source.lateFilter;
        final boolean isFilterFirst = filter != null && (isFirst ? collectsFilterFrame(true, source.isWholeFrame()) : collectsNextWindow());
        // the measure needs the headers of the pages, which come with them
        readWindow(lo, hi, isFilterFirst ? filter.columns : decodedColumns(), isFilterFirst);
        if (isListed) {
            final int first = listedRows.get(lo);
            final int last = listedRows.get(hi - 1);
            lo = Math.min(first, last);
            hi = Math.max(first, last) + 1;
        }
        // a window that decodes the columns of a filter first decodes the remaining early/payload columns for kept rows
        return windows.pageBytes(isFilterFirst ? source.decodedColumns() : decodedColumns(), lo, hi);
    }

    @Override
    int pendingWindowRows() {
        if (windows.isOpen()) {
            return isWindowRead() && row < rowHi ? sizeNextWindow() : 0;
        }
        testDictionaries();
        return capSample(isListed ? windows.rowsOf((int) listedRows.size()) : super.pendingWindowRows());
    }

    @Override
    @Nullable Throwable release(@Nullable Throwable failure) {
        reset();
        isListed = false;
        isSamplingFilter = false;
        filterExamined = 0;
        filterMatched = 0;
        listedRows.close();
        return failure;
    }

    /**
     * Forgets what the dictionaries told of the last morsel as the source claims the next.
     */
    void claim() {
        row = source.claimedRowLo;
        rowHi = source.claimedRowHi;
        isListed = false;
        isTested = false;
        if (source.dictionaries != null) {
            source.dictionaries.forget();
        }
    }

    /**
     * Publishes the next batch of the kept rows of the filter from {@code offset} on, in scan order, into
     * {@code output}: the filter columns its predicate batches read, and the payload, which a window decodes for the
     * part of its kept rows that the batch begins. Returns the rows published.
     */
    int emitFilterRows(BatchView output, DirectLongList keptRows, int offset) {
        final MorselSource source = this.source;
        final IntHashSet filterColumns = source.lateFilter.columns;
        final @Nullable IntHashSet early = source.isDecoded ? source.scan.earlyColumns() : null;
        final boolean isBackward = source.scan.isBackward();
        final int size = (int) keptRows.size();
        final boolean isWindowed = windows.isOpen();
        if (isWindowed && offset == windows.getPayloadHi()) {
            // the filter has read the batches of the window
            if (early != null) {
                final IntHashSet payloadCols = payloadColumns(early);
                assert payloadCols != null;
                windows.decodePayload(keptRows, offset, isBackward, isListed, payloadCols, true, row == rowHi);
            } else {
                windows.decodePayload(keptRows, offset, isBackward, isListed, filterColumns, false, row == rowHi);
            }
        }
        final int count = Math.min(Math.min(size - offset, source.batchRows), isWindowed ? windows.getPayloadHi() - offset : Integer.MAX_VALUE);
        final int first = isBackward ? size - 1 - offset : offset;
        final int step = isBackward ? -1 : 1;
        windows.addCopiedBytes(source.lateFilter.mapFilterColumns(output, source.batch, source.metadata, first, step, count,
                isWindowed && windows.isSparsePayload()));
        final PageFrameMemory memory = source.frameMemory;
        final PageFrameMemory payload = windows.getPayloadMemory();
        // the kept rows of the part whose payload the packed storage holds ascend from the first in their order
        final int partFirst = isBackward ? size - windows.getPayloadHi() : windows.getPayloadLo();
        final FrameStorages.FrameStorage payloadStorage = windows.getPayloadStorage();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            final ColumnView view = output.getColumn(i);
            if (!filterColumns.contains(i) && (early == null || early.contains(i))) {
                if (isWindowed) {
                    source.publish(i, windows.getPayloadHi() - windows.getPayloadLo(), view, payload, payloadStorage, payloadStorage);
                    view.mapIdentity(first - partFirst, step);
                } else {
                    source.publish(i, size, view, memory, source.storages.storage(), source.storageOwner());
                    view.mapIdentity(first, step);
                }
            }
        }
        source.clearUnreadColumns(output, early);
        final ColumnView ids = source.setRowIds(output, source.morselFrame.getRowIdOffset());
        if (ids != null) {
            // the rows of the window, as the filter columns map them, are frame rows unless it packs listed ones
            final BatchMapping idRows = output.getIntList(isListed ? 1 : 0);
            if (isListed) {
                idRows.clear();
                for (int i = 0; i < count; i++) {
                    idRows.add(windows.windowRow((int) keptRows.get(first + step * i), isBackward));
                }
            }
            ids.mapIndexed(idRows);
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
     * Begins an execution of the late filter, which may join a scan that has begun a frame: a filter by the keys of a
     * join build learns them as its driver reads the first rows. It then samples the rest of that frame, as the frame
     * holds many windows, and may be the only one of the driver.
     */
    void joinFilter() {
        resetFilterSamples();
        isSamplingFilter = row < rowHi && source.isWindowedMorsel() && source.isWholeFrame() && canCollect();
    }

    /**
     * Prepares the payload of the rows the filter keeps, {@code keptRows}. A frame decoded whole decodes it beside the
     * filter columns now. The rows a window keeps decode their payload packed, in parts its budget holds, into storage
     * of their own, as the window emits them, so each part shares the pages of the part before it. The batches of a dense
     * window read the filter columns of the window; those of a sparse window, see {@link LateFilterRows#isSparseWindow},
     * copy the filter values of their rows, so they keep their rows and not the window, whose storage the next window
     * reuses.
     */
    void readFilterPayload(DirectLongList keptRows) {
        if (!windows.isOpen()) {
            final @Nullable IntHashSet early = source.isDecoded ? source.scan.earlyColumns() : null;
            if (early != null && source.frameMemory instanceof ParquetMorselDecoder parquetDecoder) {
                final IntHashSet payloadCols = payloadColumns(early);
                assert payloadCols != null;
                parquetDecoder.populateIncludedColumns(source.lateFilter.columns, payloadCols, keptRows, false);
            } else {
                source.frameMemory.populateRemainingColumns(source.lateFilter.columns, keptRows, false);
            }
            source.retainDecodedPages();
            return;
        }
        final int windowRows = windows.hi() - windows.lo();
        final boolean isBackward = source.scan.isBackward();
        windows.beginPayload(keptRows.size(), isListed ? windows.windowRow(windowRows - 1, isBackward) - windows.windowRow(0, isBackward) + 1 : windowRows);
    }

    /**
     * Forgets the rows of the last morsel, so that the source reads none until it claims the next.
     */
    void reset() {
        row = rowHi = 0;
    }

    /**
     * Whether the late filter samples its selectivity in the frame, see {@link LateFilterSource#isSamplingFilterRows}.
     */
    boolean isSamplingFilterRows() {
        return isSamplingFilter;
    }

    /**
     * Forgets what the late filter kept: an execution, or a rewound count, samples it anew.
     */
    void resetFilterSamples() {
        filterExamined = filterMatched = 0;
        isFilterSampled = false;
        isFilterSelective = true;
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
            if (!isFailed) {
                endFilterSample();
            }
        }
    }

    boolean sampleAllFilterRows(BatchView input) {
        if (isSamplingFilter) {
            final int rowCount = input.getRowCount();
            filterExamined += rowCount;
            filterMatched += rowCount;
            endFilterSample();
        }
        return true;
    }

    void setMemoryTracker(MemoryTracker tracker) {
        listedRows.setMemoryTracker(tracker);
    }

    /**
     * Begins a frame for the late filter, which samples what it keeps of a whole Parquet frame, and returns whether it
     * collects the rows it keeps of the first window, or of the frame when it decodes whole, see
     * {@link #collectsFilterFrame}.
     */
    private boolean beginFilterFrame(boolean isParquet, boolean isWhole) {
        filterExamined = filterMatched = 0;
        isSamplingFilter = isParquet && isWhole && canCollect();
        final boolean isCollecting = collectsFilterFrame(isParquet, isWhole);
        source.lateFilter.beginWindow(isCollecting, rowHi - row);
        return isCollecting;
    }

    /**
     * Whether the late filter may read its columns first: a filter that the dictionaries decided reads no column,
     * and when the consumer limits the scan to {@code earlyColumns} two-phase decode applies when
     * {@code earlyColumns \ filterColumns} is worth a second pass (multiple columns, a wide/variable-size column,
     * or a variable-size filter column such as {@code VARCHAR LIKE}).
     */
    private boolean canCollect() {
        if (isDecided()) {
            return false;
        }
        final @Nullable IntHashSet early = source.scan.earlyColumns();
        if (early == null) {
            return true;
        }
        final @Nullable IntHashSet payload = payloadColumns(early);
        if (payload == null) {
            return false;
        }
        if (payload.size() > 1) {
            return true;
        }
        final int payloadType = source.metadata.getColumnType(payload.get(0));
        if (ColumnType.isVarSize(payloadType) || ColumnType.sizeOf(payloadType) > Long.BYTES) {
            return true;
        }
        final IntHashSet filterCols = source.lateFilter.columns;
        for (int i = 0, n = filterCols.size(); i < n; i++) {
            if (ColumnType.isVarSize(source.metadata.getColumnType(filterCols.get(i)))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Computes {@code early \ source.lateFilter.columns} into {@link #filterPayloadColumns}, returning it when
     * non-empty or null when every early column is already read by the filter.
     */
    private @Nullable IntHashSet payloadColumns(IntHashSet early) {
        final LateFilterRows filter = source.lateFilter;
        if (filter == null) {
            return null;
        }
        final IntHashSet filterCols = filter.columns;
        filterPayloadColumns.clear();
        for (int i = 0, n = early.size(); i < n; i++) {
            final int col = early.get(i);
            if (!filterCols.contains(col)) {
                filterPayloadColumns.add(col);
            }
        }
        return filterPayloadColumns.size() > 0 ? filterPayloadColumns : null;
    }

    /**
     * Computes the scan columns needed when dictionaries decide the filter: the intersection of
     * {@code decidedEarlyColumns} and the filter's {@code consumedColumns}, or null when every column is needed.
     */
    private @Nullable IntHashSet decidedConsumedColumns() {
        final @Nullable IntHashSet early = source.isDecoded ? source.scan.decidedEarlyColumns() : null;
        final @Nullable IntHashSet consumed = source.dictionaries != null ? source.dictionaries.getConsumedColumns() : null;
        if (early == null) {
            return consumed;
        }
        if (consumed == null) {
            return early;
        }
        decidedColumns.clear();
        for (int i = 0, n = early.size(); i < n; i++) {
            final int col = early.get(i);
            if (consumed.contains(col)) {
                decidedColumns.add(col);
            }
        }
        return decidedColumns;
    }

    /**
     * Cuts the {@code rows} of the next window short while the late filter has sampled none: that window may read the rows
     * the wrong way, and a window can hold a whole row group. The cut leaves a batch or more, see {@link DecodeWindows#rowsOf}.
     */
    private int capSample(int rows) {
        final boolean isSampling = windows.isOpen() ? isSamplingFilter
                : source.lateFilter != null && source.isWholeFrame() && canCollect();
        if (isFilterSampled || !isSampling) {
            return rows;
        }
        final int sampleRows = SAMPLE_BATCHES * source.batchRowCount;
        return rowHi - row - sampleRows < source.batchRows ? rows : Math.min(rows, sampleRows);
    }

    /**
     * Whether the late filter collects the rows it keeps as a frame begins that {@link #beginFilterFrame} begins with the
     * same arguments: a whole Parquet frame, while the filter keeps few of the rows it sampled.
     */
    private boolean collectsFilterFrame(boolean isParquet, boolean isWhole) {
        return isParquet && isWhole && canCollect() && isFilterSelective;
    }

    /**
     * Whether the late filter collects the rows it keeps of the window after the one the source has read. Each window
     * decides anew: a driver that waited for the end of a frame, let alone of several, would read most frames of a small
     * file the wrong way, and the rows that a filter keeps are often next to each other.
     */
    private boolean collectsNextWindow() {
        return isSamplingFilter && isFilterSelective;
    }

    /**
     * The columns a window decodes for the rows of the morsel that a filter does not collect, or null for every column.
     */
    private @Nullable IntHashSet decodedColumns() {
        return isDecided() ? decidedConsumedColumns() : source.decodedColumns();
    }

    /**
     * Decodes the next window of the morsel into storage no batch reads: the batches of the window before it keep its
     * storage. A forward scan reads the windows of a morsel in ascending order, a backward one in descending order. A
     * filter that reads its columns first decodes those of the window, and the payload of the rows it keeps once it has
     * read them all; a scan whose window functions read its early columns first decodes those alone. A source of explicit
     * reads waits for the pages of the window before anything changes.
     */
    private void decodeWindow() {
        final int rows = sizeNextWindow();
        final int lo = isReadFromEnd() ? rowHi - rows : row;
        final LateFilterRows filter = source.lateFilter;
        final boolean isPredicateOnly = filter != null && collectsNextWindow();
        final IntHashSet columns = isPredicateOnly ? filter.columns : decodedColumns();
        readWindow(lo, lo + rows, columns, isPredicateOnly);
        CairoException.rethrowCleanupFailure(windows.releasePayload(null));
        if (filter != null) {
            filter.beginWindow(isPredicateOnly, rows);
        }
        if (isPredicateOnly) {
            windows.countLate();
        }
        source.frameMemory = isListed ? windows.decodePackedColumns(listedRows, lo, lo + rows, columns, rows == rowHi - row)
                : windows.decode(columns, lo, lo + rows);
    }

    /**
     * Ends the sample of the late filter with the last batch of a window, or of a frame that decodes whole.
     */
    private void endFilterSample() {
        if (isLastFilterInput()) {
            isFilterSampled = true;
            isFilterSelective = (long) filterMatched * ROWS_PER_COLLECTED_ROW < filterExamined;
            filterExamined = filterMatched = 0;
        }
    }

    /**
     * Whether the late filter collects the rows it keeps of the window that the source reads.
     */
    private boolean isCollecting() {
        final LateFilterRows filter = source.lateFilter;
        return filter != null && filter.isCollecting;
    }

    /**
     * Whether the dictionaries decided the filter for the rows they left of the morsel.
     */
    private boolean isDecided() {
        return source.dictionaries != null && source.dictionaries.isDecided();
    }

    /**
     * Whether the source reads the last rows first: those of a frame, while a list has them in the order of the scan.
     */
    private boolean isReadFromEnd() {
        return !isListed && source.scan.isBackward();
    }

    /**
     * Whether the source has read the rows of the decoded window: the morsel's next read decodes the window after it.
     */
    private boolean isWindowRead() {
        return windows.isOpen() && (isReadFromEnd() ? rowHi == windows.lo() : row == windows.hi());
    }

    /**
     * Has a source of explicit reads wait for the pages of the {@code columns}, or of every column when null, that the next
     * window, {@code [lo, hi)}, decodes, or that the rest of the morsel does, see {@link ChunkReads}. {@code isPredicateOnly}
     * tells that they are those that the late filter reads first: the windows of a morsel may differ in that.
     */
    private void readWindow(int lo, int hi, @Nullable IntHashSet columns, boolean isPredicateOnly) {
        final ChunkReads chunks = source.chunks;
        if (chunks == null || chunks.isMorselRead(isPredicateOnly)) {
            return;
        }
        final boolean isMorsel = chunks.isReadingMorsel();
        if (isMorsel) {
            lo = row;
            hi = rowHi;
        }
        if (isListed) {
            windows.readPacked(listedRows, lo, hi, columns);
        } else {
            windows.read(columns, lo, hi);
        }
        if (isMorsel) {
            chunks.setMorselRead(isPredicateOnly);
        }
    }

    /**
     * The rows of the window after the one the source has read: of a window that held the filter columns alone, a
     * window takes the rows its budget holds were each kept, and of one without the columns that only a decided filter reads,
     * those it holds were they decoded, as the next morsel may do.
     */
    private int sizeNextWindow() {
        return capSample(windows.sizeNext(rowHi - row, isCollecting() ? source.lateFilter.columns : isDecided() ? decodedColumns() : null));
    }

    /**
     * Tests the rows of the claimed morsel on the dictionaries of its frame, once, before the morsel decodes any, and
     * lists the rows that are left when that pays. A scan whose window functions read its early columns first tests
     * none, and neither does a frame that decodes whole.
     */
    private void testDictionaries() {
        if (isTested) {
            return;
        }
        final MorselSource source = this.source;
        final DictionaryConjuncts dictionaries = source.dictionaries;
        if (dictionaries == null || !source.isWindowedMorsel()) {
            isTested = true;
            return;
        }
        final int rowLo = source.claimedRowLo;
        final int rows = source.claimedRowHi - rowLo;
        windows.beginProgress(source.scan.isBackward());
        // a wait for the pages of the dictionaries leaves the test for later
        final boolean isApplied = windows.testDictionaries(dictionaries, rowLo, source.claimedRowHi, decidedConsumedColumns());
        isTested = true;
        if (isApplied
                && dictionaries.getKeptRowCount() * 100L <= rows * (long) MAX_LISTED_PERCENT
                && dictionaries.getKeptRunCount() * (long) ROWS_PER_LISTED_RUN <= rows) {
            isListed = true;
            dictionaries.listKeptRows(listedRows, rowLo, source.scan.isBackward());
            row = 0;
            rowHi = (int) listedRows.size();
        }
    }
}
