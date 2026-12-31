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
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.kernel.NativeOrderBy;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Rows;
import io.questdb.std.Unsafe;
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
    // Secondary Stage-1 dictionary filters cannot stay active in range mode when Stage 0 drops rows; listing up to this
    // percentage preserves Stage-1 proof and avoids decoding discarded Stage-1 columns and dropped Stage-0 rows.
    private static final int MAX_SECONDARY_LISTED_PERCENT = 50;
    // Minimum compressed chunk size before a late-split Stage-1 pre-scan is deferred behind Stage-0 late filtering;
    // compact dictionary chunks at or below this floor fit in a couple of OS pages even when Stage-0 compresses tightly.
    private static final long LATE_SPLIT_SECONDARY_MIN_DEFER_BYTES = 8L << 10;
    // Defer a late-split Stage-1 pre-scan behind Stage-0 late filtering when Stage-1's compressed chunks in the row
    // group exceed this multiple of Stage-0's compressed chunks (above LATE_SPLIT_SECONDARY_MIN_DEFER_BYTES).
    private static final long LATE_SPLIT_SECONDARY_COST_RATIO = 2L;
    // And when they form at most one run in so many rows: a decode of listed rows starts over at each run, in the time that
    // a decode of all rows takes for so many. Measured from scattered rows, one in 16, to half of the rows, in runs of 8.
    private static final int ROWS_PER_LISTED_RUN = 16;
    // the late filter collects the rows of a window where it kept less than one row in so many of the window before
    private static final int ROWS_PER_COLLECTED_ROW = 5;
    // the batches of the first window of an execution, which tells what the late filter keeps
    private static final int SAMPLE_BATCHES = 4;
    // Selective two-phase window size (32,768 rows) on native mapped frames for sparse varlen .d pread coalescing.
    private static final int NATIVE_LATE_WINDOW_BATCHES = 16;
    // Number of dense morsels on the same native partition skipped before re-probing selectivity.
    private static final int NATIVE_DENSE_REPROBE_MORSELS = 8;
    // Minimum available per-query memory required before arming native sparse pread collection.
    private static final long NATIVE_LATE_MIN_AVAILABLE_BYTES = 512L << 10;
    // Sink-pushed prefilter switches to single-phase full decode once the smoothed hit rate stays at or above this threshold.
    private static final double PREFILTER_FRACTION_LIMIT = 0.25;
    // Dynamic Top-K bar prefilter tolerates a higher hit rate when skipping wide variable-size payload columns (e.g. URL).
    private static final double TOPK_VAR_SIZE_FRACTION_LIMIT = 0.50;
    private static final double PREFILTER_FRACTION_WEIGHT = 0.3;
    private static final int PREFILTER_MIN_DENSE_WINDOWS = 2;
    // Window size for SIMD ScanPrefilter over native mapped frames: large enough to amortize JNI and skip full
    // payload pages on zero-hit windows while keeping sparse row-index scratch tiny.
    private static final int NATIVE_PREFILTER_WINDOW_ROWS = BatchRuntime.LONG_BATCH_ROW_COUNT;
    private static final int PREFILTER_NONE = 0;
    private static final int PREFILTER_EMIT_SPARSE = 1;
    private static final int PREFILTER_EMIT_FULL = 2;
    private static final int PREFILTER_EMIT_NATIVE_SPARSE = 3;
    private static final int PREFILTER_EMIT_NATIVE_FULL = 4;
    // reusable set holding earlyColumns \ filterColumns for two-phase late filtering when earlyColumns != null
    private final IntHashSet filterPayloadColumns = new IntHashSet();
    // reusable set holding decidedEarlyColumns intersect consumedColumns when dictionaries decide the filter
    private final IntHashSet decidedColumns = new IntHashSet();
    // reusable set holding decoded columns after excluding partial-proof discarded columns
    private final IntHashSet partialDecodedColumns = new IntHashSet();
    // reusable set holding secondary consumed columns unioned with Stage-0 columns when Stage 0 is undecided
    private final IntHashSet secondaryConsumedScratch = new IntHashSet();
    // reusable set holding union of primary and secondary dictionary filter columns for page-byte probing
    private final IntHashSet dictProbeColumns = new IntHashSet();
    // the frame rows the dictionaries left, in scan order, while isListed
    private final DirectIntList listedRows = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
    // single-column prefilter key column and remaining payload columns for two-phase Parquet prefilter decoding
    private final IntHashSet prefilterColumns = new IntHashSet();
    private final IntHashSet prefilterPayloadColumns = new IntHashSet();
    // window-relative surviving offsets produced by ScanPrefilter.scan (allocated with OUTPUT_SLACK_INTS padding)
    private final DirectIntList prefilterRows = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
    // frame-relative surviving row offsets passed to Parquet filtered payload decoding
    private final DirectLongList prefilterKeptLongs = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT, true);
    // 1-long scratch holding the current atomic primary-key Top-K bar word
    private final DirectLongList topKBarScratch = new DirectLongList(0, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
    // reusable set holding aux-only Stage-0 VARCHAR filter columns consumed as full text downstream
    private final IntHashSet nativeLateSkipFilterCols = new IntHashSet();
    private @Nullable ScanPrefilter activePrefilter;
    private double activePrefilterFractionLimit = PREFILTER_FRACTION_LIMIT;
    private long activeTopKBarWord;
    private long denseTopKBarWord;
    // the rows the late filter examined and kept of the window it samples, or of the frame that decodes whole
    private int filterExamined;
    private int filterMatched;
    private boolean hasDenseTopKBar;
    private boolean isActiveTopKPrefilter;
    // whether the late filter has sampled a window of the execution
    private boolean isFilterSampled;
    // whether it kept few of the rows of the last window it sampled, or has sampled none
    private boolean isFilterSelective = true;
    // whether the dictionaries decided the whole filter and downstream consumes zero columns and zero row ids
    private boolean isDecidedCount;
    // whether the last batch returned by next() came from a prefilter window (skip lateFilter selectivity sampling)
    private boolean isLastBatchPrefiltered;
    // whether the previous late-filtered frame was Parquet (reset selectivity sample on format switches)
    private boolean isLastFilterFrameDecoded;
    // whether the last decoded window in windows held only prefilterColumns
    private boolean isLastWindowPrefilter;
    // whether activePrefilter's payload column set was initialized for a decoded (Parquet) morsel
    private boolean isLastPrefilterDecoded;
    // whether the source reads the listed rows of the morsel, which row and rowHi then are places of
    private boolean isListed;
    // whether the current native mapped morsel is eligible for two-phase sparse varlen .d pread
    private boolean isNativeLateActive;
    // whether a native two-phase late window [nativeWinLo, nativeWinHi) is currently open
    private boolean isNativeWinOpen;
    // whether high prefilter hit rate or column mismatch fell back to single-phase all-column decoding
    private boolean isPrefilterDense;
    // whether the late filter samples the windows of the frame: those of a whole Parquet frame
    private boolean isSamplingFilter;
    // whether the primary dictionary filter has completed for the current morsel (resumable across explicit-IO waits)
    private boolean isPrimaryTested;
    // whether the dictionaries of the claimed morsel had their say
    private boolean isTested;
    // whether Top-K bar prefiltering reported UNSUPPORTED on the bound key column for this execution
    private boolean isTopKPrefilterUnsupported;
    private int nativeDenseMorselsLeft;
    private int nativeLastPartition = -1;
    private @Nullable NativeSparsePayload nativeSparsePayload;
    private int nativeWinHi;
    private int nativeWinLo;
    private int prefilterCol = -1;
    private int prefilterEmitted;
    private double prefilterHitFraction = -1.0;
    private int prefilterMatchedCount;
    private int prefilterState = PREFILTER_NONE;
    private int prefilterWindowHi;
    private int prefilterWindowLo;
    private int prefilterWindows;
    private int row;
    private int rowHi;

    RangeSelection(MorselSource source) {
        super(source);
    }

    @Override
    boolean isHeld() {
        return source.isDecoded || isNativeWinOpen || (nativeSparsePayload != null && nativeSparsePayload.hasCurrent());
    }

    @Override
    boolean isWindowable() {
        return true;
    }

    @Override
    @Nullable BatchView next() {
        while (true) {
            if (prefilterState != PREFILTER_NONE) {
                final BatchView prefiltered = emitPrefilterBatch();
                if (prefiltered != null) {
                    return prefiltered;
                }
            }
            if (row == rowHi) {
                return null;
            }
            if (isDecidedCount) {
                final MorselSource source = this.source;
                final boolean isLong = source.hasLongBatches && source.batchRows == source.batchRowCount;
                final int batchRows = isLong ? BatchRuntime.LONG_BATCH_ROW_COUNT : source.batchRows;
                final int rowCount = Math.min(batchRows, rowHi - row);
                source.publishAbsent(rowCount);
                if (source.dictionaries != null && source.dictionaries.isApplied()) {
                    source.dictionaries.setKeptBatch();
                }
                if (source.secondaryDictionaries != null && source.secondaryDictionaries.isApplied()) {
                    source.secondaryDictionaries.setKeptBatch();
                }
                row += rowCount;
                return source.batch;
            }
            if (isWindowRead()) {
                if (canUsePrefilter()) {
                    if (!decodePrefilterWindow()) {
                        source.checkCircuitBreaker();
                        continue;
                    }
                    continue;
                }
                decodeWindow();
            } else if (!source.isDecoded && canUsePrefilter()) {
                if (scanNativePrefilterWindow()) {
                    continue;
                }
            } else if (isNativeWindowRead()) {
                if (source.lateFilter != null && isNativeLateActive && isFilterSelective) {
                    openNextNativeLateWindow();
                } else {
                    closeNativeLateWindow();
                }
            }
            final MorselSource source = this.source;
            final boolean isBackward = isReadFromEnd();
            final boolean isWindowed = windows.isOpen();
            final boolean isNativeWin = isNativeWinOpen;
            // the filter of decoded rows collects or tests the rows of each batch by itself;
            // respect a narrowed batchRows when a downstream stage demanded fewer rows (e.g. LIMIT with observed tests)
            final boolean isLong = source.hasLongBatches && source.batchRows == source.batchRowCount
                    && !isNativeWin
                    && (!source.isDecoded || source.lateFilter == null && source.dictionaries == null && source.secondaryDictionaries == null);
            final int batchRows = isLong ? BatchRuntime.LONG_BATCH_ROW_COUNT : source.batchRows;
            final int remainingInWindow = isWindowed
                    ? (isBackward ? rowHi - windows.lo() : windows.hi() - row)
                    : isNativeWin
                      ? (isBackward ? rowHi - nativeWinLo : nativeWinHi - row)
                      : rowHi - row;
            final int rowCount = Math.min(batchRows, remainingInWindow);
            final boolean isPredicateOnly = isCollecting();
            final IntHashSet columns = isPredicateOnly ? source.lateFilter.columns : decodedColumns();
            if (isListed) {
                // the rows of a window ascend whatever the order of the list
                final int lo = windows.lo();
                final int windowRows = windows.hi() - lo;
                final boolean isDescending = source.scan.isBackward();
                source.publishPacked(isDescending ? windowRows - 1 - (row - lo) : row - lo, isDescending ? -1 : 1,
                        source.storages.storage().rows.getAddress() + (long) (row - lo) * Integer.BYTES, rowCount, windowRows, null, columns);
                if (source.dictionaries != null && source.dictionaries.isApplied()) {
                    source.dictionaries.setKeptBatch();
                }
                if (source.secondaryDictionaries != null && source.secondaryDictionaries.isApplied()) {
                    source.secondaryDictionaries.setKeptBatch();
                }
            } else {
                final int first = isBackward ? rowHi - 1 : row;
                source.publishRange(first, isBackward ? -1 : 1, rowCount, isWindowed ? windows.hi() : source.claimedRowHi, columns, isPredicateOnly);
                if (source.dictionaries != null && source.dictionaries.isApplied()) {
                    source.dictionaries.setRangeBatch(first - source.claimedRowLo, isBackward);
                }
                if (source.secondaryDictionaries != null && source.secondaryDictionaries.isApplied()) {
                    source.secondaryDictionaries.setRangeBatch(first - source.claimedRowLo, isBackward);
                }
            }
            if (isBackward) {
                rowHi -= rowCount;
            } else {
                row += rowCount;
            }
            return source.batch;
        }
    }

    @Override
    void open() {
        final MorselSource source = this.source;
        prefilterState = PREFILTER_NONE;
        prefilterEmitted = 0;
        isNativeLateActive = false;
        isNativeWinOpen = false;
        nativeWinLo = nativeWinHi = 0;
        testDictionaries();
        final LateFilterRows filter = source.lateFilter;
        if (isDecidedCount) {
            filterExamined = filterMatched = 0;
            isSamplingFilter = false;
            if (filter != null) {
                filter.beginWindow(false, 0);
            }
            source.frameMemory = null;
            return;
        }
        if (source.isWindowedMorsel()) {
            if (!isLastFilterFrameDecoded) {
                isLastFilterFrameDecoded = true;
                resetFilterSamples();
            }
            windows.beginProgress(source.scan.isBackward());
            if (filter != null) {
                beginFilterFrame(true, source.isWholeFrame());
            }
            // the first read decodes the first window, at the end of the morsel the scan reads first
            windows.begin(isReadFromEnd() ? rowHi : row);
            source.frameMemory = null;
            return;
        }
        if (source.isDecoded && canUsePrefilter() && row < rowHi && tryOpenNonWindowedPrefilter()) {
            return;
        }
        isLastBatchPrefiltered = false;
        if (source.isDecoded) {
            if (!isLastFilterFrameDecoded) {
                isLastFilterFrameDecoded = true;
                resetFilterSamples();
            }
            final IntHashSet columns = filter != null && beginFilterFrame(true, source.isWholeFrame()) ? filter.columns
                    : source.decodedColumns();
            if (columns != null) {
                source.frameMemory = source.decodeNonWindowed(columns, 0, Integer.MAX_VALUE);
            } else {
                source.frameMemory = source.decodeNonWindowed(null, row, rowHi);
            }
            return;
        }
        source.frameMemory = source.morselFrame;
        if (filter != null) {
            if (isLastFilterFrameDecoded) {
                isLastFilterFrameDecoded = false;
                resetFilterSamples();
            }
            initNativeLateFrame();
        }
    }

    @Override
    long pendingDictionaryPageBytes() {
        if (isTested) {
            return 0;
        }
        final MorselSource source = this.source;
        final DictionaryConjuncts primary = source.dictionaries;
        final DictionaryConjuncts rawSecondary = source.secondaryDictionaries;
        if ((primary == null && rawSecondary == null) || !source.isWindowedMorsel()
                || (!isPrimaryTested && canUseTopKPrefilter())) {
            return 0;
        }
        final DictionaryConjuncts secondary = rawSecondary != null
                && (!isPrimaryTested || primary == null || !primary.isApplied())
                && isLateSplitSecondaryExpensive(rawSecondary)
                ? null
                : rawSecondary;
        if (primary == null && secondary == null) {
            return 0;
        }
        final int lo = source.claimedRowLo;
        final int hi = Math.min(lo + 1, source.claimedRowHi);
        if (lo >= hi) {
            return 0;
        }
        final @Nullable IntHashSet filterColumns;
        if (primary != null && secondary != null) {
            final @Nullable IntHashSet primaryCols = primary.getFilterColumns();
            final @Nullable IntHashSet secondaryCols = secondary.getFilterColumns();
            if (primaryCols == null || secondaryCols == null) {
                filterColumns = null;
            } else {
                dictProbeColumns.clear();
                dictProbeColumns.addAll(primaryCols);
                dictProbeColumns.addAll(secondaryCols);
                filterColumns = dictProbeColumns;
            }
        } else {
            filterColumns = (primary != null ? primary : secondary).getFilterColumns();
        }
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
        final boolean isPrefilter = canUsePrefilter();
        final boolean isFilterFirst = !isPrefilter && filter != null && (isFirst ? collectsFilterFrame(true, source.isWholeFrame()) : collectsNextWindow());
        if (isPrefilter) {
            ensureMmapPageIndex();
        }
        // the measure needs the headers of the pages, which come with them
        readWindow(lo, hi, isPrefilter ? prefilterColumns : isFilterFirst ? filter.columns : decodedColumns(), isPrefilter || isFilterFirst);
        if (isListed) {
            final int first = listedRows.get(lo);
            final int last = listedRows.get(hi - 1);
            lo = Math.min(first, last);
            hi = Math.max(first, last) + 1;
        }
        // a prefilter window reads and measures only the key column until Phase 1 proves rows survive
        return windows.pageBytes(isPrefilter ? prefilterColumns : isFilterFirst ? source.decodedColumns() : decodedColumns(), lo, hi);
    }

    @Override
    int pendingWindowRows() {
        if (prefilterState != PREFILTER_NONE || isDecidedCount) {
            return 0;
        }
        if (windows.isOpen()) {
            return isWindowRead() && row < rowHi ? sizeNextWindow() : 0;
        }
        testDictionaries();
        if (isDecidedCount) {
            return 0;
        }
        return capSample(isListed ? windows.rowsOf((int) listedRows.size()) : super.pendingWindowRows());
    }

    @Override
    @Nullable Throwable release(@Nullable Throwable failure) {
        reset();
        isDecidedCount = false;
        isListed = false;
        isSamplingFilter = false;
        isLastFilterFrameDecoded = false;
        nativeDenseMorselsLeft = 0;
        nativeLastPartition = -1;
        filterExamined = 0;
        filterMatched = 0;
        resetPrefilterExecution();
        if (nativeSparsePayload != null) {
            failure = nativeSparsePayload.release(failure);
        }
        listedRows.close();
        prefilterRows.close();
        prefilterKeptLongs.close();
        topKBarScratch.close();
        return failure;
    }

    /**
     * Forgets what the dictionaries told of the last morsel as the source claims the next.
     */
    void claim() {
        row = source.claimedRowLo;
        rowHi = source.claimedRowHi;
        isDecidedCount = false;
        isListed = false;
        isNativeLateActive = false;
        isNativeWinOpen = false;
        nativeWinLo = nativeWinHi = 0;
        if (nativeSparsePayload != null) {
            nativeSparsePayload.releaseCurrent();
        }
        isPrimaryTested = false;
        isTested = false;
        isLastWindowPrefilter = false;
        isLastBatchPrefiltered = false;
        resetPrefilterWindow();
        if (source.dictionaries != null) {
            source.dictionaries.forget();
        }
        if (source.secondaryDictionaries != null) {
            source.secondaryDictionaries.forget();
        }
    }

    void finishNativeLate() {
        isNativeLateActive = false;
        isNativeWinOpen = false;
        isSamplingFilter = false;
        nativeWinLo = nativeWinHi = 0;
        if (nativeSparsePayload != null) {
            nativeSparsePayload.releaseCurrent();
        }
    }

    void freeNativeSparseMemory() {
        if (nativeSparsePayload != null) {
            nativeSparsePayload.freeSpareMemory();
        }
    }

    void freeNativeSparseWarm() {
        if (nativeSparsePayload != null) {
            nativeSparsePayload.freeWarmStorages();
        }
    }

    boolean hasNativeSparseMemory() {
        return nativeSparsePayload != null && nativeSparsePayload.hasSpareMemory();
    }

    void keepNativeSparseMemory() {
        if (nativeSparsePayload != null) {
            nativeSparsePayload.keepMemory();
        }
    }

    void releaseNativeSparseMemory() {
        if (nativeSparsePayload != null) {
            nativeSparsePayload.releaseSpareMemory();
        }
    }

    /**
     * Publishes the next batch of the kept rows of the filter from {@code offset} on, in scan order, into
     * {@code output}: the filter columns its predicate batches read, and the payload, which a window decodes for the
     * part of its kept rows that the batch begins. Returns the rows published.
     */
    int emitFilterRows(BatchView output, DirectLongList keptRows, int offset) {
        if (isNativeWinOpen) {
            return emitNativeFilterRows(output, keptRows, offset);
        }
        final MorselSource source = this.source;
        final IntHashSet filterColumns = source.lateFilter.columns;
        final @Nullable IntHashSet early = source.isDecoded ? decodedColumns() : null;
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
        return windows.isOpen() ? isWindowRead() : isNativeWinOpen ? isNativeWindowRead() : row == rowHi;
    }

    /**
     * Begins an execution of the late filter, which may join a scan that has begun a frame: a filter by the keys of a
     * join build learns them as its driver reads the first rows. It then samples the rest of that frame, as the frame
     * holds many windows, and may be the only one of the driver.
     */
    void joinFilter() {
        resetFilterSamples();
        if (row < rowHi) {
            if (source.isDecoded) {
                isSamplingFilter = source.isWindowedMorsel() && source.isWholeFrame() && canCollect();
            } else if (source.frameMemory == source.morselFrame && source.lateFilter != null) {
                initNativeLateFrame();
            }
        }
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
        if (isNativeWinOpen) {
            readNativeFilterPayload(keptRows);
            return;
        }
        if (!windows.isOpen()) {
            final @Nullable IntHashSet early = source.isDecoded ? decodedColumns() : null;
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
        isLastBatchPrefiltered = false;
        isNativeLateActive = false;
        isNativeWinOpen = false;
        nativeWinLo = nativeWinHi = 0;
        if (nativeSparsePayload != null) {
            nativeSparsePayload.releaseCurrent();
        }
        resetPrefilterWindow();
    }

    /**
     * Whether the late filter samples its selectivity in the frame, see {@link LateFilterSource#isSamplingFilterRows}.
     */
    boolean isSamplingFilterRows() {
        return isSamplingFilter && !isLastBatchPrefiltered;
    }

    /**
     * Forgets what the late filter kept: an execution, or a rewound count, samples it anew.
     */
    void resetFilterSamples() {
        filterExamined = filterMatched = 0;
        isFilterSampled = false;
        isFilterSelective = true;
        isSamplingFilter = false;
        nativeDenseMorselsLeft = 0;
        nativeLastPartition = -1;
    }

    /**
     * Samples the rows {@code selection} names of {@code input}, the batch the late filter evaluated, whether it collects
     * them or not, in a frame it samples, see {@link LateFilterSource#sampleFilterRows}.
     */
    void sampleFilterRows(BatchView input, DirectIntList selection, boolean isFailed) {
        if (isSamplingFilter && !isLastBatchPrefiltered) {
            filterExamined += input.getRowCount();
            filterMatched += (int) selection.size();
            if (!isFailed) {
                endFilterSample();
            }
        }
    }

    boolean sampleAllFilterRows(BatchView input) {
        if (isSamplingFilter && !isLastBatchPrefiltered) {
            final int rowCount = input.getRowCount();
            filterExamined += rowCount;
            filterMatched += rowCount;
            endFilterSample();
        }
        return true;
    }

    void openExecution(MemoryTracker tracker) {
        listedRows.setMemoryTracker(tracker);
        prefilterRows.setMemoryTracker(tracker);
        prefilterKeptLongs.setMemoryTracker(tracker);
        topKBarScratch.setMemoryTracker(tracker);
        isLastFilterFrameDecoded = false;
        nativeDenseMorselsLeft = 0;
        nativeLastPartition = -1;
        if (nativeSparsePayload != null) {
            nativeSparsePayload.openExecution(tracker);
        }
        resetPrefilterExecution();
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
        final @Nullable IntHashSet early = source.isDecoded ? decodedColumns() : source.scan.earlyColumns();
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
     * Computes the scan columns needed when {@code dictionaries} decides its filter: the intersection of
     * {@code decidedEarlyColumns} and the filter's {@code consumedColumns}, or null when every column is needed.
     */
    private @Nullable IntHashSet decidedConsumedColumns(@Nullable DictionaryConjuncts dictionaries) {
        final @Nullable IntHashSet early = source.isDecoded ? source.scan.decidedEarlyColumns() : null;
        final @Nullable IntHashSet consumed = dictionaries != null ? dictionaries.getConsumedColumns() : null;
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
     * Computes consumed columns for Stage-1 {@code secondary} when Stage 0 is not decided: downstream consumed columns
     * unioned with Stage-0 columns so Stage 1 never discards a column Stage 0 still evaluates per row.
     */
    private @Nullable IntHashSet secondaryConsumedWithStage0(DictionaryConjuncts secondary) {
        final @Nullable IntHashSet downstream = decidedConsumedColumns(secondary);
        if (downstream == null) {
            return null;
        }
        final @Nullable IntHashSet stage0Cols = secondary.getStage0Columns();
        if (stage0Cols == null) {
            return null;
        }
        secondaryConsumedScratch.clear();
        secondaryConsumedScratch.addAll(downstream);
        secondaryConsumedScratch.addAll(stage0Cols);
        return secondaryConsumedScratch.size() < source.metadata.getColumnCount() ? secondaryConsumedScratch : null;
    }

    private @Nullable IntHashSet excludeDiscardedColumns(@Nullable IntHashSet base, long discardedMask) {
        if (discardedMask == 0) {
            return base;
        }
        partialDecodedColumns.clear();
        if (base != null) {
            for (int i = 0, n = base.size(); i < n; i++) {
                final int col = base.get(i);
                if (col >= 64 || (discardedMask & (1L << col)) == 0) {
                    partialDecodedColumns.add(col);
                }
            }
        } else {
            for (int i = 0, n = source.metadata.getColumnCount(); i < n; i++) {
                if (i >= 64 || (discardedMask & (1L << i)) == 0) {
                    partialDecodedColumns.add(i);
                }
            }
        }
        return partialDecodedColumns;
    }

    /**
     * Cuts the {@code rows} of the next window short while the late filter has sampled none: that window may read the rows
     * the wrong way, and a window can hold a whole row group. The cut leaves a batch or more, see {@link DecodeWindows#rowsOf}.
     */
    private int capSample(int rows) {
        if (source.isDecoded && source.scan.isSinkAdmitting()) {
            return Math.min(rows, source.batchRows);
        }
        final boolean isSampling = windows.isOpen() ? isSamplingFilter
                : source.lateFilter != null && source.isWholeFrame() && canCollect();
        if (isFilterSampled || !isSampling) {
            return rows;
        }
        final int sampleRows = SAMPLE_BATCHES * source.batchRowCount;
        return rowHi - row - sampleRows < source.batchRows ? rows : Math.min(rows, sampleRows);
    }

    private boolean canUsePrefilter() {
        if (isDecidedCount || isListed) {
            return false;
        }
        if (!source.isDecoded && source.frameMemory == null) {
            return false;
        }
        if (source.lateFilter == null && source.dictionaries == null && source.secondaryDictionaries == null) {
            final ScanPrefilter currentPrefilter = source.scan.getScanPrefilter();
            if (currentPrefilter != null) {
                if (isPrefilterDense && activePrefilter == currentPrefilter && isLastPrefilterDecoded == source.isDecoded) {
                    return false;
                }
                if (activePrefilter != currentPrefilter || isLastPrefilterDecoded != source.isDecoded) {
                    if (activePrefilter != null && activePrefilter != currentPrefilter) {
                        resetPrefilterExecution();
                    }
                    if (!initStaticPrefilter(currentPrefilter)) {
                        return false;
                    }
                }
                isActiveTopKPrefilter = false;
                activePrefilterFractionLimit = PREFILTER_FRACTION_LIMIT;
                return true;
            }
            if (activePrefilter != null) {
                resetPrefilterExecution();
            }
        }
        return source.isDecoded && canUseTopKPrefilter();
    }

    private boolean initStaticPrefilter(ScanPrefilter sp) {
        final int col = sp.columnIndex();
        final int colCount = source.metadata.getColumnCount();
        if (col < 0 || col >= colCount) {
            isPrefilterDense = true;
            return false;
        }
        final @Nullable IntHashSet decoded = source.isDecoded ? decodedColumns() : null;
        if (decoded != null && !decoded.contains(col)) {
            isPrefilterDense = true;
            return false;
        }
        final int colType = source.metadata.getColumnType(col);
        if (ColumnType.isVarSize(colType) || ColumnType.pow2SizeOf(colType) < 0) {
            isPrefilterDense = true;
            return false;
        }
        prefilterColumns.clear();
        prefilterColumns.add(col);
        prefilterPayloadColumns.clear();
        for (int i = 0; i < colCount; i++) {
            if (i != col && (decoded == null || decoded.contains(i))) {
                prefilterPayloadColumns.add(i);
            }
        }
        if (prefilterPayloadColumns.size() == 0) {
            isPrefilterDense = true;
            return false;
        }
        activePrefilter = sp;
        prefilterCol = col;
        isLastPrefilterDecoded = source.isDecoded;
        return true;
    }

    private boolean canUseTopKPrefilter() {
        if (isTopKPrefilterUnsupported) {
            return false;
        }
        final long orderBy = source.scan.getTopKOrderBy();
        if (orderBy == 0) {
            return false;
        }
        // Applied non-listed dictionary filters that dropped rows rely on contiguous range-batch bitmasks.
        if (source.dictionaries != null && source.dictionaries.hasDroppedRows()) {
            return false;
        }
        if (source.secondaryDictionaries != null && source.secondaryDictionaries.hasDroppedRows()) {
            return false;
        }
        final int col = source.scan.getTopKScanColumn();
        final int colCount = source.metadata.getColumnCount();
        if (col < 0 || col >= colCount) {
            isTopKPrefilterUnsupported = true;
            return false;
        }
        final int colType = source.metadata.getColumnType(col);
        if (ColumnType.isVarSize(colType) || ColumnType.pow2SizeOf(colType) < 0) {
            isTopKPrefilterUnsupported = true;
            return false;
        }
        // When lateFilter already decodes only the Top-K key column in Phase 1, do not duplicate that phase.
        final LateFilterRows filter = source.lateFilter;
        if (filter != null && filter.columns.size() == 1 && filter.columns.contains(col)) {
            return false;
        }
        final @Nullable IntHashSet decoded = decodedColumns();
        if (!AbstractTableScan.isTopKPrefilterPayloadEligible(source.metadata, col, decoded)) {
            return false;
        }
        boolean hasVarSizePayload = false;
        for (int i = 0; i < colCount; i++) {
            if (i != col && (decoded == null || decoded.contains(i))
                    && ColumnType.isVarSize(source.metadata.getColumnType(i))) {
                hasVarSizePayload = true;
                break;
            }
        }
        try {
            if (topKBarScratch.getCapacity() < 1) {
                topKBarScratch.setCapacity(1);
            }
        } catch (CairoException e) {
            if (e.isOutOfMemory()) {
                return false;
            }
            throw e;
        }
        final long scratchAddr = topKBarScratch.getAddress();
        if (!NativeOrderBy.activeBar(orderBy, scratchAddr)) {
            return false;
        }
        final long barWord = Unsafe.getLong(scratchAddr);
        if (hasDenseTopKBar) {
            if (barWord == denseTopKBarWord) {
                return false;
            }
            // Bar tightened further since dense backoff: reset EMA and re-engage automatically.
            hasDenseTopKBar = false;
            prefilterWindows = 0;
            prefilterHitFraction = -1.0;
        }
        prefilterColumns.clear();
        prefilterColumns.add(col);
        prefilterPayloadColumns.clear();
        for (int i = 0; i < colCount; i++) {
            if (i != col && (decoded == null || decoded.contains(i))) {
                prefilterPayloadColumns.add(i);
            }
        }
        prefilterCol = col;
        isActiveTopKPrefilter = true;
        activeTopKBarWord = barWord;
        activePrefilterFractionLimit = hasVarSizePayload ? TOPK_VAR_SIZE_FRACTION_LIMIT : PREFILTER_FRACTION_LIMIT;
        return true;
    }

    private void ensureMmapPageIndex() {
        if (source.chunks == null && source.morselFrame.getParquetDecoder() instanceof ParquetPartitionDecoder pd) {
            pd.ensureMmapPageIndex();
        }
    }

    private boolean tryOpenNonWindowedPrefilter() {
        ensureMmapPageIndex();
        source.frameMemory = source.decodeNonWindowed(prefilterColumns, row, rowHi);
        final int windowRows = rowHi - row;
        final int matched = scanPrefilterWindow(row, rowHi);
        if (matched == 0) {
            updatePrefilterFraction(0.0);
            if (source.lateFilter != null) {
                source.lateFilter.beginWindow(false, 0);
            }
            row = rowHi;
            return true;
        }
        if (matched == NativeOrderBy.BAR_PREFILTER_INACTIVE) {
            return false;
        }
        if (matched == ScanPrefilter.UNSUPPORTED) {
            markPrefilterUnsupported();
            return false;
        }
        if (matched == ScanPrefilter.MATCH_ALL || matched == windowRows) {
            updatePrefilterFraction(1.0);
            maybeMarkPrefilterDense();
            return false;
        }
        final double frac = (double) matched / windowRows;
        updatePrefilterFraction(frac);
        if (frac >= activePrefilterFractionLimit) {
            maybeMarkPrefilterDense();
            return false;
        }
        if (source.lateFilter != null) {
            source.lateFilter.beginWindow(false, 0);
        }
        // ParquetMorselDecoder.decoded() binds rowGroupLo = frame.getParquetRowGroupLo() (not decodeLo = rgLo + row),
        // so populateIncludedColumns() expects frame-relative [row, rowHi) offsets in prefilterKeptLongs - the exact
        // same coordinate space that emitPrefilterSparseBatch() uses for keyStorage.rows and row IDs.
        fillPrefilterKeptLongs(row, matched);
        ((ParquetMorselDecoder) source.frameMemory).populateIncludedColumns(prefilterColumns, prefilterPayloadColumns, prefilterKeptLongs, false);
        source.retainDecodedPages();
        prefilterState = PREFILTER_EMIT_SPARSE;
        prefilterEmitted = 0;
        prefilterWindowLo = row;
        prefilterWindowHi = rowHi;
        return true;
    }

    /**
     * Decodes only the prefilter key column for the next window and runs the SIMD prefilter.
     * Returns {@code false} when zero rows matched so the caller skips all payload reads and decoding.
     */
    private boolean decodePrefilterWindow() {
        final int rows = sizeNextWindow();
        final boolean isBackward = isReadFromEnd();
        final int lo = isBackward ? rowHi - rows : row;
        final int hi = lo + rows;
        ensureMmapPageIndex();
        readWindow(lo, hi, prefilterColumns, true);
        CairoException.rethrowCleanupFailure(windows.releasePayload(null));
        if (source.lateFilter != null) {
            source.lateFilter.beginWindow(false, 0);
            windows.countLate();
        }
        source.frameMemory = windows.decode(prefilterColumns, lo, hi);
        isLastWindowPrefilter = true;
        final int matched = scanPrefilterWindow(lo, hi);
        if (matched == 0) {
            updatePrefilterFraction(0.0);
            if (isBackward) {
                rowHi = lo;
            } else {
                row = hi;
            }
            return false;
        }
        prefilterWindowLo = lo;
        prefilterWindowHi = hi;
        prefilterEmitted = 0;
        if (matched == NativeOrderBy.BAR_PREFILTER_INACTIVE) {
            windows.beginFullPayload();
            prefilterState = PREFILTER_EMIT_FULL;
            return true;
        }
        if (matched == ScanPrefilter.UNSUPPORTED) {
            markPrefilterUnsupported();
            windows.beginFullPayload();
            prefilterState = PREFILTER_EMIT_FULL;
            return true;
        }
        if (matched == ScanPrefilter.MATCH_ALL || matched == rows) {
            updatePrefilterFraction(1.0);
            maybeMarkPrefilterDense();
            windows.beginFullPayload();
            prefilterState = PREFILTER_EMIT_FULL;
            return true;
        }
        final double frac = (double) matched / rows;
        updatePrefilterFraction(frac);
        if (frac >= activePrefilterFractionLimit) {
            maybeMarkPrefilterDense();
            windows.beginFullPayload();
            prefilterState = PREFILTER_EMIT_FULL;
            return true;
        }
        fillPrefilterKeptLongs(lo, matched);
        windows.beginPayload(matched, rows);
        prefilterState = PREFILTER_EMIT_SPARSE;
        return true;
    }

    private void markPrefilterUnsupported() {
        if (isActiveTopKPrefilter) {
            isTopKPrefilterUnsupported = true;
        } else {
            isPrefilterDense = true;
        }
    }

    private void maybeMarkPrefilterDense() {
        if (prefilterWindows >= PREFILTER_MIN_DENSE_WINDOWS && prefilterHitFraction >= activePrefilterFractionLimit) {
            if (isActiveTopKPrefilter) {
                hasDenseTopKBar = true;
                denseTopKBarWord = activeTopKBarWord;
            } else {
                isPrefilterDense = true;
            }
        }
    }

    private int scanPrefilterWindow(int lo, int hi) {
        final PageFrameMemory memory = source.frameMemory;
        if (memory.getSourceColumnType(prefilterCol) != -1) {
            // Lazy type conversion on this frame: fall back to full payload decode for this window only.
            return ScanPrefilter.MATCH_ALL;
        }
        final int rows = hi - lo;
        final long pageAddr = memory.getPageAddress(prefilterCol);
        final boolean isAbsent = pageAddr == 0;
        final int colType = source.metadata.getColumnType(prefilterCol);
        final long dataAddr;
        final long dataSize;
        if (isAbsent) {
            dataAddr = 0L;
            dataSize = 0L;
        } else {
            final int shift = ColumnType.pow2SizeOf(colType);
            final long rowOffsetBytes = (long) lo << shift;
            dataSize = (long) rows << shift;
            if (memory.getPageSize(prefilterCol) - rowOffsetBytes < dataSize) {
                return ScanPrefilter.MATCH_ALL;
            }
            dataAddr = pageAddr + rowOffsetBytes;
            final long neededCap = (long) rows + ScanPrefilter.OUTPUT_SLACK_INTS;
            if (prefilterRows.getCapacity() < neededCap) {
                prefilterRows.setCapacity(neededCap);
            }
        }
        if (isActiveTopKPrefilter) {
            final long orderBy = source.scan.getTopKOrderBy();
            if (orderBy == 0) {
                return NativeOrderBy.BAR_PREFILTER_INACTIVE;
            }
            final int cleanColType = ColumnType.setDesignatedTimestampBit(colType, false);
            return NativeOrderBy.barPrefilterScan(
                    orderBy,
                    dataAddr,
                    dataSize,
                    cleanColType,
                    rows,
                    isAbsent,
                    isAbsent ? 0L : prefilterRows.getAddress(),
                    isAbsent ? 0L : prefilterRows.getCapacity()
            );
        }
        return activePrefilter.scan(dataAddr, dataSize, colType, rows, isAbsent, prefilterRows);
    }

    private void fillPrefilterKeptLongs(int lo, int matched) {
        prefilterKeptLongs.clear();
        prefilterKeptLongs.ensureCapacity(matched);
        for (int i = 0; i < matched; i++) {
            prefilterKeptLongs.add(lo + prefilterRows.get(i));
        }
    }

    private @Nullable BatchView emitPrefilterBatch() {
        return switch (prefilterState) {
            case PREFILTER_EMIT_SPARSE -> emitPrefilterSparseBatch();
            case PREFILTER_EMIT_FULL -> emitPrefilterFullBatch();
            case PREFILTER_EMIT_NATIVE_SPARSE -> emitPrefilterNativeSparseBatch();
            case PREFILTER_EMIT_NATIVE_FULL -> emitPrefilterNativeFullBatch();
            default -> null;
        };
    }

    /**
     * Scans only the prefilter key column of a native mapped frame window via SIMD {@link ScanPrefilter}.
     * Zero-hit windows advance immediately without touching any payload column page; sparse windows emit
     * an indexed selection over only the matching rows; dense windows fall back to contiguous range emission.
     *
     * @return {@code true} when this method advanced {@link #row}/{@link #rowHi} or armed a prefilter emission state
     * (caller should loop); {@code false} when the prefilter is unsupported and caller should fall through.
     */
    private boolean scanNativePrefilterWindow() {
        final MorselSource source = this.source;
        final boolean isBackward = isReadFromEnd();
        int maxWindowRows = source.batchRows < source.batchRowCount ? source.batchRows : NATIVE_PREFILTER_WINDOW_ROWS;
        final MemoryTracker tracker = source.tracker;
        if (tracker != null && tracker.hasLimit() && tracker.getAvailableBytes() < (1L << 20)) {
            maxWindowRows = Math.min(maxWindowRows, source.batchRows);
        }
        final int winRows = Math.min(rowHi - row, maxWindowRows);
        final int lo = isBackward ? rowHi - winRows : row;
        final int hi = lo + winRows;
        final int matched = scanPrefilterWindow(lo, hi);
        if (matched == 0) {
            updatePrefilterFraction(0.0);
            if (isBackward) {
                rowHi = lo;
            } else {
                row = hi;
            }
            source.checkCircuitBreaker();
            return true;
        }
        if (matched == ScanPrefilter.UNSUPPORTED) {
            isPrefilterDense = true;
            return false;
        }
        prefilterWindowLo = lo;
        prefilterWindowHi = hi;
        prefilterEmitted = 0;
        if (matched == ScanPrefilter.MATCH_ALL || matched == winRows) {
            updatePrefilterFraction(1.0);
            if (prefilterWindows >= PREFILTER_MIN_DENSE_WINDOWS && prefilterHitFraction >= PREFILTER_FRACTION_LIMIT) {
                isPrefilterDense = true;
            }
            prefilterState = PREFILTER_EMIT_NATIVE_FULL;
            return true;
        }
        final double frac = (double) matched / winRows;
        updatePrefilterFraction(frac);
        if (frac >= PREFILTER_FRACTION_LIMIT) {
            if (prefilterWindows >= PREFILTER_MIN_DENSE_WINDOWS && prefilterHitFraction >= PREFILTER_FRACTION_LIMIT) {
                isPrefilterDense = true;
            }
            prefilterState = PREFILTER_EMIT_NATIVE_FULL;
            return true;
        }
        source.ensureStoragesOpen();
        source.storages.ensureWritable();
        final DirectIntList idRows = source.storages.storage().rows;
        idRows.clear();
        if (idRows.getCapacity() < matched) {
            idRows.setCapacity(matched);
        }
        if (isBackward) {
            for (int j = matched - 1; j >= 0; j--) {
                idRows.add(lo + prefilterRows.get(j));
            }
        } else {
            for (int j = 0; j < matched; j++) {
                idRows.add(lo + prefilterRows.get(j));
            }
        }
        prefilterMatchedCount = matched;
        prefilterState = PREFILTER_EMIT_NATIVE_SPARSE;
        return true;
    }

    private @Nullable BatchView emitPrefilterNativeSparseBatch() {
        final MorselSource source = this.source;
        final boolean isBackward = isReadFromEnd();
        if (prefilterEmitted >= prefilterMatchedCount) {
            finishNativePrefilterWindow(isBackward);
            return null;
        }
        final int count = Math.min(prefilterMatchedCount - prefilterEmitted, source.batchRows);
        final long rowsAddr = source.storages.storage().rows.getAddress() + ((long) prefilterEmitted << 2);
        source.publishRows(rowsAddr, count, prefilterWindowHi);
        prefilterEmitted += count;
        if (prefilterEmitted == prefilterMatchedCount) {
            finishNativePrefilterWindow(isBackward);
        }
        return source.batch;
    }

    private @Nullable BatchView emitPrefilterNativeFullBatch() {
        final MorselSource source = this.source;
        final boolean isBackward = isReadFromEnd();
        final int windowRows = prefilterWindowHi - prefilterWindowLo;
        if (prefilterEmitted >= windowRows) {
            finishNativePrefilterWindow(isBackward);
            return null;
        }
        final boolean isLong = source.hasLongBatches && source.batchRows == source.batchRowCount;
        final int batchRows = isLong ? BatchRuntime.LONG_BATCH_ROW_COUNT : source.batchRows;
        final int count = Math.min(batchRows, windowRows - prefilterEmitted);
        final int first = isBackward ? prefilterWindowHi - 1 - prefilterEmitted : prefilterWindowLo + prefilterEmitted;
        source.publishRange(first, isBackward ? -1 : 1, count, source.claimedRowHi, null);
        prefilterEmitted += count;
        if (prefilterEmitted == windowRows) {
            finishNativePrefilterWindow(isBackward);
        }
        return source.batch;
    }

    private void finishNativePrefilterWindow(boolean isBackward) {
        prefilterState = PREFILTER_NONE;
        prefilterMatchedCount = 0;
        if (isBackward) {
            rowHi = prefilterWindowLo;
        } else {
            row = prefilterWindowHi;
        }
    }

    private @Nullable BatchView emitPrefilterSparseBatch() {
        final MorselSource source = this.source;
        final boolean isBackward = isReadFromEnd();
        final boolean isWindowed = windows.isOpen();
        final int size = (int) prefilterKeptLongs.size();
        if (prefilterEmitted >= size) {
            finishPrefilterWindow(isBackward);
            return null;
        }
        final FrameStorages.FrameStorage keyStorage = source.storages.storage();
        if (prefilterEmitted == 0) {
            final DirectIntList idRows = keyStorage.rows;
            idRows.clear();
            if (idRows.getCapacity() < size) {
                idRows.setCapacity(size);
            }
            for (int j = 0; j < size; j++) {
                idRows.add((int) prefilterKeptLongs.get(isBackward ? size - 1 - j : j));
            }
        }
        if (isWindowed && prefilterEmitted == windows.getPayloadHi()) {
            final boolean isLastWindow = isBackward ? prefilterWindowLo == row : prefilterWindowHi == rowHi;
            windows.decodePayload(prefilterKeptLongs, prefilterEmitted, isBackward, false, prefilterPayloadColumns, true, isLastWindow);
        }
        final int count = Math.min(Math.min(size - prefilterEmitted, source.batchRows), isWindowed ? windows.getPayloadHi() - prefilterEmitted : Integer.MAX_VALUE);
        final int first = isBackward ? size - 1 - prefilterEmitted : prefilterEmitted;
        final int step = isBackward ? -1 : 1;
        final long idRowsAddr = keyStorage.rows.getAddress() + ((long) prefilterEmitted << 2);
        final BatchView output = source.batch;
        final PageFrameMemory keyMemory = source.frameMemory;
        final PageFrameMemory payloadMemory = windows.getPayloadMemory();
        final FrameStorages.FrameStorage payloadStorage = windows.getPayloadStorage();
        final int partFirst = isBackward ? size - windows.getPayloadHi() : windows.getPayloadLo();
        final int payloadDecodedHi = isWindowed ? windows.getPayloadHi() - windows.getPayloadLo() : size;
        final BufferOwner keyOwner = source.storageOwner();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            final ColumnView view = output.getColumn(i);
            if (i == prefilterCol) {
                source.publish(i, prefilterWindowHi, view, keyMemory, keyStorage, keyOwner);
                view.mapIndexed(idRowsAddr, keyOwner);
            } else if (prefilterPayloadColumns.contains(i)) {
                if (isWindowed) {
                    source.publish(i, payloadDecodedHi, view, payloadMemory, payloadStorage, payloadStorage);
                    view.mapIdentity(first - partFirst, step);
                } else {
                    source.publish(i, payloadDecodedHi, view, keyMemory, keyStorage, keyOwner);
                    view.mapIdentity(first, step);
                }
            } else {
                view.ofAbsent();
            }
        }
        final ColumnView ids = source.setRowIds(output, source.morselFrame.getRowIdOffset());
        if (ids != null) {
            ids.mapIndexed(idRowsAddr, keyOwner);
        }
        if (source.dictionaries != null && source.dictionaries.isApplied()) {
            source.dictionaries.setKeptBatch();
        }
        if (source.secondaryDictionaries != null && source.secondaryDictionaries.isApplied()) {
            source.secondaryDictionaries.setKeptBatch();
        }
        output.setRowCount(count);
        isLastBatchPrefiltered = true;
        prefilterEmitted += count;
        if (prefilterEmitted == size) {
            finishPrefilterWindow(isBackward);
        }
        return output;
    }

    private @Nullable BatchView emitPrefilterFullBatch() {
        final MorselSource source = this.source;
        final boolean isBackward = isReadFromEnd();
        final int windowRows = prefilterWindowHi - prefilterWindowLo;
        if (prefilterEmitted >= windowRows) {
            finishPrefilterWindow(isBackward);
            return null;
        }
        if (prefilterEmitted == windows.getPayloadHi()) {
            final boolean isLastWindow = isBackward ? prefilterWindowLo == row : prefilterWindowHi == rowHi;
            windows.decodeFullPayload(prefilterWindowLo, prefilterWindowHi, prefilterEmitted, isBackward, prefilterPayloadColumns, isLastWindow);
        }
        final int count = Math.min(Math.min(windowRows - prefilterEmitted, source.batchRows), windows.getPayloadHi() - prefilterEmitted);
        final int first = isBackward ? prefilterWindowHi - 1 - prefilterEmitted : prefilterWindowLo + prefilterEmitted;
        final int step = isBackward ? -1 : 1;
        final int payloadDecodedHi = isBackward ? prefilterWindowHi - windows.getPayloadLo() : prefilterWindowLo + windows.getPayloadHi();
        final BatchView output = source.batch;
        final PageFrameMemory keyMemory = source.frameMemory;
        final FrameStorages.FrameStorage keyStorage = source.storages.storage();
        final PageFrameMemory payloadMemory = windows.getPayloadMemory();
        final FrameStorages.FrameStorage payloadStorage = windows.getPayloadStorage();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            final ColumnView view = output.getColumn(i);
            if (i == prefilterCol) {
                source.publish(i, prefilterWindowHi, view, keyMemory, keyStorage, source.storageOwner());
                view.mapIdentity(first, step);
            } else if (prefilterPayloadColumns.contains(i)) {
                source.publish(i, payloadDecodedHi, view, payloadMemory, payloadStorage, payloadStorage);
                view.mapIdentity(first, step);
            } else {
                view.ofAbsent();
            }
        }
        final ColumnView ids = source.setRowIds(output, source.morselFrame.getRowIdOffset());
        if (ids != null) {
            ids.mapIdentity(first, step);
        }
        if (source.dictionaries != null && source.dictionaries.isApplied()) {
            source.dictionaries.setKeptBatch();
        }
        if (source.secondaryDictionaries != null && source.secondaryDictionaries.isApplied()) {
            source.secondaryDictionaries.setKeptBatch();
        }
        output.setRowCount(count);
        isLastBatchPrefiltered = true;
        prefilterEmitted += count;
        if (prefilterEmitted == windowRows) {
            finishPrefilterWindow(isBackward);
        }
        return output;
    }

    private void finishPrefilterWindow(boolean isBackward) {
        prefilterState = PREFILTER_NONE;
        if (!windows.isOpen()) {
            row = rowHi;
        } else if (isBackward) {
            rowHi = prefilterWindowLo;
        } else {
            row = prefilterWindowHi;
        }
    }

    private void updatePrefilterFraction(double fraction) {
        prefilterWindows++;
        prefilterHitFraction = prefilterHitFraction < 0.0
                ? fraction
                : PREFILTER_FRACTION_WEIGHT * fraction + (1.0 - PREFILTER_FRACTION_WEIGHT) * prefilterHitFraction;
    }

    void resetPrefilterExecution() {
        activePrefilter = null;
        prefilterCol = -1;
        isActiveTopKPrefilter = false;
        isPrefilterDense = false;
        isTopKPrefilterUnsupported = false;
        hasDenseTopKBar = false;
        denseTopKBarWord = 0;
        activeTopKBarWord = 0;
        activePrefilterFractionLimit = PREFILTER_FRACTION_LIMIT;
        isLastWindowPrefilter = false;
        isLastPrefilterDecoded = false;
        isLastBatchPrefiltered = false;
        prefilterHitFraction = -1.0;
        prefilterWindows = 0;
        resetPrefilterWindow();
    }

    private void resetPrefilterWindow() {
        prefilterState = PREFILTER_NONE;
        prefilterEmitted = 0;
        prefilterMatchedCount = 0;
        prefilterWindowLo = 0;
        prefilterWindowHi = 0;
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
        final DictionaryConjuncts primary = source.dictionaries;
        final DictionaryConjuncts secondary = source.secondaryDictionaries;
        if (secondary == null) {
            if (primary != null && primary.isDecided()) {
                return decidedConsumedColumns(primary);
            }
            final long discarded = primary != null ? primary.getDiscardedColumns() : 0;
            return excludeDiscardedColumns(source.decodedColumns(), discarded);
        }
        if (primary != null && primary.isDecided()) {
            if (secondary.isDecided()) {
                return decidedConsumedColumns(secondary);
            }
            return excludeDiscardedColumns(decidedConsumedColumns(primary), secondary.getDiscardedColumns());
        }
        final long discarded = (primary != null ? primary.getDiscardedColumns() : 0) | secondary.getDiscardedColumns();
        return excludeDiscardedColumns(source.decodedColumns(), discarded);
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
        source.frameMemory = isListed
                ? windows.decodePackedColumns(listedRows, lo, lo + rows, columns, rows == rowHi - row, !isPredicateOnly)
                : windows.decode(columns, lo, lo + rows, !isPredicateOnly);
        isLastWindowPrefilter = false;
        isLastBatchPrefiltered = false;
    }

    /**
     * Ends the sample of the late filter with the last batch of a window, or of a frame that decodes whole.
     */
    private void endFilterSample() {
        if (isLastFilterInput()) {
            isFilterSampled = true;
            isFilterSelective = (long) filterMatched * ROWS_PER_COLLECTED_ROW < filterExamined;
            if (!isFilterSelective && isNativeWinOpen) {
                nativeDenseMorselsLeft = NATIVE_DENSE_REPROBE_MORSELS;
            }
            filterExamined = filterMatched = 0;
        }
    }

    private boolean canCollectNativeLate() {
        final MorselSource source = this.source;
        final LateFilterRows filter = source.lateFilter;
        if (filter == null
                || source.isDecoded
                || source.chunks != null
                || source.isWholeFrameRequired()
                || !source.isMorsel()
                || source.morselFrame.getFrameFormat() != PartitionFormat.NATIVE
                || !source.configuration.isBatchReadLateMaterializationEnabled()) {
            return false;
        }
        final MemoryTracker tracker = source.tracker;
        if (tracker != null && tracker.hasLimit() && tracker.getAvailableBytes() < NATIVE_LATE_MIN_AVAILABLE_BYTES) {
            return false;
        }
        if (!NativeSparsePayload.canOpen(source)) {
            return false;
        }
        return hasNativeVarSizePayload(filter);
    }

    private void closeNativeLateWindow() {
        isNativeLateActive = false;
        isNativeWinOpen = false;
        isSamplingFilter = false;
        nativeWinLo = nativeWinHi = 0;
        if (nativeSparsePayload != null) {
            nativeSparsePayload.releaseCurrent();
        }
        if (source.lateFilter != null) {
            source.lateFilter.beginWindow(false, 0);
        }
    }

    private int emitNativeFilterRows(BatchView output, DirectLongList keptRows, int offset) {
        final MorselSource source = this.source;
        final LateFilterRows filter = source.lateFilter;
        assert filter != null && !source.isDecoded;
        final IntHashSet filterColumns = filter.columns;
        final @Nullable IntHashSet early = source.scan.earlyColumns();
        final boolean isBackward = source.scan.isBackward();
        final int size = (int) keptRows.size();
        final int count = Math.min(size - offset, source.batchRows);
        final int first = isBackward ? size - 1 - offset : offset;
        final int step = isBackward ? -1 : 1;
        final @Nullable IntHashSet skipCols = nativeLateSkipFilterCols.size() > 0 ? nativeLateSkipFilterCols : null;
        filter.mapFilterColumns(output, source.batch, source.metadata, first, step, count, false, skipCols);
        final BatchMapping frameRows = output.getIntList(0);
        final PageFrameMemory memory = source.morselFrame;
        final @Nullable NativeSparsePayload sparse = nativeSparsePayload;
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            final boolean isPayload = !filterColumns.contains(i) || (skipCols != null && skipCols.contains(i));
            if (!isPayload) {
                continue;
            }
            final ColumnView view = output.getColumn(i);
            if ((early != null && !early.contains(i)) || !filter.isConsumed(i)) {
                MorselReaderBase.clearAbsentView(view);
                continue;
            }
            if (sparse != null && sparse.publish(i, view)) {
                view.mapIdentity(first, step);
            } else {
                source.publish(i, source.claimedRowHi, view, memory, null, null);
                if (view.getLayout() == ColumnView.LAYOUT_ABSENT) {
                    view.mapIdentity(0);
                } else {
                    view.mapIndexed(frameRows);
                }
            }
        }
        final ColumnView ids = source.setRowIds(output, memory.getRowIdOffset());
        if (ids != null) {
            ids.mapIndexed(frameRows);
        }
        output.setRowCount(count);
        return count;
    }

    private boolean hasNativeVarSizePayload(LateFilterRows filter) {
        final MorselSource source = this.source;
        final IntHashSet filterCols = filter.columns;
        final @Nullable IntHashSet early = source.scan.earlyColumns();
        final @Nullable IntHashSet scanAuxOnly = source.scan.auxOnlyColumns();
        final MorselFrame frame = source.morselFrame;
        for (int i = 0, n = source.metadata.getColumnCount(); i < n; i++) {
            final int type = source.metadata.getColumnType(i);
            if (!ColumnType.isVarSize(type)) {
                continue;
            }
            if (early != null && !early.contains(i)) {
                continue;
            }
            if (!filter.isConsumed(i)) {
                continue;
            }
            if (scanAuxOnly != null && scanAuxOnly.contains(i)) {
                continue;
            }
            if (!filterCols.contains(i) || filter.isAuxOnly(i)) {
                if (frame.getAuxPageAddress(i) != 0
                        && frame.getPageAddress(i) != 0
                        && frame.getPageSize(i) >= NativeSparsePayload.MIN_DATA_FILE_BYTES) {
                    return true;
                }
            }
        }
        return false;
    }

    private void initNativeLateFrame() {
        final MorselSource source = this.source;
        final LateFilterRows filter = source.lateFilter;
        assert filter != null && !source.isDecoded;
        filterExamined = filterMatched = 0;
        if (row >= rowHi || !canCollectNativeLate()) {
            isNativeLateActive = false;
            isNativeWinOpen = false;
            isSamplingFilter = false;
            filter.beginWindow(false, 0);
            return;
        }
        final int partIndex = Rows.toPartitionIndex(source.morselFrame.getRowIdOffset());
        if (partIndex != nativeLastPartition) {
            nativeLastPartition = partIndex;
            nativeDenseMorselsLeft = 0;
            if (!isFilterSelective) {
                isFilterSampled = false;
                isFilterSelective = true;
            }
        }
        if (!isFilterSelective) {
            if (nativeDenseMorselsLeft > 0) {
                nativeDenseMorselsLeft--;
                isNativeLateActive = false;
                isNativeWinOpen = false;
                isSamplingFilter = false;
                filter.beginWindow(false, 0);
                return;
            }
            isFilterSampled = false;
            isFilterSelective = true;
        }
        isNativeLateActive = true;
        isSamplingFilter = true;
        final int start = isReadFromEnd() ? rowHi : row;
        nativeWinLo = start;
        nativeWinHi = start;
        isNativeWinOpen = true;
        filter.beginWindow(false, 0);
    }

    private boolean isNativeWindowRead() {
        return isNativeWinOpen && (isReadFromEnd() ? rowHi == nativeWinLo : row == nativeWinHi);
    }

    private void openNextNativeLateWindow() {
        final MorselSource source = this.source;
        final boolean isBackward = isReadFromEnd();
        final int maxWinRows;
        if (source.batchRows < source.batchRowCount) {
            maxWinRows = source.batchRows;
        } else if (source.scan.isBriefScan()) {
            maxWinRows = source.batchRowCount;
        } else if (!isFilterSampled) {
            maxWinRows = SAMPLE_BATCHES * source.batchRowCount;
        } else {
            maxWinRows = NATIVE_LATE_WINDOW_BATCHES * source.batchRowCount;
        }
        int winRows = Math.min(rowHi - row, maxWinRows);
        if (rowHi - row - winRows > 0 && rowHi - row - winRows < source.batchRows && !source.scan.isBriefScan()) {
            winRows = rowHi - row;
        }
        final int lo = isBackward ? rowHi - winRows : row;
        nativeWinLo = lo;
        nativeWinHi = lo + winRows;
        if (nativeSparsePayload != null) {
            nativeSparsePayload.releaseCurrent();
        }
        source.lateFilter.beginWindow(true, winRows);
    }

    private void readNativeFilterPayload(DirectLongList keptRows) {
        final MorselSource source = this.source;
        final LateFilterRows filter = source.lateFilter;
        assert filter != null && !source.isDecoded;
        final boolean isBackward = isReadFromEnd();
        final int examinedLo = isBackward ? rowHi : nativeWinLo;
        final int examinedHi = isBackward ? nativeWinHi : row;
        final int examinedRows = examinedHi - examinedLo;
        nativeLateSkipFilterCols.clear();
        if (filter.auxOnlyColumns != null) {
            final @Nullable IntHashSet scanAuxOnly = source.scan.auxOnlyColumns();
            for (int i = 0, n = filter.auxOnlyColumns.size(); i < n; i++) {
                final int col = filter.auxOnlyColumns.get(i);
                if (scanAuxOnly == null || !scanAuxOnly.contains(col)) {
                    nativeLateSkipFilterCols.add(col);
                }
            }
        }
        if (keptRows.size() == 0 || !LateFilterRows.isSparseWindow(keptRows.size(), examinedRows)) {
            if (nativeSparsePayload != null) {
                nativeSparsePayload.releaseCurrent();
            }
            return;
        }
        if (nativeSparsePayload == null) {
            nativeSparsePayload = new NativeSparsePayload(source.configuration, source.metadata);
        }
        nativeSparsePayload.ensureOpen(source.tracker);
        nativeSparsePayload.materialize(
                source,
                filter,
                nativeLateSkipFilterCols,
                keptRows,
                examinedLo,
                examinedHi
        );
    }

    /**
     * Whether deferring a late-split Stage-1 pre-scan behind Stage-0 late filtering saves I/O and page
     * decompression on the claimed row group, based on O(1) compressed chunk sizes in Parquet metadata.
     */
    private boolean isLateSplitSecondaryExpensive(DictionaryConjuncts secondary) {
        if (!secondary.isLateSplit() || source.lateFilter == null) {
            return false;
        }
        final long stage1Bytes = windows.compressedColumnBytes(secondary.getFilterColumns());
        if (stage1Bytes <= LATE_SPLIT_SECONDARY_MIN_DEFER_BYTES) {
            return false;
        }
        final long stage0Bytes = windows.compressedColumnBytes(source.lateFilter.columns);
        return stage0Bytes >= 0
                && stage0Bytes <= Long.MAX_VALUE / LATE_SPLIT_SECONDARY_COST_RATIO
                && stage1Bytes > stage0Bytes * LATE_SPLIT_SECONDARY_COST_RATIO;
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
        if (chunks == null || chunks.isMorselRead(isPredicateOnly, columns)) {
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
            chunks.setMorselRead(isPredicateOnly, columns);
        }
    }

    /**
     * The rows of the window after the one the source has read: of a window that held the filter columns alone, a
     * window takes the rows its budget holds were each kept, and of one without the columns that only a decided filter reads,
     * those it holds were they decoded, as the next morsel may do.
     */
    private int sizeNextWindow() {
        final @Nullable IntHashSet exclude = isCollecting()
                ? source.lateFilter.columns
                : isLastWindowPrefilter
                  ? prefilterColumns
                  : isDecided()
                    ? decodedColumns()
                    : null;
        return capSample(windows.sizeNext(rowHi - row, exclude));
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
        final DictionaryConjuncts primary = source.dictionaries;
        final DictionaryConjuncts secondary = source.secondaryDictionaries;
        if ((primary == null && secondary == null)
                || !source.isWindowedMorsel()
                || (!isPrimaryTested && canUseTopKPrefilter())) {
            isTested = true;
            return;
        }
        if (primary == null && isLateSplitSecondaryExpensive(secondary)) {
            isTested = true;
            return;
        }
        final int rowLo = source.claimedRowLo;
        final int claimHi = source.claimedRowHi;
        final int rows = claimHi - rowLo;
        windows.beginProgress(source.scan.isBackward());

        boolean isPrimaryApplied = primary != null && primary.isApplied();
        if (!isPrimaryTested) {
            if (primary != null) {
                final @Nullable IntHashSet primaryConsumed = decidedConsumedColumns(primary);
                // a wait for the pages of the dictionaries leaves the test for later
                isPrimaryApplied = windows.testDictionaries(primary, rowLo, claimHi, primaryConsumed, 0, -1, true);
            }
            isPrimaryTested = true;
        }

        if (isPrimaryApplied && primary.getKeptRowCount() == 0) {
            isTested = true;
            if (secondary != null) {
                secondary.forget();
            }
            final @Nullable IntHashSet primaryConsumed = decidedConsumedColumns(primary);
            final boolean isZeroDecidedCount = primary.isAllBindingsDecided()
                    && primaryConsumed != null
                    && primaryConsumed.size() == 0
                    && source.scan.rowIds() == TableScan.RowIds.NONE;
            if (!isZeroDecidedCount) {
                primary.countListedMorsel();
            }
            isListed = true;
            listedRows.clear();
            row = 0;
            rowHi = 0;
            return;
        }

        boolean isSecondaryApplied = false;
        // When a two-phase late-split filter deferred Stage 1 behind a cheaper Stage 0 predicate,
        // skip pre-scanning Stage 1's columns if Stage 0 did not narrow rows via dictionary filtering
        // and Stage 1's compressed chunks are materially wider than Stage 0's (e.g., DLBA/PLAIN URL vs INT).
        // Compact RLE_DICTIONARY Stage-1 chunks still run here so dictionary pruning eliminates rows early.
        if (secondary != null && (isPrimaryApplied || !isLateSplitSecondaryExpensive(secondary))) {
            final boolean isPrimaryDecided = primary != null && primary.isDecided();
            final @Nullable IntHashSet secConsumed = isPrimaryDecided
                    ? decidedConsumedColumns(secondary)
                    : secondaryConsumedWithStage0(secondary);
            final long initKeptAddr = isPrimaryApplied && primary.hasDroppedRows() ? primary.getKeptRows() : 0;
            final int initKeptCount = initKeptAddr != 0 ? primary.getKeptRowCount() : -1;
            isSecondaryApplied = windows.testDictionaries(secondary, rowLo, claimHi, secConsumed, initKeptAddr, initKeptCount, false);
        }
        isTested = true;

        if (isSecondaryApplied && secondary.getKeptRowCount() == 0) {
            secondary.commitMetrics();
            if (isPrimaryApplied) {
                primary.setKeptBatch();
            }
            final @Nullable IntHashSet secConsumed = decidedConsumedColumns(secondary);
            final boolean isZeroDecidedCount = (primary == null || primary.isAllBindingsDecided())
                    && secondary.isAllBindingsDecided()
                    && secConsumed != null
                    && secConsumed.size() == 0
                    && source.scan.rowIds() == TableScan.RowIds.NONE;
            if (!isZeroDecidedCount) {
                secondary.countListedMorsel();
            }
            isListed = true;
            listedRows.clear();
            row = 0;
            rowHi = 0;
            return;
        }

        final boolean isAllDecided = secondary == null
                ? (isPrimaryApplied && primary.isAllBindingsDecided())
                : (isPrimaryApplied && primary.isAllBindingsDecided() && isSecondaryApplied && secondary.isAllBindingsDecided());
        final @Nullable IntHashSet finalConsumed = secondary != null
                ? decidedConsumedColumns(secondary)
                : decidedConsumedColumns(primary);
        if (isAllDecided
                && finalConsumed != null
                && finalConsumed.size() == 0
                && source.scan.rowIds() == TableScan.RowIds.NONE) {
            if (isSecondaryApplied) {
                secondary.commitMetrics();
            }
            isDecidedCount = true;
            row = 0;
            rowHi = isSecondaryApplied ? secondary.getKeptRowCount() : primary.getKeptRowCount();
            return;
        }

        final DictionaryConjuncts keeper = isSecondaryApplied && secondary.hasDroppedRows()
                ? secondary
                : (isPrimaryApplied && primary.hasDroppedRows() ? primary : null);
        final boolean isStage0PassThrough = isPrimaryApplied && primary.isDecided() && !primary.hasDroppedRows();
        final boolean isSecondaryOnlyListed = keeper != null
                && keeper == secondary
                && !isStage0PassThrough
                && keeper.getKeptRowCount() * 100L <= rows * (long) MAX_SECONDARY_LISTED_PERCENT;
        if (keeper != null
                && keeper.getKeptRowCount() * 100L <= rows * (long) MAX_LISTED_PERCENT
                && (keeper.getKeptRunCount() * (long) ROWS_PER_LISTED_RUN <= rows || isSecondaryOnlyListed)) {
            if (isSecondaryApplied) {
                secondary.commitMetrics();
            }
            isListed = true;
            keeper.listKeptRows(listedRows, rowLo, source.scan.isBackward());
            row = 0;
            rowHi = (int) listedRows.size();
            return;
        }

        if (isSecondaryApplied && secondary.hasDroppedRows() && !isStage0PassThrough) {
            secondary.forget();
        } else if (isSecondaryApplied) {
            secondary.commitMetrics();
        }
    }
}
