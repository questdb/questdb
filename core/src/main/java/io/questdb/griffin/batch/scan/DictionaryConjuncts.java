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
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.expr.BatchPredicate;
import io.questdb.griffin.batch.expr.NativeExpression;
import io.questdb.griffin.batch.expr.NativePredicate;
import io.questdb.griffin.batch.expr.PhysicalDynamicFilter;
import io.questdb.griffin.batch.join.RuntimeFilter;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.MmapPrefetchCoordinator;
import io.questdb.cairo.sql.ParquetColumnResolver;
import io.questdb.griffin.engine.table.parquet.ParquetDecodeProgress;
import io.questdb.griffin.engine.table.parquet.ParquetDecoder;
import io.questdb.griffin.engine.table.parquet.ParquetDictionaryFilter;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.std.DirectIntList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.concurrent.atomic.AtomicLong;

/**
 * The conjuncts of the filter of one driver that the dictionaries of Parquet columns decide, see
 * {@link ParquetDictionaryFilter}. The source of the driver tests the rows of a Parquet morsel before it decodes any of
 * them, and then reads the rows that are left: those alone when that pays, and otherwise all, while it names for each
 * batch the rows of the test the batch holds. The filter evaluates for the rows that are left the conjuncts that the
 * dictionaries have not proved.
 */
public final class DictionaryConjuncts {
    private static final AtomicLong GLOBAL_MMAP_PREFETCH_CALLS = new AtomicLong();
    private static final AtomicLong GLOBAL_MMAP_PREFETCHED_RGS = new AtomicLong();
    // see #getDecodedColumns
    private final @Nullable IntHashSet consumedColumns;
    // scan columns read by Stage 0 when this filter is attached to Stage 1; null for Stage 0 or unknown
    private final @Nullable IntHashSet stage0Columns;
    // the scan columns whose Parquet dictionaries can decide a top-level conjunct, computed once from the immutable
    // expression program and used to measure dictionary bytes before testing under a memory limit
    private final IntHashSet filterColumns = new IntHashSet();
    private final boolean isLateSplit;
    private final @Nullable NativePredicate predicate;
    private final @Nullable IntHashSet rfActiveColumns;
    private final @Nullable ObjList<PhysicalDynamicFilter.Binding> rfBindings;
    private final long @Nullable [] rfBindingDictSkipped;
    private final @Nullable ObjList<RuntimeFilter> rfFilters;
    private final @Nullable IntList rfTestedBindingIndexes;
    private long droppedRowCount;
    // null until the first test of an execution
    private @Nullable ParquetDictionaryFilter filter;
    // whether the test of the morsel dropped a row
    private boolean hasDroppedRows;
    // whether the test of the morsel dropped a row or proved a conjunct
    private boolean isApplied;
    private boolean isBackward;
    private boolean isMorselDroppedCounted;
    private boolean isPrefetchColumnsValid;
    // whether the batch holds a range of the rows of the test, not those alone that it left
    private boolean isRange;
    private int lastMorselDroppedRows;
    private @Nullable PlanAnalysis metrics;
    private @Nullable DirectIntList prefetchColumns;
    private @Nullable MmapPrefetchCoordinator prefetchCoord;
    private long prefetchFileAddr;
    private long prefetchFileId;
    private long prefetchFileSize;
    private long prefetchMetaAddr;
    private long prefetchRfMask;
    private int rfActiveBindingCount;
    // the row of the test that the first row of the batch is, and the rows after it, the ones before it when backward
    private int row;
    // identity of the row group tested last; slices of the same row group share dictionary verdicts
    private @Nullable ParquetDecoder testedDecoder;
    private long testedFileAddr;
    private long testedFileId;
    private long testedMetaAddr;
    private int testedRowGroup = -1;
    private @Nullable MemoryTracker tracker;

    /**
     * The conjuncts of {@code predicate}, which the filter that owns it opens and closes. The stages after the filter read
     * the {@code consumedColumns} of the source, or every column when null.
     */
    public DictionaryConjuncts(NativePredicate predicate, @Nullable IntHashSet consumedColumns) {
        this(predicate, consumedColumns, null, false);
    }

    public DictionaryConjuncts(NativePredicate predicate, @Nullable IntHashSet consumedColumns, @Nullable IntHashSet stage0Columns) {
        this(predicate, consumedColumns, stage0Columns, false);
    }

    public DictionaryConjuncts(
            NativePredicate predicate,
            @Nullable IntHashSet consumedColumns,
            @Nullable IntHashSet stage0Columns,
            boolean isLateSplit
    ) {
        this.predicate = predicate;
        this.isLateSplit = isLateSplit;
        this.rfActiveColumns = null;
        this.rfBindings = null;
        this.rfBindingDictSkipped = null;
        this.rfFilters = null;
        this.rfTestedBindingIndexes = null;
        this.consumedColumns = consumedColumns;
        this.stage0Columns = stage0Columns;
        predicate.addTestableColumns(filterColumns);
    }

    /**
     * Standalone Parquet RLE dictionary filter for single-key dynamic runtime filters attached to a
     * {@code DynamicFilterOperator}.
     */
    public DictionaryConjuncts(
            ObjList<PhysicalDynamicFilter.Binding> rfBindings,
            ObjList<RuntimeFilter> rfFilters,
            @Nullable IntHashSet consumedColumns
    ) {
        this.predicate = null;
        this.isLateSplit = false;
        this.rfActiveColumns = new IntHashSet();
        this.rfBindings = rfBindings;
        this.rfBindingDictSkipped = new long[rfBindings.size()];
        this.rfFilters = rfFilters;
        this.rfTestedBindingIndexes = new IntList(rfBindings.size());
        this.consumedColumns = consumedColumns;
        this.stage0Columns = null;
        for (int i = 0, n = rfBindings.size(); i < n; i++) {
            final PhysicalDynamicFilter.Binding b = rfBindings.getQuick(i);
            if (b.keyColumns.size() == 1) {
                filterColumns.add(b.keyColumns.getQuick(0));
            }
        }
    }

    boolean isLateSplit() {
        return isLateSplit;
    }

    @TestOnly
    public static long getGlobalMmapPrefetchCalls() {
        return GLOBAL_MMAP_PREFETCH_CALLS.get();
    }

    @TestOnly
    public static long getGlobalMmapPrefetchedRgs() {
        return GLOBAL_MMAP_PREFETCHED_RGS.get();
    }

    @TestOnly
    public static void resetGlobalPrefetchCounters() {
        GLOBAL_MMAP_PREFETCH_CALLS.set(0);
        GLOBAL_MMAP_PREFETCHED_RGS.set(0);
    }

    /**
     * The conjuncts of {@code predicate}, which {@code program} evaluates, that the dictionaries of Parquet columns can
     * decide, in the order of the query.
     */
    public static ObjList<BoundExpression> testable(BoundExpression predicate, NativeExpression program) {
        final ObjList<BoundExpression> conjuncts = new ObjList<>();
        LogicalPlans.collectConjuncts(predicate, conjuncts);
        program.keepTestable(conjuncts);
        return conjuncts;
    }

    /**
     * Collects batch-local indices of set bits in {@code bitsAddr} over {@code batchRowCount} rows starting at
     * {@code row} (ascending when {@code !isBackward}, descending when {@code isBackward}).
     */
    public static int collectKeptBits(long bitsAddr, int row, int batchRowCount, boolean isBackward, DirectIntList out) {
        out.clear();
        if (batchRowCount <= 0) {
            return 0;
        }
        out.ensureCapacity(batchRowCount);
        final long outAddr = out.getAddress();
        int kept = 0;
        if (isBackward) {
            final int hiPos = row;
            final int loPos = row - batchRowCount + 1;
            final int hiWord = hiPos >>> 6;
            final int loWord = loPos >>> 6;
            for (int w = hiWord; w >= loWord; w--) {
                long word = Unsafe.getLong(bitsAddr + ((long) w << 3));
                if (w == hiWord) {
                    word &= -1L >>> ~hiPos;
                }
                if (w == loWord) {
                    word &= -1L << (loPos & 63);
                }
                final int base = row - (w << 6);
                while (word != 0) {
                    final int bit = 63 - Long.numberOfLeadingZeros(word);
                    Unsafe.putInt(outAddr + ((long) kept++ << 2), base - bit);
                    word ^= 1L << bit;
                }
            }
        } else {
            final int startPos = row;
            final int endPos = row + batchRowCount;
            final int startWord = startPos >>> 6;
            final int endWord = (endPos - 1) >>> 6;
            for (int w = startWord; w <= endWord; w++) {
                long word = Unsafe.getLong(bitsAddr + ((long) w << 3));
                if (w == startWord) {
                    word &= -1L << (startPos & 63);
                }
                if (w == endWord) {
                    word &= -1L >>> -endPos;
                }
                final int base = (w << 6) - row;
                while (word != 0) {
                    final int bit = Long.numberOfTrailingZeros(word);
                    Unsafe.putInt(outAddr + ((long) kept++ << 2), base + bit);
                    word &= word - 1;
                }
            }
        }
        out.setPos(kept);
        return kept;
    }

    /**
     * Collects the batch-local indices of rows that survived the dictionary filter when the reader decoded a range
     * batch instead of a listed kept-row batch.
     */
    public int collectKeptBatchRows(int batchRowCount, DirectIntList out) {
        assert isApplied && filter != null;
        if (batchRowCount <= 0) {
            out.clear();
            return 0;
        }
        final long bitsAddr = filter.getKeptRows();
        if (bitsAddr == 0 || !hasDroppedRows || !isRange) {
            out.clear();
            out.ensureCapacity(batchRowCount);
            final long outAddr = out.getAddress();
            for (int i = 0; i < batchRowCount; i++) {
                Unsafe.putInt(outAddr + ((long) i << 2), i);
            }
            out.setPos(batchRowCount);
            return batchRowCount;
        }
        return collectKeptBits(bitsAddr, row, batchRowCount, isBackward, out);
    }

    public long getDictSkippedRowCount(int bindingIndex) {
        if (rfBindingDictSkipped != null && bindingIndex >= 0 && bindingIndex < rfBindingDictSkipped.length) {
            return rfBindingDictSkipped[bindingIndex];
        }
        return 0;
    }

    /**
     * Returns whether the dynamic runtime filter binding at {@code bindingIndex} was fully proven for every surviving
     * row of the current morsel.
     */
    public boolean isRfBindingProven(int bindingIndex) {
        if (!isApplied || filter == null || rfTestedBindingIndexes == null) {
            return false;
        }
        final long proven = filter.getProvenConjuncts();
        if (proven == 0) {
            return false;
        }
        for (int i = 0, n = Math.min(rfTestedBindingIndexes.size(), 64); i < n; i++) {
            if (rfTestedBindingIndexes.getQuick(i) == bindingIndex) {
                return (proven & (1L << i)) != 0;
            }
        }
        return false;
    }

    public boolean isRangeWithDroppedRows() {
        return isApplied && isRange && hasDroppedRows;
    }

    /**
     * Forgets the test of the morsel before the source claims the next.
     */
    void forget() {
        isApplied = false;
        hasDroppedRows = false;
        isMorselDroppedCounted = false;
        lastMorselDroppedRows = 0;
        rfActiveBindingCount = 0;
    }

    /**
     * The scan columns read by stages after the filter, or null for every column.
     */
    @Nullable IntHashSet getConsumedColumns() {
        return consumedColumns;
    }

    /**
     * Scan columns read by Stage 0 when this filter runs on Stage 1, or null when Stage 0's columns are unknown.
     */
    @Nullable IntHashSet getStage0Columns() {
        return stage0Columns;
    }

    /**
     * Bitmask of scan columns (0..63) proven and discarded by the last test so decode can omit them even under
     * partial proof.
     */
    long getDiscardedColumns() {
        return isApplied && filter != null ? filter.getDiscardedColumns() : 0;
    }

    boolean hasDroppedRows() {
        return isApplied && hasDroppedRows;
    }

    /**
     * The columns that the source decodes of the rows of the morsel, or null for every column: when the test decided the
     * filter, no stage reads a column that only the filter does.
     */
    @Nullable IntHashSet getDecodedColumns() {
        return isDecided() ? consumedColumns : null;
    }

    public long getDroppedRowCount() {
        return droppedRowCount;
    }

    /**
     * The scan columns whose Parquet dictionaries can decide a conjunct of the predicate, or null when unknown.
     */
    @Nullable IntHashSet getFilterColumns() {
        return filterColumns.size() > 0 ? filterColumns : null;
    }

    /**
     * Populates {@code out} with the scan columns currently testable by this dictionary filter
     * (static predicate columns, or active single-key runtime filter columns).
     */
    boolean collectActiveFilterColumns(IntHashSet out) {
        out.clear();
        if (rfBindings == null) {
            if (filterColumns.size() == 0) {
                return false;
            }
            out.addAll(filterColumns);
            return true;
        }
        for (int i = 0, n = rfBindings.size(); i < n; i++) {
            final PhysicalDynamicFilter.Binding b = rfBindings.getQuick(i);
            final RuntimeFilter rf = rfFilters.getQuick(i);
            if (b.keyColumns.size() == 1 && rf.isActive() && rf.getNativeHandle() != 0) {
                out.add(b.keyColumns.getQuick(0));
            }
        }
        return out.size() > 0;
    }

    public int getKeptRowCount() {
        assert isApplied && filter != null;
        return filter.getKeptRowCount();
    }

    /**
     * The address of a bit for each row of the test, set for those it left, or 0 when it left every row, see
     * {@link ParquetDictionaryFilter#getKeptRows}. Valid until the next test.
     */
    public long getKeptRows() {
        return isApplied && hasDroppedRows && filter != null ? filter.getKeptRows() : 0;
    }

    /**
     * The runs of neighbouring rows that the rows the test left form.
     */
    int getKeptRunCount() {
        assert isApplied && filter != null;
        return filter.getKeptRunCount();
    }

    /**
     * Whether the filter selects the rows of the batches of the morsel through {@link #select}.
     */
    public boolean isApplied() {
        return isApplied;
    }

    /**
     * Whether the test decided the whole filter: every row that it left passes.
     */
    public boolean isDecided() {
        if (!isApplied || filter == null || !filter.isDecided()) {
            return false;
        }
        if (rfBindings != null) {
            // Every active RF binding (including any composite bindings not tested by dictionary filter) must be proven.
            return rfActiveBindingCount > 0
                    && rfActiveBindingCount <= 64
                    && rfTestedBindingIndexes.size() == rfActiveBindingCount;
        }
        return true;
    }

    /**
     * Whether the test decided the whole filter and no other binding can activate later.
     */
    boolean isAllBindingsDecided() {
        if (!isDecided()) {
            return false;
        }
        return rfBindings == null || rfTestedBindingIndexes.size() == rfBindings.size();
    }

    /**
     * Whether every row of the batch passes.
     */
    public boolean isPassing() {
        return isDecided() && !(isRange && hasDroppedRows);
    }

    /**
     * Records a morsel whose kept rows were listed (including an empty list when dictionaries eliminated every row).
     */
    void countListedMorsel() {
        if (metrics != null) {
            metrics.addMetric(PlanAnalysis.Metric.DICTIONARY_LISTED_MORSELS, 1);
        }
    }

    /**
     * Lists the frame rows that the test left, see {@link ParquetDictionaryFilter#listKeptRows}.
     */
    void listKeptRows(DirectIntList target, int rowLo, boolean isDescending) {
        assert filter != null;
        filter.listKeptRows(target, rowLo, isDescending);
        countListedMorsel();
    }

    public void open(@Nullable MemoryTracker memoryTracker, @Nullable PlanAnalysis metrics) {
        tracker = memoryTracker;
        this.metrics = metrics;
        isApplied = false;
        hasDroppedRows = false;
        isMorselDroppedCounted = false;
        lastMorselDroppedRows = 0;
        resetTestedRowGroup();
        if (filter != null) {
            filter.forgetChunks();
        }
        invalidatePrefetchCache();
        if (rfBindingDictSkipped != null) {
            for (int i = 0; i < rfBindingDictSkipped.length; i++) {
                rfBindingDictSkipped[i] = 0;
            }
        }
        droppedRowCount = 0;
    }

    public void release() {
        isApplied = false;
        resetTestedRowGroup();
        invalidatePrefetchCache();
        filter = Misc.free(filter);
        prefetchColumns = Misc.free(prefetchColumns);
        metrics = null;
        tracker = null;
    }

    /**
     * Appends the rows of {@code input}, those of the batch from row {@code from} on, that pass to {@code selected}, see
     * {@link BatchPredicate#select}.
     */
    public void select(BatchView input, int from, DirectIntList selected) {
        assert isApplied && filter != null;
        predicate.select(input, filter.getProvenConjuncts(), isRange && hasDroppedRows ? filter.getKeptRows() : 0, isBackward ? row - from : row + from,
                isBackward, selected);
    }

    /**
     * The next batch of the morsel holds rows that the test left alone.
     */
    void setKeptBatch() {
        isRange = false;
        if (!isMorselDroppedCounted && lastMorselDroppedRows > 0) {
            recordDictSkippedRows(lastMorselDroppedRows);
            isMorselDroppedCounted = true;
        }
    }

    /**
     * The next batch of the morsel holds the rows of the test from {@code row} on, or those before it when
     * {@code isBackward}.
     */
    void setRangeBatch(int row, boolean isBackward) {
        isRange = true;
        this.row = row;
        this.isBackward = isBackward;
    }

    /**
     * Tests rows {@code [rowLo, rowHi)} of {@code frame}, a Parquet frame whose columns {@code resolver} maps, through
     * {@code progress}, and returns whether that dropped a row or proved a conjunct. A test of a frame whose pages
     * {@code chunks} reads goes from one to the next: the dictionaries first, and the data pages that they leave rows in.
     * It waits for each with saved state, and the same call goes on as they are read.
     */
    boolean test(ParquetColumnResolver resolver, MorselFrame frame, int rowLo, int rowHi, ParquetDecodeProgress progress,
                 @Nullable ChunkReads chunks) {
        return test(resolver, frame, rowLo, rowHi, progress, chunks, consumedColumns, 0, -1, true);
    }

    boolean test(ParquetColumnResolver resolver, MorselFrame frame, int rowLo, int rowHi, ParquetDecodeProgress progress,
                 @Nullable ChunkReads chunks, @Nullable IntHashSet effectiveConsumedColumns) {
        return test(resolver, frame, rowLo, rowHi, progress, chunks, effectiveConsumedColumns, 0, -1, true);
    }

    boolean test(ParquetColumnResolver resolver, MorselFrame frame, int rowLo, int rowHi, ParquetDecodeProgress progress,
                 @Nullable ChunkReads chunks, @Nullable IntHashSet effectiveConsumedColumns,
                 long initialKeptAddr, int initialKeptCount, boolean isRecordingMetrics) {
        final ParquetDecoder frameDecoder = frame.getParquetDecoder();
        final long frameFileAddr = frameDecoder != null ? frameDecoder.getFileAddr() : 0;
        final long frameFileId = frameDecoder != null ? frameDecoder.getPageFrameFileId() : 0;
        final long frameMetaAddr = frameDecoder instanceof ParquetPartitionDecoder pd ? pd.getParquetMetaAddr() : 0;
        final int frameRowGroup = frame.getParquetRowGroup();
        final boolean hasFileIdentity = frameFileAddr != 0 || frameFileId != 0 || frameMetaAddr != 0;
        final boolean isSameRowGroup = testedRowGroup >= 0
                && testedRowGroup == frameRowGroup
                && testedFileAddr == frameFileAddr
                && testedFileId == frameFileId
                && testedMetaAddr == frameMetaAddr
                && (hasFileIdentity
                        ? (testedDecoder != null && frameDecoder != null && testedDecoder.getClass() == frameDecoder.getClass())
                        : testedDecoder == frameDecoder);
        if (filter == null) {
            filter = new ParquetDictionaryFilter(tracker);
        } else if (!isSameRowGroup) {
            filter.forgetChunks();
        }
        testedDecoder = frameDecoder;
        testedFileAddr = frameFileAddr;
        testedFileId = frameFileId;
        testedMetaAddr = frameMetaAddr;
        testedRowGroup = frameRowGroup;
        isMorselDroppedCounted = false;
        lastMorselDroppedRows = 0;
        hasDroppedRows = false;
        isApplied = false;
        final boolean isRfMode = rfBindings != null;
        long rfMask = 0L;
        if (isRfMode) {
            filter.clearRfFilters();
            rfTestedBindingIndexes.clear();
            int activeCount = 0;
            for (int i = 0, n = rfBindings.size(); i < n; i++) {
                final PhysicalDynamicFilter.Binding b = rfBindings.getQuick(i);
                final RuntimeFilter rf = rfFilters.getQuick(i);
                if (!rf.isActive()) {
                    continue;
                }
                activeCount++;
                if (b.keyColumns.size() == 1 && rf.getNativeHandle() != 0) {
                    final int col = b.keyColumns.getQuick(0);
                    final int colType = ColumnType.setDesignatedTimestampBit(b.keyTypes.getQuick(0), false);
                    final int probeType = ColumnType.isSymbol(colType) ? ColumnType.VARCHAR : colType;
                    filter.addRfFilter(col, probeType, rf.getNativeHandle());
                    rfTestedBindingIndexes.add(i);
                    if (i < 64) {
                        rfMask |= 1L << i;
                    }
                }
            }
            rfActiveBindingCount = activeCount;
            if (filter.getRfFilterCount() == 0) {
                hasDroppedRows = false;
                isApplied = false;
                return false;
            }
        }
        if (chunks == null) {
            prefetchMmapDictionaryColumns(resolver, frame, isRfMode, rfMask);
        }
        do {
            if (chunks != null) {
                chunks.await();
            }
            final long decompressedPages = progress.getDecompressedPageCount();
            final boolean ok = isRfMode
                    ? resolver.filterByDictionariesRf(
                    frame.getParquetDecoder(),
                    filter,
                    effectiveConsumedColumns,
                    frame.getParquetRowGroup(),
                    frame.toRowGroupRow(rowLo),
                    frame.toRowGroupRow(rowHi),
                    progress
            )
                    : predicate.filterByDictionaries(resolver, filter, effectiveConsumedColumns, frame, rowLo, rowHi, progress,
                    initialKeptAddr, initialKeptCount);
            if (!ok) {
                hasDroppedRows = false;
                isApplied = false;
                return false;
            }
            if (metrics != null) {
                final long delta = progress.getDecompressedPageCount() - decompressedPages;
                if (delta > 0) {
                    metrics.addMetric(PlanAnalysis.Metric.DICTIONARY_PAGES, delta);
                }
            }
        } while (chunks != null && chunks.readMissing());
        final int inputCount = initialKeptAddr != 0 && initialKeptCount >= 0 ? initialKeptCount : (rowHi - rowLo);
        final int kept = filter.getKeptRowCount();
        final int droppedRows = inputCount - kept;
        lastMorselDroppedRows = droppedRows;
        hasDroppedRows = droppedRows > 0;
        isApplied = hasDroppedRows || filter.getProvenConjuncts() != 0;
        if (isApplied && isRecordingMetrics) {
            commitMetrics();
        }
        return isApplied;
    }

    private void resetTestedRowGroup() {
        testedDecoder = null;
        testedFileAddr = 0;
        testedFileId = 0;
        testedMetaAddr = 0;
        testedRowGroup = -1;
    }

    /**
     * Records deferred drop/decision metrics once a test result is accepted for the current morsel.
     */
    void commitMetrics() {
        if (!isApplied || filter == null) {
            return;
        }
        final int droppedRows = lastMorselDroppedRows;
        final int kept = filter.getKeptRowCount();
        droppedRowCount += droppedRows;
        if (metrics != null && droppedRows > 0) {
            metrics.addMetric(PlanAnalysis.Metric.DICTIONARY_DROPPED_ROWS, droppedRows);
        }
        if (kept == 0 && droppedRows > 0) {
            // Entire morsel eliminated at dictionary level: execute() will not see these rows.
            recordDictSkippedRows(droppedRows);
            isMorselDroppedCounted = true;
        }
        if (isDecided() && metrics != null) {
            metrics.addMetric(PlanAnalysis.Metric.DICTIONARY_DECIDED_MORSELS, 1);
        }
    }

    private void invalidatePrefetchCache() {
        isPrefetchColumnsValid = false;
        prefetchCoord = null;
        prefetchFileAddr = 0;
        prefetchFileId = 0;
        prefetchFileSize = 0;
        prefetchMetaAddr = 0;
        prefetchRfMask = 0;
    }

    private void prefetchMmapDictionaryColumns(
            ParquetColumnResolver resolver,
            MorselFrame frame,
            boolean isRfMode,
            long rfMask
    ) {
        final ParquetDecoder decoder = frame.getParquetDecoder();
        final MmapPrefetchCoordinator coord = frame.getPrefetchCoordinator();
        if (coord == null || decoder == null || !decoder.isMmapBacked()) {
            return;
        }
        final long fileAddr = decoder.getFileAddr();
        final long fileId = decoder.getPageFrameFileId();
        final long fileSize = decoder.getFileSize();
        final long metaAddr = decoder instanceof ParquetPartitionDecoder pd ? pd.getParquetMetaAddr() : 0L;
        final boolean isRfCacheable = !isRfMode || rfBindings.size() <= 64;
        if (!isPrefetchColumnsValid
                || !isRfCacheable
                || prefetchCoord != coord
                || prefetchFileAddr != fileAddr
                || prefetchFileId != fileId
                || prefetchFileSize != fileSize
                || prefetchMetaAddr != metaAddr
                || (isRfMode && prefetchRfMask != rfMask)) {
            invalidatePrefetchCache();
            final IntHashSet targetCols;
            if (isRfMode) {
                rfActiveColumns.clear();
                for (int i = 0, n = rfTestedBindingIndexes.size(); i < n; i++) {
                    final int bindingIdx = rfTestedBindingIndexes.getQuick(i);
                    rfActiveColumns.add(rfBindings.getQuick(bindingIdx).keyColumns.getQuick(0));
                }
                targetCols = rfActiveColumns;
            } else {
                targetCols = filterColumns;
            }
            if (targetCols.size() == 0) {
                if (prefetchColumns != null) {
                    prefetchColumns.clear();
                }
                isPrefetchColumnsValid = isRfCacheable;
                prefetchCoord = coord;
                prefetchFileAddr = fileAddr;
                prefetchFileId = fileId;
                prefetchFileSize = fileSize;
                prefetchMetaAddr = metaAddr;
                prefetchRfMask = rfMask;
                return;
            }
            resolver.openParquet(decoder, targetCols);
            final int activeCount = resolver.getActiveFileColumnCount();
            if (activeCount == 0) {
                if (prefetchColumns != null) {
                    prefetchColumns.clear();
                }
                isPrefetchColumnsValid = isRfCacheable;
                prefetchCoord = coord;
                prefetchFileAddr = fileAddr;
                prefetchFileId = fileId;
                prefetchFileSize = fileSize;
                prefetchMetaAddr = metaAddr;
                prefetchRfMask = rfMask;
                return;
            }
            if (prefetchColumns == null) {
                final DirectIntList cols = new DirectIntList(Math.max(2L, (long) activeCount * 2L), MemoryTag.NATIVE_DEFAULT, true);
                cols.setMemoryTracker(tracker);
                cols.reopen();
                prefetchColumns = cols;
            }
            prefetchColumns.clear();
            final int colCount = decoder.getColumnCount();
            for (int i = 0; i < activeCount; i++) {
                final int pqCol = resolver.getActiveFileColumn(i);
                if (pqCol >= 0 && pqCol < colCount) {
                    prefetchColumns.add(pqCol);
                    prefetchColumns.add(decoder.getColumnType(pqCol));
                }
            }
            isPrefetchColumnsValid = isRfCacheable;
            prefetchCoord = coord;
            prefetchFileAddr = fileAddr;
            prefetchFileId = fileId;
            prefetchFileSize = fileSize;
            prefetchMetaAddr = metaAddr;
            prefetchRfMask = rfMask;
        }
        if (prefetchColumns != null && prefetchColumns.size() > 0) {
            GLOBAL_MMAP_PREFETCH_CALLS.incrementAndGet();
            final int prefetched = coord.prefetchForDecode(decoder, prefetchColumns, frame.getParquetRowGroup());
            if (prefetched > 0) {
                GLOBAL_MMAP_PREFETCHED_RGS.addAndGet(prefetched);
            }
        }
    }

    private void recordDictSkippedRows(int droppedRows) {
        if (rfBindingDictSkipped == null || rfTestedBindingIndexes == null) {
            return;
        }
        final long proven = filter != null ? filter.getProvenConjuncts() : 0;
        boolean hasAttributed = false;
        for (int i = 0, n = Math.min(rfTestedBindingIndexes.size(), 64); i < n; i++) {
            if ((proven & (1L << i)) != 0) {
                final int bindingIdx = rfTestedBindingIndexes.getQuick(i);
                if (bindingIdx >= 0 && bindingIdx < rfBindingDictSkipped.length) {
                    rfBindingDictSkipped[bindingIdx] += droppedRows;
                    hasAttributed = true;
                }
            }
        }
        if (!hasAttributed && rfTestedBindingIndexes.size() > 0) {
            final int bindingIdx = rfTestedBindingIndexes.getQuick(0);
            if (bindingIdx >= 0 && bindingIdx < rfBindingDictSkipped.length) {
                rfBindingDictSkipped[bindingIdx] += droppedRows;
            }
        }
    }
}
