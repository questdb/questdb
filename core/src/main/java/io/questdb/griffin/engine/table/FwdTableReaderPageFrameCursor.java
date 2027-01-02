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

package io.questdb.griffin.engine.table;

import io.questdb.cairo.AbstractFullPartitionFrameCursor;
import io.questdb.cairo.AbstractIntervalPartitionFrameCursor;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypeDriver;
import io.questdb.cairo.ColumnVersionReader;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.PartitionGeometry;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableReaderMetadata;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.PartitionFrame;
import io.questdb.cairo.sql.PartitionFrameCursor;
import io.questdb.cairo.sql.PartitionFrameState;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.vm.NullMemoryCMR;
import io.questdb.cairo.vm.api.MemoryR;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Rows;
import org.jetbrains.annotations.Nullable;

public class FwdTableReaderPageFrameCursor implements TablePageFrameCursor {
    private final int columnCount;
    private final IntList columnIndexes;
    private final ColumnMapping columnMapping = new ColumnMapping();
    private final LongList columnPageAddresses = new LongList();
    private final LongList columnPageTops = new LongList();
    // Reader column indexes of the non-timestamp dedup keys, and their pages for the current
    // custom-decode window as PageFrame.DEDUP_KEY_PAGE_CELLS longs per key.
    private final IntList dedupKeyColumns = new IntList();
    private final LongList dedupKeyPages = new LongList();
    private final long[] deferredColTops;
    private final IntList columnSizeShifts;
    private final ParquetFilterState filterState;
    private final TableReaderPageFrame frame = new TableReaderPageFrame();
    // the workers that the frames of a native partition are cut for
    private final int nativeFrameWorkerCount;
    private final LongList pageSizes = new LongList();
    private final int sharedQueryWorkerCount;
    private long cachedBaseRowStart;
    private int cachedRowGroupIndex;
    private long cachedRowGroupStartRow;
    private long deferredPhysicalHi;
    private long deferredPhysicalLo;
    private boolean isBatchEngine;
    private boolean isDeferNativeAddresses;
    private boolean isNativeAddressesPopulated;
    // When true, cap the leading Parquet row group's first frame to the remaining rampFirstFrameRowCount
    // prefix budget so lazy local-prefix reads do not serialize an entire large row group on one thread.
    private boolean isParquetPrefixCapped;
    // Track the lowest partition index that has not been released yet
    private int lowestOpenPartitionIndex = 0;
    private int pageFrameMaxRows;
    private int pageFrameMinRows;
    private int parquetPageIndexMinSliceRows = ParquetMetaFileReader.DEFAULT_MIN_SLICE_ROWS;
    private PartitionFrameCursor partitionFrameCursor;
    private long pendingSlicePartitionHi;
    private int pendingSliceRg = -1;
    private long pendingSliceRgEnd;
    private long pendingSliceRgStart;
    private int preparedNativeBaseWindow = -1;
    // The rows of the first frame of a ramp-up, 0 when every frame takes its regular size.
    private int rampFirstFrameRowCount;
    // The rows of the readable frames walked since the top, which size the frames of a ramp-up.
    private long rampRowCount;
    private TableReader reader;
    // Per-frame row cap: a native partition frame or a parquet row group larger than this is re-entered and
    // split into several bounded frames of at most this many rows. Zero means no cap.
    private long reenterPageFrameRowLimit;
    private ParquetPartitionDecoder reenterParquetDecoder;
    private byte reenterPartitionFormat;
    private boolean reenterPartitionFrame = false; // true when the current Partition Frame is not entirely exhausted
    private long reenterPartitionFrameState;
    private long reenterPartitionHi;
    private int reenterPartitionIndex;
    private long reenterPartitionLo;
    private long reenterPartitionTimestampHi = Long.MAX_VALUE;
    private long reenterPartitionTimestampLo = Long.MIN_VALUE;
    private long remainingRowsInInterval;
    private long timestampPageAddress;
    private long timestampPageSize;
    private long timestampPageTop;

    public FwdTableReaderPageFrameCursor(
            IntList columnIndexes,
            IntList columnSizeShifts,
            @Nullable ObjList<PushdownFilterCondition> pushdownFilterConditions,
            int sharedQueryWorkerCount
    ) {
        this(columnIndexes, columnSizeShifts, pushdownFilterConditions, sharedQueryWorkerCount, sharedQueryWorkerCount);
    }

    /**
     * As above, with the frames of a native partition cut for {@code nativeFrameWorkerCount} workers: one, when the workers
     * share the rows of a frame.
     */
    public FwdTableReaderPageFrameCursor(
            IntList columnIndexes,
            IntList columnSizeShifts,
            @Nullable ObjList<PushdownFilterCondition> pushdownFilterConditions,
            int sharedQueryWorkerCount,
            int nativeFrameWorkerCount
    ) {
        this.columnIndexes = columnIndexes;
        this.columnSizeShifts = columnSizeShifts;
        this.columnCount = columnIndexes.size();
        this.deferredColTops = new long[this.columnCount];
        this.sharedQueryWorkerCount = sharedQueryWorkerCount;
        this.nativeFrameWorkerCount = nativeFrameWorkerCount;
        this.filterState = new ParquetFilterState(pushdownFilterConditions);
    }

    @Override
    public void calculateSize(RecordCursor.Counter counter) {
        partitionFrameCursor.calculateSize(counter);
    }

    @Override
    public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, RecordCursor.Counter counter) {
        partitionFrameCursor.calculateSize(circuitBreaker, counter);
    }

    @Override
    public void close() {
        partitionFrameCursor = Misc.free(partitionFrameCursor);
        Misc.free(filterState);
        pendingSliceRg = -1;
    }

    @Override
    public ColumnMapping getColumnMapping() {
        return columnMapping;
    }

    @Override
    public LongList getIntervals() {
        return partitionFrameCursor != null ? partitionFrameCursor.getIntervals() : null;
    }

    @Override
    public long getRemainingRowsInInterval() {
        return remainingRowsInInterval;
    }

    @Override
    public int getSharedQueryWorkerCount() {
        return sharedQueryWorkerCount;
    }

    @Override
    public long getSkippedRowGroups() {
        return filterState.getSkippedRowGroups();
    }

    @Override
    public StaticSymbolTable getSymbolTable(int columnIndex) {
        return reader.getSymbolTable(columnIndexes.getQuick(columnIndex));
    }

    @Override
    public TableReader getTableReader() {
        return reader;
    }

    @Override
    public boolean hasActivePushdownFilter() {
        return filterState.hasActiveFilter();
    }

    @Override
    public boolean hasCustomFrames() {
        return reader.hasAnyDelta();
    }

    @Override
    public boolean hasInexactFrames() {
        return partitionFrameCursor.hasInexactRowCount();
    }

    @Override
    public boolean hasIntervalFilter() {
        return partitionFrameCursor != null && partitionFrameCursor.hasIntervalFilter();
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return reader.newSymbolTable(columnIndexes.getQuick(columnIndex));
    }

    @Override
    public @Nullable PageFrame next(long skipTarget) {
        while (true) {
            if (reenterPartitionFrame) {
                if (reenterParquetDecoder != null || reenterPartitionFrameState != 0) {
                    final TableReaderPageFrame result = reenterPartitionFormat == PartitionFormat.PARQUET
                            ? computeParquetFrame(reenterPartitionLo, reenterPartitionHi)
                            : computeNativeDeltaFrame(reenterPartitionLo, reenterPartitionHi);
                    if (result != null) {
                        return result;
                    }
                    continue;
                } else {
                    return computeNativeFrame(reenterPartitionLo, reenterPartitionHi, skipTarget);
                }
            }

            final boolean isPushdownActive = hasActivePushdownFilter();
            final PartitionFrame partitionFrame = isPushdownActive
                    ? partitionFrameCursor.next(skipTarget, true)
                    : partitionFrameCursor.next(skipTarget);
            if (partitionFrame != null) {
                reenterPartitionIndex = partitionFrame.getPartitionIndex();
                reenterPartitionTimestampLo = partitionFrame.getTimestampLo();
                reenterPartitionTimestampHi = partitionFrame.getTimestampHi();
                final long lo = partitionFrame.getRowLo();
                final long hi = partitionFrame.getRowHi();
                final long partitionFrameState = partitionFrame.getPartitionFrameState();
                final boolean hasCustomFrames = partitionFrameState != 0;
                final boolean isPrunedParquet = isPushdownActive && partitionFrame.getPartitionFormat() == PartitionFormat.PARQUET;

                if (hi - lo <= skipTarget && !hasCustomFrames && !isPrunedParquet) {
                    frame.partitionIndex = reenterPartitionIndex;
                    frame.partitionLo = lo;
                    frame.partitionHi = hi;
                    frame.partitionTimestampLo = reenterPartitionTimestampLo;
                    frame.partitionTimestampHi = reenterPartitionTimestampHi;
                    frame.pieceShift = 0;
                    frame.skipSkeleton = true;
                    frame.format = partitionFrame.getPartitionFormat();
                    frame.rowGroupIndex = -1;
                    frame.rowGroupLo = -1;
                    frame.rowGroupHi = -1;
                    final ParquetPartitionDecoder partitionDecoder = partitionFrame.getParquetMetaDecoder();
                    frame.parquetMetaDecoder = frame.format == PartitionFormat.PARQUET ? partitionDecoder : null;
                    frame.partitionFrameState = 0;

                    return frame;
                }
                final TableReaderPageFrame result = nextSlow(partitionFrame, lo, hi, skipTarget);
                if (result != null) {
                    return result;
                }
                continue;
            }
            return null;
        }
    }

    @Override
    public int collectPrefetchRowGroups(ParquetMetaFileReader nextMeta, boolean isBackward, int maxRgs, IntList outRgs) {
        final LongList intervals = hasIntervalFilter() ? getIntervals() : null;
        final int tsType = reader != null ? reader.getMetadata().getTimestampType() : ColumnType.UNDEFINED;
        return filterState.collectPrefetchRowGroups(nextMeta, isBackward, maxRgs, intervals, tsType, outRgs);
    }

    @Override
    public int collectPrefetchRowGroups(ParquetMetaFileReader nextMeta, boolean isBackward, int startRg, int maxRgs, IntList outRgs) {
        final LongList intervals = hasIntervalFilter() ? getIntervals() : null;
        final int tsType = reader != null ? reader.getMetadata().getTimestampType() : ColumnType.UNDEFINED;
        return filterState.collectPrefetchRowGroups(nextMeta, isBackward, startRg, maxRgs, intervals, tsType, outRgs);
    }

    @Override
    public int peekNextCandidatePartitionIndex() {
        return partitionFrameCursor != null ? partitionFrameCursor.peekNextCandidatePartitionIndex() : -1;
    }

    @Override
    public @Nullable PartitionFrameCursor getWholePartitionCursorAtBoundary() {
        return !reenterPartitionFrame && !hasActivePushdownFilter()
                && (partitionFrameCursor instanceof AbstractFullPartitionFrameCursor
                || partitionFrameCursor instanceof AbstractIntervalPartitionFrameCursor)
                ? partitionFrameCursor : null;
    }

    @Override
    public void ensureNativeColumnAddresses() {
        if (!isDeferNativeAddresses || isNativeAddressesPopulated || frame.format != PartitionFormat.NATIVE || frame.skipSkeleton) {
            return;
        }
        final int base = reader.getColumnBase(frame.partitionIndex);
        if (frame.partitionFrameState != 0) {
            if (preparedNativeBaseWindow != frame.rowGroupIndex) {
                prepareNativePartitionFrameBaseColumns(base, frame.rowGroupIndex);
            }
            isNativeAddressesPopulated = true;
            return;
        }
        for (int i = 0; i < columnCount; i++) {
            reader.openPageFrameColumn(frame.partitionIndex, columnIndexes.getQuick(i));
        }
        fillNativeAddresses(base, deferredPhysicalLo, deferredPhysicalHi);
        isNativeAddressesPopulated = true;
    }

    @Override
    public int getPageFrameMaxRows() {
        return pageFrameMaxRows;
    }

    @Override
    public TablePageFrameCursor of(SqlExecutionContext executionContext, PartitionFrameCursor partitionFrameCursor) throws SqlException {
        this.partitionFrameCursor = partitionFrameCursor;
        this.reader = partitionFrameCursor.getTableReader();
        TablePageFrameCursor.buildColumnMapping(columnMapping, columnIndexes, reader.getMetadata());
        dedupKeyColumns.clear();
        dedupKeyPages.clear();
        this.pageFrameMinRows = executionContext.getPageFrameMinRows();
        this.pageFrameMaxRows = executionContext.getPageFrameMaxRows();
        this.parquetPageIndexMinSliceRows = reader.getConfiguration().getParquetPageIndexMinSliceRows();
        this.isBatchEngine = executionContext.getQueryEngine() == QueryEngine.BATCH;
        this.rampFirstFrameRowCount = 0;
        this.isParquetPrefixCapped = false;
        filterState.initStaticConditions(executionContext);
        toTop();
        return this;
    }

    @Override
    public void rampUpFrameSizes(int firstFrameRowCount) {
        rampUpFrameSizes(firstFrameRowCount, false);
    }

    @Override
    public void rampUpFrameSizes(int firstFrameRowCount, boolean isParquetPrefixCapped) {
        assert firstFrameRowCount > 0;
        this.rampFirstFrameRowCount = firstFrameRowCount;
        this.isParquetPrefixCapped = isParquetPrefixCapped;
    }

    @Override
    public void releaseOpenPartitions() {
        // Guard against being called before next() when no partitions need releasing.
        if (lowestOpenPartitionIndex >= reenterPartitionIndex) {
            return;
        }
        // Close all partitions from lowestOpenPartitionIndex up to (but not including) current partition
        for (int i = lowestOpenPartitionIndex; i < reenterPartitionIndex; i++) {
            reader.closePartitionByIndex(i);
        }
        lowestOpenPartitionIndex = reenterPartitionIndex;
    }

    @Override
    public void setDeferNativeColumnAddresses(boolean defer) {
        this.isDeferNativeAddresses = defer;
    }

    @Override
    public void setDynamicPageFilters(
            @Nullable IntList writerIndexes,
            @Nullable IntList columnTypes,
            @Nullable LongList rfHandles,
            @Nullable DynamicPageStatsListener listener
    ) {
        filterState.setDynamicPageFilters(writerIndexes, columnTypes, rfHandles, listener, false);
    }

    @Override
    public void setDynamicPushdownConditions(
            @Nullable ObjList<PushdownFilterCondition> conditions,
            @Nullable DynamicRowGroupListener listener
    ) {
        filterState.setDynamicPushdownConditions(conditions, listener);
    }

    @Override
    public void setPageFrameMaxRows(int maxRows) {
        pageFrameMaxRows = maxRows;
    }

    @Override
    public PartitionFrameCursor swapPartitionFrameCursor(PartitionFrameCursor replacement) {
        final PartitionFrameCursor previous = this.partitionFrameCursor;
        this.partitionFrameCursor = replacement;
        toTop();
        return previous;
    }

    @Override
    public boolean skipToCachedFrame(PageFrameAddressCache cache, int frameIndex) {
        if (!reenterPartitionFrame || reenterParquetDecoder == null || hasActivePushdownFilter()
                || cache.getFrameFormat(frameIndex) != PartitionFormat.PARQUET) {
            return false;
        }
        final long rowId = cache.getRowIdOffset(frameIndex);
        final long lo = Rows.toLocalRowID(rowId);
        final long hi = lo + cache.getFrameSize(frameIndex);
        if (Rows.toPartitionIndex(rowId) != reenterPartitionIndex || lo < reenterPartitionLo || hi > reenterPartitionHi) {
            return false;
        }
        reenterPartitionLo = lo;
        cachedRowGroupIndex = cache.getParquetRowGroup(frameIndex);
        cachedRowGroupStartRow = lo - cache.getParquetRowGroupLo(frameIndex);
        clearPendingSlices();
        remainingRowsInInterval = reenterPartitionHi - lo;
        return true;
    }

    @Override
    public long intervalSize() {
        return partitionFrameCursor.intervalSize();
    }

    @Override
    public long size() {
        return partitionFrameCursor.size();
    }

    @Override
    public long sizeEstimate() {
        return partitionFrameCursor.sizeEstimate();
    }

    @Override
    public long sizeUpperBound() {
        return partitionFrameCursor.sizeUpperBound();
    }

    @Override
    public boolean supportsSizeCalculation() {
        return partitionFrameCursor.supportsSizeCalculation();
    }

    @Override
    public void toPartition(int targetPartitionIndex) {
        partitionFrameCursor.toPartition(targetPartitionIndex);
        reenterPartitionFrame = false;
        reenterParquetDecoder = null;
        reenterPartitionTimestampLo = Long.MIN_VALUE;
        reenterPartitionTimestampHi = Long.MAX_VALUE;
        clearPendingSlices();
        clearReenterPartitionFrameState();
        clearAddresses();
    }

    @Override
    public void toTop() {
        partitionFrameCursor.toTop();
        rampRowCount = 0;
        reenterPartitionFrame = false;
        reenterParquetDecoder = null;
        reenterPartitionTimestampLo = Long.MIN_VALUE;
        reenterPartitionTimestampHi = Long.MAX_VALUE;
        clearPendingSlices();
        clearReenterPartitionFrameState();
        lowestOpenPartitionIndex = 0;
        remainingRowsInInterval = 0;
        cachedRowGroupIndex = 0;
        cachedBaseRowStart = 0;
        cachedRowGroupStartRow = 0;
        filterState.resetIteration(true);
        clearAddresses();
    }

    private long adjustNativeFrameHi(int base, long physicalLo, long physicalHi) {
        long adjustedHi = physicalHi;
        for (int i = 0; i < columnCount; i++) {
            final long top = isDeferNativeAddresses ? deferredColTops[i] : reader.getColumnTop(base, columnIndexes.getQuick(i));
            if (top > physicalLo && top < adjustedHi) {
                adjustedHi = top;
            }
        }
        return adjustedHi;
    }

    private void clearAddresses() {
        columnPageAddresses.setAll(2 * columnCount, 0);
        columnPageTops.setAll(columnCount, 0);
        pageSizes.setAll(2 * columnCount, -1);
        preparedNativeBaseWindow = -1;
        isNativeAddressesPopulated = false;
        timestampPageAddress = 0;
        timestampPageSize = 0;
        timestampPageTop = 0;
        clearDedupKeyPages();
    }

    private void clearDedupKeyPages() {
        for (int key = 0, n = dedupKeyColumns.size(); key < n; key++) {
            final int offset = key * PageFrame.DEDUP_KEY_PAGE_CELLS;
            for (int cell = PageFrame.DEDUP_KEY_PAGE_DATA_ADDRESS; cell < PageFrame.DEDUP_KEY_PAGE_CELLS; cell++) {
                dedupKeyPages.setQuick(offset + cell, 0);
            }
        }
    }

    private void clearPendingSlices() {
        filterState.clearPendingSlices();
        pendingSliceRg = -1;
    }

    private void clearReenterPartitionFrameState() {
        reenterPartitionFrameState = 0;
    }

    private @Nullable TableReaderPageFrame computeNativeDeltaFrame(long partitionLo, long partitionHi) {
        final int base = reader.getColumnBase(reenterPartitionIndex);
        final int windowCount = PartitionFrameState.getWindowCount(reenterPartitionFrameState);
        long baseStartRow = cachedBaseRowStart;
        long windowStartRow = cachedRowGroupStartRow;
        for (int window = cachedRowGroupIndex; window < windowCount; window++) {
            final long baseRows = PartitionFrameState.getBaseRowCount(reenterPartitionFrameState, window);
            final long logicalRows = PartitionFrameState.getLogicalRowCount(reenterPartitionFrameState, window);
            final long windowEndRow = Math.addExact(windowStartRow, logicalRows);
            if (partitionLo < windowEndRow) {
                final long adjustedHi;
                final boolean requiresMaterialization = PartitionFrameState.requiresMaterialization(reenterPartitionFrameState, window);
                if (requiresMaterialization) {
                    if (isDeferNativeAddresses) {
                        isNativeAddressesPopulated = false;
                    } else {
                        if (preparedNativeBaseWindow != window) {
                            prepareNativePartitionFrameBaseColumns(base, window);
                        }
                        isNativeAddressesPopulated = true;
                    }
                    final long subframeSize = PartitionFrameState.getSubframeSize(reenterPartitionFrameState);
                    final long localLo = partitionLo - windowStartRow;
                    final long canonicalHi = Math.min(
                            logicalRows,
                            Math.multiplyExact(Math.floorDiv(localLo, subframeSize) + 1, subframeSize)
                    );
                    adjustedHi = Math.min(partitionHi, Math.addExact(windowStartRow, canonicalHi));
                } else {
                    preparedNativeBaseWindow = -1;
                    // nextSlow() gives every native partition a frame limit of one row or more
                    final long frameRowLimit = getNativeFrameRowLimit();
                    assert frameRowLimit > 0 : frameRowLimit;
                    final long frameLimit = Math.addExact(partitionLo, frameRowLimit);
                    final long requestedHi = Math.min(Math.min(partitionHi, windowEndRow), frameLimit);
                    final long physicalLo = Math.addExact(baseStartRow, partitionLo - windowStartRow);
                    final long requestedPhysicalHi = Math.addExact(physicalLo, requestedHi - partitionLo);
                    final long adjustedPhysicalHi = adjustNativeFrameHi(base, physicalLo, requestedPhysicalHi);
                    adjustedHi = Math.addExact(partitionLo, adjustedPhysicalHi - physicalLo);
                    if (isDeferNativeAddresses) {
                        isNativeAddressesPopulated = false;
                        deferredPhysicalLo = physicalLo;
                        deferredPhysicalHi = adjustedPhysicalHi;
                    } else {
                        fillNativeAddresses(base, physicalLo, adjustedPhysicalHi);
                        isNativeAddressesPopulated = true;
                    }
                }
                final int rowGroupLo = TablePageFrameCursor.toWindowRow(reader, reenterPartitionIndex, window, partitionLo - windowStartRow);
                final int rowGroupHi = TablePageFrameCursor.toWindowRow(reader, reenterPartitionIndex, window, adjustedHi - windowStartRow);

                if (adjustedHi < partitionHi) {
                    reenterPartitionLo = adjustedHi;
                    reenterPartitionHi = partitionHi;
                    reenterPartitionFrame = true;
                } else {
                    reenterPartitionFrame = false;
                }
                if (adjustedHi >= windowEndRow) {
                    cachedBaseRowStart = Math.addExact(baseStartRow, baseRows);
                    cachedRowGroupIndex = window + 1;
                    cachedRowGroupStartRow = windowEndRow;
                } else {
                    cachedBaseRowStart = baseStartRow;
                    cachedRowGroupIndex = window;
                    cachedRowGroupStartRow = windowStartRow;
                }

                remainingRowsInInterval = partitionHi - adjustedHi;
                rampRowCount += adjustedHi - partitionLo;
                frame.pieceShift = 0;
                frame.skipSkeleton = false;
                frame.format = PartitionFormat.NATIVE;
                frame.parquetMetaDecoder = null;
                setFramePartitionFrameState(requiresMaterialization);
                frame.partitionHi = adjustedHi;
                frame.partitionIndex = reenterPartitionIndex;
                frame.partitionLo = partitionLo;
                frame.partitionTimestampLo = reenterPartitionTimestampLo;
                frame.partitionTimestampHi = reenterPartitionTimestampHi;
                frame.rowGroupHi = rowGroupHi;
                frame.rowGroupIndex = window;
                frame.rowGroupLo = rowGroupLo;
                return frame;
            }
            baseStartRow = Math.addExact(baseStartRow, baseRows);
            windowStartRow = windowEndRow;
        }
        reenterPartitionFrame = false;
        return null;
    }

    private TableReaderPageFrame computeNativeFrame(long partitionLo, long partitionHi, long skipTarget) {
        if (skipTarget > 0) {
            return computeNativeSkipFrame(partitionLo, partitionHi, skipTarget);
        }

        final int base = reader.getColumnBase(reenterPartitionIndex);

        // we may need to split this partition frame either along "top" lines, or along
        // max page frame sizes; to do this, we calculate min top value from given position
        long adjustedHi = Math.min(partitionHi, partitionLo + getNativeFrameRowLimit());

        // A COMPOSITE partition is several PIECES over one set of column files, and each piece sits at its own place in
        // those files.
        long pieceShift = 0;
        if (reader.getTxFile().isPartitionComposite(reenterPartitionIndex)) {
            final PartitionGeometry geometry = reader.getGeometry(reenterPartitionIndex);
            final int piece = geometry.findPieceByRow(reenterPartitionIndex, partitionLo);
            pieceShift = geometry.getPieceShift(reenterPartitionIndex, piece);
            final long pieceHi = geometry.getPieceCumulativeLo(reenterPartitionIndex, piece)
                    + geometry.getPieceRowCount(reenterPartitionIndex, piece);
            if (pieceHi > partitionLo && pieceHi < adjustedHi) {
                adjustedHi = pieceHi;
            }
        }

        // Split along the column tops, which has to happen AFTER the piece is known: a top is a FILE row and
        // partitionLo/adjustedHi are PARTITION rows, so the two are only comparable once the piece's shift is in hand.
        for (int i = 0; i < columnCount; i++) {
            final long top = (isDeferNativeAddresses ? deferredColTops[i] : reader.getColumnTop(base, columnIndexes.getQuick(i))) - pieceShift;
            if (top > partitionLo && top < adjustedHi) {
                adjustedHi = top;
            }
        }

        final long physicalLo = partitionLo + pieceShift;
        final long physicalHi = adjustedHi + pieceShift;
        if (isDeferNativeAddresses) {
            isNativeAddressesPopulated = false;
            deferredPhysicalLo = physicalLo;
            deferredPhysicalHi = physicalHi;
        } else {
            fillNativeAddresses(base, physicalLo, physicalHi);
            isNativeAddressesPopulated = true;
        }

        // it is possible that all columns in partition frame are empty, but it doesn't mean
        // the partition frame size is 0; sometimes we may want to imply nulls
        if (adjustedHi < partitionHi) {
            reenterPartitionLo = adjustedHi;
            reenterPartitionHi = partitionHi;
            reenterPartitionFrame = true;
        } else {
            reenterPartitionFrame = false;
        }

        // remaining rows in the partition = size of the partition - max row number of the frame
        remainingRowsInInterval = partitionHi - adjustedHi;
        rampRowCount += adjustedHi - partitionLo;

        frame.partitionLo = partitionLo;
        frame.partitionHi = adjustedHi;
        frame.partitionTimestampLo = reenterPartitionTimestampLo;
        frame.partitionTimestampHi = reenterPartitionTimestampHi;
        frame.pieceShift = pieceShift;
        frame.skipSkeleton = false;
        frame.partitionFrameState = 0;
        frame.format = PartitionFormat.NATIVE;
        frame.parquetMetaDecoder = null;
        frame.rowGroupIndex = -1;
        frame.rowGroupLo = -1;
        frame.rowGroupHi = -1;
        frame.partitionIndex = reenterPartitionIndex;
        return frame;
    }

    private TableReaderPageFrame computeNativeSkipFrame(long partitionLo, long partitionHi, long skipTarget) {
        final long skipHi = skipTarget >= partitionHi - partitionLo ? partitionHi : partitionLo + skipTarget;
        // Publish no addresses at all rather than the previous frame's: a skip-only frame still reaches
        // PageFrameAddressCache, and a stale-but-plausible address there would read the wrong rows if anything
        // ever navigated to it, whereas a zero address cannot be mistaken for a live one.
        clearAddresses();

        if (skipHi < partitionHi) {
            reenterPartitionLo = skipHi;
            reenterPartitionHi = partitionHi;
            reenterPartitionFrame = true;
        } else {
            reenterPartitionFrame = false;
        }
        remainingRowsInInterval = partitionHi - skipHi;

        frame.partitionLo = partitionLo;
        frame.partitionHi = skipHi;
        frame.partitionTimestampLo = reenterPartitionTimestampLo;
        frame.partitionTimestampHi = reenterPartitionTimestampHi;
        // A skeleton may span several pieces, so no single shift describes it. Nothing reads a shift off a frame
        // the caller discards, and 0 is what the whole-partition skeleton in next(long) publishes.
        frame.pieceShift = 0;
        frame.skipSkeleton = true;
        frame.partitionFrameState = 0;
        frame.format = PartitionFormat.NATIVE;
        frame.parquetMetaDecoder = null;
        frame.rowGroupIndex = -1;
        frame.rowGroupLo = -1;
        frame.rowGroupHi = -1;
        frame.partitionIndex = reenterPartitionIndex;
        return frame;
    }

    private @Nullable TableReaderPageFrame computeParquetFrame(long partitionLo, long partitionHi) {
        final ParquetMetaFileReader metadata = reenterParquetDecoder.metadata();
        if (filterState.hasPendingSlices()) {
            return emitPendingParquetSlice(metadata);
        }
        final int rowGroupCount = reenterPartitionFrameState == 0
                ? metadata.getRowGroupCount()
                : PartitionFrameState.getWindowCount(reenterPartitionFrameState);

        if (reenterPartitionFrameState == 0 && partitionHi > metadata.getPartitionRowCount()) {
            throw CairoException.critical(0)
                    .put("parquet partition row count mismatch [partitionHi=").put(partitionHi)
                    .put(", parquetRowCount=").put(metadata.getPartitionRowCount())
                    .put(", partitionIndex=").put(reenterPartitionIndex)
                    .put(']');
        }

        long rowGroupStartRow = cachedRowGroupStartRow;
        for (int i = cachedRowGroupIndex; i < rowGroupCount; i++) {
            final long baseRowGroupSize = metadata.getRowGroupSize(i);
            final long rowGroupSize = reenterPartitionFrameState == 0
                    ? baseRowGroupSize
                    : PartitionFrameState.getLogicalRowCount(reenterPartitionFrameState, i);
            final long rowGroupEndRow = rowGroupStartRow + rowGroupSize;

            if (partitionLo < rowGroupEndRow) {
                if ((reenterPartitionFrameState == 0 || !PartitionFrameState.requiresMaterialization(reenterPartitionFrameState, i))
                        && filterState.canSkipRowGroup(reenterPartitionIndex, i, metadata)) {
                    partitionLo = rowGroupEndRow;
                    if (partitionLo >= partitionHi) {
                        reenterPartitionFrame = false;
                        return null;
                    }
                    rowGroupStartRow = rowGroupEndRow;
                    continue;
                }

                if (isBatchEngine && reenterPartitionFrameState == 0
                        && filterState.needsMmapBatchSlicing(metadata, reader, reenterPartitionIndex, sharedQueryWorkerCount, getIntervals(), hasIntervalFilter(), false, false)) {
                    final long rgLocalLo = partitionLo - rowGroupStartRow;
                    final long rgLocalHi = Math.min(partitionHi, rowGroupEndRow) - rowGroupStartRow;
                    if (filterState.prepareMmapBatchSlices(reenterParquetDecoder, metadata, reader, reenterPartitionIndex, i, rgLocalLo, rgLocalHi,
                            reenterPageFrameRowLimit, parquetPageIndexMinSliceRows, sharedQueryWorkerCount, getIntervals(), hasIntervalFilter(), false, false)) {
                        pendingSliceRg = i;
                        pendingSliceRgStart = rowGroupStartRow;
                        pendingSliceRgEnd = rowGroupEndRow;
                        pendingSlicePartitionHi = partitionHi;
                        return emitPendingParquetSlice(metadata);
                    }
                    partitionLo = rowGroupEndRow;
                    if (partitionLo >= partitionHi) {
                        reenterPartitionFrame = false;
                        return null;
                    }
                    rowGroupStartRow = rowGroupEndRow;
                    continue;
                }

                final boolean requiresMaterialization = reenterPartitionFrameState != 0
                        && PartitionFrameState.requiresMaterialization(reenterPartitionFrameState, i);
                final long adjustedHi;
                if (requiresMaterialization) {
                    final long subframeSize = PartitionFrameState.getSubframeSize(reenterPartitionFrameState);
                    final long localLo = partitionLo - rowGroupStartRow;
                    final long canonicalHi = Math.min(
                            rowGroupSize,
                            Math.multiplyExact(Math.floorDiv(localLo, subframeSize) + 1, subframeSize)
                    );
                    adjustedHi = Math.min(partitionHi, Math.addExact(rowGroupStartRow, canonicalHi));
                } else {
                    long rowLimit = reenterPageFrameRowLimit;
                    if (isParquetPrefixCapped && rampFirstFrameRowCount > 0 && rampRowCount < rampFirstFrameRowCount) {
                        final long localBudget = rampFirstFrameRowCount - rampRowCount;
                        final long availableRows = Math.min(partitionHi, rowGroupEndRow) - partitionLo;
                        if (availableRows > localBudget * 2L) {
                            rowLimit = rowLimit > 0 ? Math.min(rowLimit, localBudget) : localBudget;
                        }
                    }
                    final long frameLimitedHi = rowLimit > 0
                            ? partitionLo + rowLimit
                            : Long.MAX_VALUE;
                    adjustedHi = Math.min(Math.min(partitionHi, rowGroupEndRow), frameLimitedHi);
                }
                final int rowGroupLo = TablePageFrameCursor.toWindowRow(reader, reenterPartitionIndex, i, partitionLo - rowGroupStartRow);
                final int rowGroupHi = TablePageFrameCursor.toWindowRow(reader, reenterPartitionIndex, i, adjustedHi - rowGroupStartRow);
                if (adjustedHi < partitionHi) {
                    reenterPartitionLo = adjustedHi;
                    reenterPartitionHi = partitionHi;
                    reenterPartitionFrame = true;
                } else {
                    reenterPartitionFrame = false;
                }

                // Advance to the next row group only when this one is exhausted; a cut inside the
                // row group re-enters the same group on the next call.
                if (adjustedHi >= rowGroupEndRow) {
                    cachedRowGroupIndex = i + 1;
                    cachedRowGroupStartRow = rowGroupEndRow;
                } else {
                    cachedRowGroupIndex = i;
                    cachedRowGroupStartRow = rowGroupStartRow;
                }

                remainingRowsInInterval = partitionHi - adjustedHi;
                rampRowCount += adjustedHi - partitionLo;

                frame.parquetMetaDecoder = reenterParquetDecoder;
                setFramePartitionFrameState(requiresMaterialization);
                frame.partitionLo = partitionLo;
                frame.partitionHi = adjustedHi;
                frame.partitionTimestampLo = reenterPartitionTimestampLo;
                frame.partitionTimestampHi = reenterPartitionTimestampHi;
                // Symbol indexes store index rows, see ParquetMetaFileReader#getRowGroupIndexRowLo.
                frame.pieceShift = metadata.getRowGroupIndexRowLo(i, rowGroupStartRow) - rowGroupStartRow;
                frame.skipSkeleton = false;
                frame.format = PartitionFormat.PARQUET;
                frame.rowGroupIndex = i;
                frame.rowGroupLo = rowGroupLo;
                frame.rowGroupHi = rowGroupHi;
                frame.partitionIndex = reenterPartitionIndex;
                return frame;
            }
            rowGroupStartRow = rowGroupEndRow;
        }

        // partitionLo is beyond all row groups
        reenterPartitionFrame = false;
        return null;
    }

    private TableReaderPageFrame emitPendingParquetSlice(ParquetMetaFileReader metadata) {
        final long sLo = filterState.nextSliceLo();
        long sHi = filterState.nextSliceHi();
        filterState.advanceSlice();
        if (isParquetPrefixCapped && rampFirstFrameRowCount > 0 && rampRowCount < rampFirstFrameRowCount) {
            final long localBudget = rampFirstFrameRowCount - rampRowCount;
            if (sHi - sLo > localBudget * 2L) {
                final long cut = sLo + localBudget;
                filterState.rewindAndTrimSliceLo(cut);
                sHi = cut;
            }
        }
        final int rg = pendingSliceRg;
        final long rgStart = pendingSliceRgStart;
        final long rgEnd = pendingSliceRgEnd;
        final long pHi = pendingSlicePartitionHi;
        final long frameLo = rgStart + sLo;
        final long frameHi = rgStart + sHi;
        if (filterState.hasPendingSlices()) {
            reenterPartitionLo = frameHi;
            reenterPartitionHi = pHi;
            reenterPartitionFrame = true;
            cachedRowGroupIndex = rg;
            cachedRowGroupStartRow = rgStart;
        } else {
            clearPendingSlices();
            if (rgEnd < pHi) {
                reenterPartitionLo = rgEnd;
                reenterPartitionHi = pHi;
                reenterPartitionFrame = true;
            } else {
                reenterPartitionFrame = false;
            }
            cachedRowGroupIndex = rg + 1;
            cachedRowGroupStartRow = rgEnd;
        }
        remainingRowsInInterval = pHi - frameHi;
        rampRowCount += sHi - sLo;
        frame.parquetMetaDecoder = reenterParquetDecoder;
        setFramePartitionFrameState(false);
        frame.partitionLo = frameLo;
        frame.partitionHi = frameHi;
        frame.partitionTimestampLo = reenterPartitionTimestampLo;
        frame.partitionTimestampHi = reenterPartitionTimestampHi;
        frame.pieceShift = metadata.getRowGroupIndexRowLo(rg, rgStart) - rgStart;
        frame.skipSkeleton = false;
        frame.format = PartitionFormat.PARQUET;
        frame.rowGroupIndex = rg;
        frame.rowGroupLo = (int) sLo;
        frame.rowGroupHi = (int) sHi;
        frame.partitionIndex = reenterPartitionIndex;
        return frame;
    }

    private void fillNativeAddresses(int base, long physicalLo, long physicalHi) {
        for (int i = 0; i < columnCount; i++) {
            final int columnIndex = columnIndexes.getQuick(i);
            final int readerColIndex = TableReader.getPrimaryColumnIndex(base, columnIndex);
            final MemoryR colMem = reader.getColumn(readerColIndex);
            // when the entire column is NULL we make it skip the whole of the partition frame
            final long top = colMem instanceof NullMemoryCMR ? physicalHi : reader.getColumnTop(base, columnIndex);
            final long partitionLoAdjusted = physicalLo - top;
            final long partitionHiAdjusted = physicalHi - top;
            final int sh = columnSizeShifts.getQuick(i);

            if (partitionHiAdjusted > 0) {
                if (sh > -1) {
                    // this assumes reader uses single page to map the whole column
                    // non-negative sh means fixed length column
                    final long address = colMem.getPageAddress(0);
                    final long addressSize = partitionHiAdjusted << sh;
                    final long offset = partitionLoAdjusted << sh;
                    columnPageAddresses.setQuick(2 * i, address + offset);
                    pageSizes.setQuick(2 * i, addressSize - offset);
                } else {
                    final int columnType = reader.getMetadata().getColumnType(columnIndex);
                    final ColumnTypeDriver columnTypeDriver = ColumnType.getDriver(columnType);
                    final MemoryR auxCol = reader.getColumn(readerColIndex + 1);
                    final long auxAddress = auxCol.getPageAddress(0);
                    final long auxOffsetLo = columnTypeDriver.getAuxVectorOffset(partitionLoAdjusted);
                    final long auxOffsetHi = columnTypeDriver.getAuxVectorOffset(partitionHiAdjusted);

                    final long dataSize = columnTypeDriver.getDataVectorSizeAt(auxAddress, partitionHiAdjusted - 1);
                    // some var-size columns may not have data memory (fully inlined)
                    final long dataAddress = dataSize > 0 ? colMem.getPageAddress(0) : 0;

                    columnPageAddresses.setQuick(2 * i, dataAddress);
                    columnPageAddresses.setQuick(2 * i + 1, auxAddress + auxOffsetLo);
                    pageSizes.setQuick(2 * i, dataSize);
                    pageSizes.setQuick(2 * i + 1, auxOffsetHi - auxOffsetLo);
                }
            } else { // column top
                columnPageAddresses.setQuick(2 * i, 0);
                columnPageAddresses.setQuick(2 * i + 1, 0);
                // data page size is used by VectorAggregateFunction as the size hint
                // in the following way:
                //   size = page_size >>> column_size_hint
                // (for var-sized types column_size_hint is 0)
                pageSizes.setQuick(2 * i, (partitionHiAdjusted - partitionLoAdjusted) << (sh > -1 ? sh : 0));
                pageSizes.setQuick(2 * i + 1, 0);
            }
        }
    }

    // The rows that the next native frame may hold: its regular size, and while frames ramp up, the
    // rows of the frames before it divided by min(workers, MAX_RAMP_WORKER_DIVISOR), but no fewer
    // than the first frame holds.
    private long getNativeFrameRowLimit() {
        if (rampFirstFrameRowCount > 0) {
            final int rampDivisor = Math.min(Math.max(sharedQueryWorkerCount, 1), NativeFrameBoundaries.MAX_RAMP_WORKER_DIVISOR);
            final long rampRowLimit = Math.max(rampFirstFrameRowCount, rampRowCount / rampDivisor);
            return Math.min(reenterPageFrameRowLimit, rampRowLimit);
        }
        return reenterPageFrameRowLimit;
    }

    private @Nullable TableReaderPageFrame nextSlow(PartitionFrame partitionFrame, long lo, long hi, long skipTarget) {
        final byte format = partitionFrame.getPartitionFormat();
        if (format == PartitionFormat.PARQUET) {
            clearAddresses();
            clearPendingSlices();
            reenterParquetDecoder = partitionFrame.getParquetMetaDecoder();
            setReenterPartitionFrameState(partitionFrame);
            reenterPartitionFormat = PartitionFormat.PARQUET;
            // A row group stays one frame: sub-frames would each decompress its shared parquet pages
            // again. Only a row group above the 24-bit batched GROUP BY row index splits.
            reenterPageFrameRowLimit = Map.BATCH_ROW_INDEX_MASK + 1;
            cachedRowGroupIndex = 0;
            cachedRowGroupStartRow = 0;
            assert reenterParquetDecoder != null;
            if (isBatchEngine && reenterPartitionFrameState == 0) {
                filterState.prepareMmapSlicing(reenterParquetDecoder, reader.getMetadata(), columnIndexes);
            }
            filterState.prepareForPartition(reenterParquetDecoder.metadata(), false);
            return computeParquetFrame(lo, hi);
        }

        assert format == PartitionFormat.NATIVE;
        reenterParquetDecoder = null;
        setReenterPartitionFrameState(partitionFrame);
        reenterPartitionFormat = PartitionFormat.NATIVE;
        reenterPageFrameRowLimit = NativeFrameBoundaries.calculatePageFrameRowLimit(lo, hi, pageFrameMinRows, pageFrameMaxRows, nativeFrameWorkerCount);
        if (isDeferNativeAddresses) {
            populateDeferredColTops();
        }
        if (reenterPartitionFrameState != 0) {
            cachedBaseRowStart = 0;
            cachedRowGroupIndex = 0;
            cachedRowGroupStartRow = 0;
            clearAddresses();
            return computeNativeDeltaFrame(lo, hi);
        }
        clearReenterPartitionFrameState();
        return computeNativeFrame(lo, hi, skipTarget);
    }

    private void populateDeferredColTops() {
        long partitionSize = reader.getPartitionRowCount(reenterPartitionIndex);
        if (partitionSize < 0) {
            partitionSize = reader.getPartitionRowCountFromMetadata(reenterPartitionIndex);
        }
        final long fileRowCount = reader.getFileRowCount(reenterPartitionIndex, partitionSize);
        final long partitionTimestamp = reader.getPartitionTimestampByIndex(reenterPartitionIndex);
        for (int i = 0; i < columnCount; i++) {
            deferredColTops[i] = reader.getColumnFileTop(partitionTimestamp, columnIndexes.getQuick(i), fileRowCount);
        }
    }

    // Historical keys may no longer be keys in the current table metadata.
    private void initDedupKeyPages(TableReaderMetadata metadata, long state) {
        dedupKeyColumns.clear();
        dedupKeyPages.clear();
        if (state == 0) {
            return;
        }
        for (int key = 0, count = PartitionFrameState.getDedupKeyCount(state); key < count; key++) {
            final int columnId = PartitionFrameState.getDedupKeyColumnId(state, key);
            int columnIndex = -1;
            for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                if (metadata.getColumnMetadata(i).getOriginalWriterIndex() == columnId) {
                    columnIndex = i;
                    break;
                }
            }
            dedupKeyColumns.add(columnIndex);
            dedupKeyPages.add(columnId);
            for (int cell = PageFrame.DEDUP_KEY_PAGE_DATA_ADDRESS; cell < PageFrame.DEDUP_KEY_PAGE_CELLS; cell++) {
                dedupKeyPages.add(0);
            }
        }
    }

    private void prepareNativePartitionFrameBaseColumn(int base, int columnIndex, int outputIndex, boolean timestamp) {
        if (columnIndex < 0) {
            final int key = -2 - outputIndex;
            final int offset = key * PageFrame.DEDUP_KEY_PAGE_CELLS;
            final var column = reader.getHistoricalColumn(reenterPartitionIndex,
                    (int) dedupKeyPages.getQuick(offset), PartitionFrameState.getDedupKeyType(reenterPartitionFrameState, key));
            final MemoryR data = column.data();
            final MemoryR aux = column.aux();
            dedupKeyPages.setQuick(offset + PageFrame.DEDUP_KEY_PAGE_DATA_ADDRESS, data == null ? 0 : data.getPageAddress(0));
            dedupKeyPages.setQuick(offset + PageFrame.DEDUP_KEY_PAGE_DATA_SIZE, data == null ? 0 : data.size());
            dedupKeyPages.setQuick(offset + PageFrame.DEDUP_KEY_PAGE_AUX_ADDRESS, aux == null ? 0 : aux.getPageAddress(0));
            dedupKeyPages.setQuick(offset + PageFrame.DEDUP_KEY_PAGE_AUX_SIZE, aux == null ? 0 : aux.size());
            dedupKeyPages.setQuick(offset + PageFrame.DEDUP_KEY_PAGE_TOP, column.top());
            return;
        }
        reader.openPageFrameColumn(reenterPartitionIndex, columnIndex);
        final int primary = TableReader.getPrimaryColumnIndex(base, columnIndex);
        final MemoryR data = reader.getColumn(primary);
        final long top = reader.getColumnTop(base, columnIndex);
        long auxAddress = 0;
        long auxSize = 0;
        long dataAddress = 0;
        long dataSize = 0;
        if (data != null && !(data instanceof NullMemoryCMR)) {
            dataSize = data.size();
            dataAddress = dataSize == 0 ? 0 : data.getPageAddress(0);
            if (ColumnType.isVarSize(reader.getMetadata().getColumnType(columnIndex))) {
                final MemoryR aux = reader.getColumn(primary + 1);
                if (aux != null && !(aux instanceof NullMemoryCMR)) {
                    auxSize = aux.size();
                    auxAddress = auxSize == 0 ? 0 : aux.getPageAddress(0);
                }
            }
        }
        if (timestamp) {
            timestampPageAddress = dataAddress;
            timestampPageSize = dataSize;
            timestampPageTop = top;
        } else if (outputIndex < -1) {
            final int offset = (-2 - outputIndex) * PageFrame.DEDUP_KEY_PAGE_CELLS;
            dedupKeyPages.setQuick(offset + PageFrame.DEDUP_KEY_PAGE_DATA_ADDRESS, dataAddress);
            dedupKeyPages.setQuick(offset + PageFrame.DEDUP_KEY_PAGE_DATA_SIZE, dataSize);
            dedupKeyPages.setQuick(offset + PageFrame.DEDUP_KEY_PAGE_AUX_ADDRESS, auxAddress);
            dedupKeyPages.setQuick(offset + PageFrame.DEDUP_KEY_PAGE_AUX_SIZE, auxSize);
            dedupKeyPages.setQuick(offset + PageFrame.DEDUP_KEY_PAGE_TOP, top);
        } else {
            columnPageAddresses.setQuick(2 * outputIndex, dataAddress);
            columnPageAddresses.setQuick(2 * outputIndex + 1, auxAddress);
            columnPageTops.setQuick(outputIndex, top);
            pageSizes.setQuick(2 * outputIndex, dataSize);
            pageSizes.setQuick(2 * outputIndex + 1, auxSize);
        }
    }

    private void prepareNativePartitionFrameBaseColumns(int base, int window) {
        for (int i = 0; i < columnCount; i++) {
            prepareNativePartitionFrameBaseColumn(base, columnIndexes.getQuick(i), i, false);
        }
        final int timestampIndex = reader.getMetadata().getTimestampIndex();
        if (timestampIndex >= 0) {
            prepareNativePartitionFrameBaseColumn(base, timestampIndex, -1, true);
        }
        // Duplicate resolution compares keys of rows the query may not select.
        for (int key = 0, n = dedupKeyColumns.size(); key < n; key++) {
            prepareNativePartitionFrameBaseColumn(base, dedupKeyColumns.getQuick(key), -2 - key, false);
        }
        preparedNativeBaseWindow = window;
    }

    private void setFramePartitionFrameState(boolean requiresMaterialization) {
        frame.partitionFrameState = requiresMaterialization ? reenterPartitionFrameState : 0;
    }

    private void setReenterPartitionFrameState(PartitionFrame partitionFrame) {
        reenterPartitionFrameState = partitionFrame.getPartitionFrameState();
        initDedupKeyPages(reader.getMetadata(), reenterPartitionFrameState);
    }

    public static long calculatePageFrameRowLimit(
            long partitionLo,
            long partitionHi,
            long pageFrameMinRows,
            long pageFrameMaxRows,
            int sharedQueryWorkerCount
    ) {
        return NativeFrameBoundaries.calculatePageFrameRowLimit(
                partitionLo,
                partitionHi,
                pageFrameMinRows,
                pageFrameMaxRows,
                sharedQueryWorkerCount
        );
    }

    /**
     * Populates column tops for a partition from column version metadata.
     * A column top value indicates the first row where the column has data;
     * rows before the top are NULL. Columns that don't exist in this
     * partition get top = partitionRowCount (all-null).
     *
     * @param columnTops          output list, cleared and populated with one entry per column
     * @param tableReader         table reader (used for reader metadata)
     * @param columnVersionReader column version reader
     * @param columnIndexes       query-to-reader column index mapping
     * @param columnCount         number of columns
     * @param partitionTimestamp  partition timestamp
     * @param partitionRowCount   partition row count
     */
    static void populateColumnTops(
            LongList columnTops,
            TableReader tableReader,
            ColumnVersionReader columnVersionReader,
            IntList columnIndexes,
            int columnCount,
            long partitionTimestamp,
            long partitionRowCount
    ) {
        // Use reader metadata (not factory metadata) for writer index lookup,
        // because factory metadata (e.g. SelectedRecordCursorFactory) may not
        // implement getWriterIndex().
        final RecordMetadata readerMetadata = tableReader.getMetadata();
        columnTops.clear();
        for (int i = 0; i < columnCount; i++) {
            final int readerColumnIndex = columnIndexes.getQuick(i);
            final int writerIndex = readerMetadata.getWriterIndex(readerColumnIndex);
            final int recordIndex = columnVersionReader.getRecordIndex(partitionTimestamp, writerIndex);
            if (recordIndex > -1) {
                columnTops.add(columnVersionReader.getColumnTopByIndex(recordIndex));
            } else if (columnVersionReader.getColumnTopPartitionTimestamp(writerIndex) <= partitionTimestamp) {
                columnTops.add(0); // column exists from start, no top
            } else {
                columnTops.add(partitionRowCount); // column doesn't exist — all-null
            }
        }
    }

    private class TableReaderPageFrame implements PageFrame {
        private byte format;
        private ParquetPartitionDecoder parquetMetaDecoder;
        private long partitionFrameState;
        private long partitionHi;
        private int partitionIndex;
        private long partitionLo;
        private long partitionTimestampHi = Long.MAX_VALUE;
        private long partitionTimestampLo = Long.MIN_VALUE;
        private long pieceShift;
        private int rowGroupHi;
        private int rowGroupIndex;
        private int rowGroupLo;
        private boolean skipSkeleton;

        @Override
        public long getAuxPageAddress(int columnIndex) {
            assert !isDeferNativeAddresses || isNativeAddressesPopulated || format != PartitionFormat.NATIVE || skipSkeleton;
            return columnPageAddresses.getQuick(2 * columnIndex + 1);
        }

        @Override
        public long getAuxPageSize(int columnIndex) {
            assert !isDeferNativeAddresses || isNativeAddressesPopulated || format != PartitionFormat.NATIVE || skipSkeleton;
            return pageSizes.getQuick(2 * columnIndex + 1);
        }

        @Override
        public int getColumnCount() {
            return columnCount;
        }

        @Override
        public long getDedupKeyPage(int key, int cell) {
            return dedupKeyPages.getQuick(key * DEDUP_KEY_PAGE_CELLS + cell);
        }

        @Override
        public int getDedupKeyPageCount() {
            return dedupKeyColumns.size();
        }

        @Override
        public long getDesignatedTimestampPageAddress() {
            return timestampPageAddress;
        }

        @Override
        public long getDesignatedTimestampPageSize() {
            return timestampPageSize;
        }

        @Override
        public long getDesignatedTimestampPageTop() {
            return timestampPageTop;
        }

        @Override
        public byte getFormat() {
            return format;
        }

        @Override
        public IndexReader getIndexReader(int columnIndex, int direction) {
            // A lightweight frame of next(skipTarget) may leave its partition closed, and an index reader takes the
            // column top of the open partition.
            reader.openPartition(partitionIndex);
            return reader.getIndexReader(partitionIndex, columnIndexes.getQuick(columnIndex), direction);
        }

        @Override
        public long getPageAddress(int columnIndex) {
            assert !isDeferNativeAddresses || isNativeAddressesPopulated || format != PartitionFormat.NATIVE || skipSkeleton;
            return columnPageAddresses.getQuick(2 * columnIndex);
        }

        @Override
        public long getPageSize(int columnIndex) {
            assert !isDeferNativeAddresses || isNativeAddressesPopulated || format != PartitionFormat.NATIVE || skipSkeleton;
            return pageSizes.getQuick(2 * columnIndex);
        }

        @Override
        public long getPageTop(int columnIndex) {
            return columnPageTops.getQuick(columnIndex);
        }

        @Override
        public ParquetPartitionDecoder getParquetDecoder() {
            assert parquetMetaDecoder != null || format != PartitionFormat.PARQUET;
            return parquetMetaDecoder;
        }

        @Override
        public int getParquetRowGroup() {
            return rowGroupIndex;
        }

        @Override
        public int getParquetRowGroupHi() {
            return rowGroupHi;
        }

        @Override
        public int getParquetRowGroupLo() {
            return rowGroupLo;
        }

        @Override
        public long getIndexRowHi() {
            return partitionHi + pieceShift;
        }

        @Override
        public long getIndexRowLo() {
            return partitionLo + pieceShift;
        }

        @Override
        public long getPartitionFrameState() {
            return partitionFrameState;
        }

        @Override
        public long getPartitionHi() {
            return partitionHi;
        }

        @Override
        public int getPartitionIndex() {
            return partitionIndex;
        }

        @Override
        public long getPartitionLo() {
            return partitionLo;
        }

        @Override
        public long getPartitionTimestampHi() {
            return partitionTimestampHi;
        }

        @Override
        public long getPartitionTimestampLo() {
            return partitionTimestampLo;
        }

        @Override
        public long getResolvedRowCount() {
            // Only a frame over a whole inexact window yields the window's resolved rows.
            if (partitionFrameState == 0
                    || rowGroupIndex < 0
                    || rowGroupLo != 0
                    || PartitionFrameState.isExactRowCount(partitionFrameState, rowGroupIndex)
                    || rowGroupHi != PartitionFrameState.getLogicalRowCount(partitionFrameState, rowGroupIndex)) {
                return -1;
            }
            return reader.getResolvedWindowRowCount(partitionFrameState, rowGroupIndex);
        }

        @Override
        public long getRowCountLo() {
            // Only a window that needs custom materialization can drop rows while decoding;
            // the Rust binding flags such windows, and the frame then promises nothing
            // beyond its declared span. Every other frame is served as is and stays exact.
            if (partitionFrameState != 0
                    && rowGroupIndex >= 0
                    && !PartitionFrameState.isExactRowCount(partitionFrameState, rowGroupIndex)) {
                return 0;
            }
            return partitionHi - partitionLo;
        }

        @Override
        public boolean isSkipSkeleton() {
            return skipSkeleton;
        }
    }
}
