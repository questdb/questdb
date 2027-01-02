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


public class BwdTableReaderPageFrameCursor implements TablePageFrameCursor {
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
    private final boolean isRowIdOrderSensitive;
    // the workers that the frames of a native partition are cut for
    private final int nativeFrameWorkerCount;
    private final LongList pageSizes = new LongList();
    private final int sharedQueryWorkerCount;
    private int cachedRowGroupIndex = -1;
    private long cachedRowGroupStartRow = 0;
    private long deferredPhysicalHi;
    private long deferredPhysicalLo;
    // Track the highest partition index that has not been released yet
    private int highestOpenPartitionIndex = -1;
    private boolean isBatchEngine;
    private boolean isDeferNativeAddresses;
    private boolean isNativeAddressesPopulated;
    // When true, cap the leading Parquet row group's first frame to the remaining rampFirstFrameRowCount
    // prefix budget so lazy local-prefix reads do not serialize an entire large row group on one thread.
    private boolean isParquetPrefixCapped;
    private int pageFrameMaxRows;
    private int pageFrameMinRows;
    private int parquetPageIndexMinSliceRows = ParquetMetaFileReader.DEFAULT_MIN_SLICE_ROWS;
    private PartitionFrameCursor partitionFrameCursor;
    private long pendingSlicePartitionLo;
    private int pendingSliceRg = -1;
    private long pendingSliceRgStart;
    private int preparedNativeBaseWindow = -1;
    // The rows of the first frame of a ramp-up, 0 when every frame takes its regular size.
    private int rampFirstFrameRowCount;
    // The rows of the readable frames walked since the top, which size the frames of a ramp-up.
    private long rampRowCount;
    private TableReader reader;
    private long reenterPageFrameRowLimit;
    private ParquetPartitionDecoder reenterParquetDecoder;
    private byte reenterPartitionFormat;
    private boolean reenterPartitionFrame = false;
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

    public BwdTableReaderPageFrameCursor(
            IntList columnIndexes,
            IntList columnSizeShifts,
            @Nullable ObjList<PushdownFilterCondition> pushdownFilterConditions,
            int sharedQueryWorkerCount
    ) {
        this(columnIndexes, columnSizeShifts, pushdownFilterConditions, sharedQueryWorkerCount, sharedQueryWorkerCount, false);
    }

    /**
     * As above, with the frames of a native partition cut for {@code nativeFrameWorkerCount} workers: one, when the workers
     * share the rows of a frame.
     */
    public BwdTableReaderPageFrameCursor(
            IntList columnIndexes,
            IntList columnSizeShifts,
            @Nullable ObjList<PushdownFilterCondition> pushdownFilterConditions,
            int sharedQueryWorkerCount,
            int nativeFrameWorkerCount,
            boolean isRowIdOrderSensitive
    ) {
        this.columnIndexes = columnIndexes;
        this.columnSizeShifts = columnSizeShifts;
        this.columnCount = columnIndexes.size();
        this.deferredColTops = new long[this.columnCount];
        this.sharedQueryWorkerCount = sharedQueryWorkerCount;
        this.nativeFrameWorkerCount = nativeFrameWorkerCount;
        this.isRowIdOrderSensitive = isRowIdOrderSensitive;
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
                    // all remaining row groups in this partition were skipped, try next partition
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
                // Track highest partition index seen (for backward cursor, first partition seen has highest index)
                if (highestOpenPartitionIndex < 0) {
                    highestOpenPartitionIndex = reenterPartitionIndex;
                }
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
                // all row groups in this parquet partition were skipped, try next partition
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
        // Guard against being called before next() or after toTop() when no partitions are open.
        // highestOpenPartitionIndex is -1 until the first partition is opened by next().
        if (highestOpenPartitionIndex < 0 || highestOpenPartitionIndex <= reenterPartitionIndex) {
            return;
        }
        // Close all partitions from highestOpenPartitionIndex down to (but not including) current partition
        // Backward cursor scans from high to low partition indices
        for (int i = highestOpenPartitionIndex; i > reenterPartitionIndex; i--) {
            reader.closePartitionByIndex(i);
        }
        highestOpenPartitionIndex = reenterPartitionIndex;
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
        reenterPartitionHi = hi;
        cachedRowGroupIndex = cache.getParquetRowGroup(frameIndex);
        cachedRowGroupStartRow = lo - cache.getParquetRowGroupLo(frameIndex);
        clearPendingSlices();
        remainingRowsInInterval = hi - reenterPartitionLo;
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
    public void toTop() {
        partitionFrameCursor.toTop();
        rampRowCount = 0;
        reenterPartitionFrame = false;
        reenterParquetDecoder = null;
        reenterPartitionTimestampLo = Long.MIN_VALUE;
        reenterPartitionTimestampHi = Long.MAX_VALUE;
        clearPendingSlices();
        clearReenterPartitionFrameState();
        highestOpenPartitionIndex = -1;
        remainingRowsInInterval = 0;
        cachedRowGroupIndex = -1;
        cachedRowGroupStartRow = 0;
        filterState.resetIteration(true);
        clearAddresses();
    }

    private long adjustNativeFrameLo(int base, long physicalLo, long physicalHi) {
        long adjustedLo = physicalLo;
        for (int i = 0; i < columnCount; i++) {
            final long top = isDeferNativeAddresses ? deferredColTops[i] : reader.getColumnTop(base, columnIndexes.getQuick(i));
            if (top > adjustedLo && top < physicalHi) {
                adjustedLo = top;
            }
        }
        return adjustedLo;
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
        long baseStartRow = 0;
        long windowStartRow = 0;
        for (int window = 0; window < windowCount; window++) {
            final long baseRows = PartitionFrameState.getBaseRowCount(reenterPartitionFrameState, window);
            final long logicalRows = PartitionFrameState.getLogicalRowCount(reenterPartitionFrameState, window);
            final long windowEndRow = Math.addExact(windowStartRow, logicalRows);
            if (partitionHi > windowStartRow && partitionHi <= windowEndRow) {
                final long adjustedLo;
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
                    final long localHi = partitionHi - windowStartRow;
                    final long canonicalLo = Math.multiplyExact(
                            Math.floorDiv(localHi - 1, subframeSize),
                            subframeSize
                    );
                    adjustedLo = Math.max(partitionLo, Math.addExact(windowStartRow, canonicalLo));
                } else {
                    preparedNativeBaseWindow = -1;
                    // nextSlow() gives every native partition a frame limit of one row or more
                    final long frameRowLimit = getNativeFrameRowLimit();
                    assert frameRowLimit > 0 : frameRowLimit;
                    final long frameLimit = partitionHi - frameRowLimit;
                    final long requestedLo = Math.max(Math.max(partitionLo, windowStartRow), frameLimit);
                    final long physicalHi = Math.addExact(baseStartRow, partitionHi - windowStartRow);
                    final long requestedPhysicalLo = physicalHi - (partitionHi - requestedLo);
                    final long adjustedPhysicalLo = adjustNativeFrameLo(base, requestedPhysicalLo, physicalHi);
                    adjustedLo = partitionHi - (physicalHi - adjustedPhysicalLo);
                    if (isDeferNativeAddresses) {
                        isNativeAddressesPopulated = false;
                        deferredPhysicalLo = adjustedPhysicalLo;
                        deferredPhysicalHi = physicalHi;
                    } else {
                        fillNativeAddresses(base, adjustedPhysicalLo, physicalHi);
                        isNativeAddressesPopulated = true;
                    }
                }
                final int rowGroupLo = TablePageFrameCursor.toWindowRow(reader, reenterPartitionIndex, window, adjustedLo - windowStartRow);
                final int rowGroupHi = TablePageFrameCursor.toWindowRow(reader, reenterPartitionIndex, window, partitionHi - windowStartRow);

                if (adjustedLo > partitionLo) {
                    reenterPartitionLo = partitionLo;
                    reenterPartitionHi = adjustedLo;
                    reenterPartitionFrame = true;
                } else {
                    reenterPartitionFrame = false;
                }

                remainingRowsInInterval = adjustedLo - partitionLo;
                rampRowCount += partitionHi - adjustedLo;
                frame.pieceShift = 0;
                frame.skipSkeleton = false;
                frame.format = PartitionFormat.NATIVE;
                frame.parquetMetaDecoder = null;
                setFramePartitionFrameState(requiresMaterialization);
                frame.partitionHi = partitionHi;
                frame.partitionIndex = reenterPartitionIndex;
                frame.partitionLo = adjustedLo;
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
        long adjustedLo = Math.max(partitionLo, partitionHi - getNativeFrameRowLimit());

        // A COMPOSITE partition is several PIECES over one set of column files, each sitting at its own place in them,
        // so a frame is cut at piece boundaries and carries that piece's SHIFT - the term that turns a partition row.
        long pieceShift = 0;
        if (reader.getTxFile().isPartitionComposite(reenterPartitionIndex)) {
            final PartitionGeometry geometry = reader.getGeometry(reenterPartitionIndex);
            final int piece = geometry.findPieceByRow(reenterPartitionIndex, partitionHi - 1);
            pieceShift = geometry.getPieceShift(reenterPartitionIndex, piece);
            final long pieceLo = geometry.getPieceCumulativeLo(reenterPartitionIndex, piece);
            if (pieceLo > adjustedLo && pieceLo < partitionHi) {
                adjustedLo = pieceLo;
            }
        }

        // Split along the column tops, which has to happen AFTER the piece is known: a top is a FILE row and
        // adjustedLo/partitionHi are PARTITION rows, so the two are only comparable once the piece's shift is in hand.
        for (int i = 0; i < columnCount; i++) {
            final long top = (isDeferNativeAddresses ? deferredColTops[i] : reader.getColumnTop(base, columnIndexes.getQuick(i))) - pieceShift;
            if (top > adjustedLo && top < partitionHi) {
                adjustedLo = top;
            }
        }

        final long physicalLo = adjustedLo + pieceShift;
        final long physicalHi = partitionHi + pieceShift;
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
        if (partitionLo < adjustedLo) {
            this.reenterPartitionLo = partitionLo;
            this.reenterPartitionHi = adjustedLo;
            this.reenterPartitionFrame = true;
        } else {
            this.reenterPartitionFrame = false;
        }

        // remaining rows in the partition = max row number in the frame - min row number of the partition
        remainingRowsInInterval = adjustedLo - partitionLo;
        rampRowCount += partitionHi - adjustedLo;

        frame.partitionLo = adjustedLo;
        frame.partitionHi = partitionHi;
        frame.partitionTimestampLo = reenterPartitionTimestampLo;
        frame.partitionTimestampHi = reenterPartitionTimestampHi;
        frame.pieceShift = pieceShift;
        frame.skipSkeleton = false;
        frame.partitionFrameState = 0;
        frame.parquetMetaDecoder = null;
        frame.format = PartitionFormat.NATIVE;
        frame.rowGroupIndex = -1;
        frame.rowGroupLo = -1;
        frame.rowGroupHi = -1;
        frame.partitionIndex = reenterPartitionIndex;
        return frame;
    }

    private TableReaderPageFrame computeNativeSkipFrame(long partitionLo, long partitionHi, long skipTarget) {
        final long skipLo = skipTarget >= partitionHi - partitionLo ? partitionLo : partitionHi - skipTarget;
        // Publish no addresses at all rather than the previous frame's: a skip-only frame still reaches
        // PageFrameAddressCache, and a stale-but-plausible address there would read the wrong rows if anything
        // ever navigated to it, whereas a zero address cannot be mistaken for a live one.
        clearAddresses();

        if (partitionLo < skipLo) {
            this.reenterPartitionLo = partitionLo;
            this.reenterPartitionHi = skipLo;
            this.reenterPartitionFrame = true;
        } else {
            this.reenterPartitionFrame = false;
        }
        remainingRowsInInterval = skipLo - partitionLo;

        frame.partitionLo = skipLo;
        frame.partitionHi = partitionHi;
        frame.partitionTimestampLo = reenterPartitionTimestampLo;
        frame.partitionTimestampHi = reenterPartitionTimestampHi;
        // A skeleton may span several pieces, so no single shift describes it. Nothing reads a shift off a frame
        // the caller discards, and 0 is what the whole-partition skeleton in next(long) publishes.
        frame.pieceShift = 0;
        frame.skipSkeleton = true;
        frame.partitionFrameState = 0;
        frame.parquetMetaDecoder = null;
        frame.format = PartitionFormat.NATIVE;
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

        int targetGroup = -1;
        long targetGroupStart = 0;

        // Use cached position if available
        if (cachedRowGroupIndex >= 0 && cachedRowGroupIndex < rowGroupCount) {
            final long cachedBaseGroupSize = metadata.getRowGroupSize(cachedRowGroupIndex);
            final long cachedGroupSize = reenterPartitionFrameState == 0
                    ? cachedBaseGroupSize
                    : PartitionFrameState.getLogicalRowCount(reenterPartitionFrameState, cachedRowGroupIndex);
            final long cachedGroupEndRow = cachedRowGroupStartRow + cachedGroupSize;
            if (partitionHi > cachedRowGroupStartRow && partitionHi <= cachedGroupEndRow) {
                // partitionHi is within the cached row group, use it directly
                targetGroup = cachedRowGroupIndex;
                targetGroupStart = cachedRowGroupStartRow;
            } else if (partitionHi <= cachedRowGroupStartRow) {
                // partitionHi moved to earlier row groups, search backward from cache
                long rowGroupEndRow = cachedRowGroupStartRow;
                for (int i = cachedRowGroupIndex - 1; i >= 0; i--) {
                    final long baseRowGroupSize = metadata.getRowGroupSize(i);
                    final long rowGroupSize = reenterPartitionFrameState == 0
                            ? baseRowGroupSize
                            : PartitionFrameState.getLogicalRowCount(reenterPartitionFrameState, i);
                    final long rowGroupStartRow = rowGroupEndRow - rowGroupSize;
                    if (partitionHi > rowGroupStartRow) {
                        targetGroup = i;
                        targetGroupStart = rowGroupStartRow;
                        cachedRowGroupIndex = i;
                        cachedRowGroupStartRow = rowGroupStartRow;
                        break;
                    }
                    rowGroupEndRow = rowGroupStartRow;
                }
            }
        }

        // fallback
        if (targetGroup < 0) {
            long rowGroupStartRow = 0;
            for (int i = 0; i < rowGroupCount; i++) {
                final long baseRowGroupSize = metadata.getRowGroupSize(i);
                final long rowGroupSize = reenterPartitionFrameState == 0
                        ? baseRowGroupSize
                        : PartitionFrameState.getLogicalRowCount(reenterPartitionFrameState, i);
                final long rowGroupEndRow = rowGroupStartRow + rowGroupSize;
                if (partitionHi <= rowGroupEndRow) {
                    targetGroup = i;
                    targetGroupStart = rowGroupStartRow;
                    cachedRowGroupIndex = i;
                    cachedRowGroupStartRow = rowGroupStartRow;
                    break;
                }
                rowGroupStartRow = rowGroupEndRow;
            }
        }

        if (targetGroup < 0) {
            this.reenterPartitionFrame = false;
            return null;
        }

        while (targetGroup >= 0) {
            if ((reenterPartitionFrameState == 0 || !PartitionFrameState.requiresMaterialization(reenterPartitionFrameState, targetGroup))
                    && filterState.canSkipRowGroup(reenterPartitionIndex, targetGroup, metadata)) {
                partitionHi = targetGroupStart;
                if (partitionHi <= partitionLo) {
                    this.reenterPartitionFrame = false;
                    return null;
                }
                targetGroup--;
                if (targetGroup >= 0) {
                    final long baseRowGroupSize = metadata.getRowGroupSize(targetGroup);
                    targetGroupStart -= reenterPartitionFrameState == 0
                            ? baseRowGroupSize
                            : PartitionFrameState.getLogicalRowCount(reenterPartitionFrameState, targetGroup);
                }
                continue;
            }

            if (isBatchEngine && reenterPartitionFrameState == 0
                    && filterState.needsMmapBatchSlicing(metadata, reader, reenterPartitionIndex, sharedQueryWorkerCount, getIntervals(), hasIntervalFilter(), true, isRowIdOrderSensitive)) {
                final long rgLocalLo = Math.max(partitionLo, targetGroupStart) - targetGroupStart;
                final long rgLocalHi = partitionHi - targetGroupStart;
                if (filterState.prepareMmapBatchSlices(reenterParquetDecoder, metadata, reader, reenterPartitionIndex, targetGroup, rgLocalLo, rgLocalHi,
                        reenterPageFrameRowLimit, parquetPageIndexMinSliceRows, sharedQueryWorkerCount, getIntervals(), hasIntervalFilter(), true, isRowIdOrderSensitive)) {
                    pendingSliceRg = targetGroup;
                    pendingSliceRgStart = targetGroupStart;
                    pendingSlicePartitionLo = partitionLo;
                    return emitPendingParquetSlice(metadata);
                }
                partitionHi = targetGroupStart;
                if (partitionHi <= partitionLo) {
                    this.reenterPartitionFrame = false;
                    return null;
                }
                targetGroup--;
                if (targetGroup >= 0) {
                    targetGroupStart -= metadata.getRowGroupSize(targetGroup);
                }
                continue;
            }

            final boolean requiresMaterialization = reenterPartitionFrameState != 0
                    && PartitionFrameState.requiresMaterialization(reenterPartitionFrameState, targetGroup);
            final long adjustedLo;
            if (requiresMaterialization) {
                final long subframeSize = PartitionFrameState.getSubframeSize(reenterPartitionFrameState);
                final long localHi = partitionHi - targetGroupStart;
                final long canonicalLo = Math.multiplyExact(
                        Math.floorDiv(localHi - 1, subframeSize),
                        subframeSize
                );
                adjustedLo = Math.max(partitionLo, Math.addExact(targetGroupStart, canonicalLo));
            } else {
                long rowLimit = reenterPageFrameRowLimit;
                if (isParquetPrefixCapped && rampFirstFrameRowCount > 0 && rampRowCount < rampFirstFrameRowCount) {
                    final long localBudget = rampFirstFrameRowCount - rampRowCount;
                    final long availableRows = partitionHi - Math.max(partitionLo, targetGroupStart);
                    if (availableRows > localBudget * 2L) {
                        rowLimit = rowLimit > 0 ? Math.min(rowLimit, localBudget) : localBudget;
                    }
                }
                final long frameLimitedLo = rowLimit > 0
                        ? partitionHi - rowLimit
                        : Long.MIN_VALUE;
                adjustedLo = Math.max(Math.max(partitionLo, targetGroupStart), frameLimitedLo);
            }
            final int rowGroupLo = TablePageFrameCursor.toWindowRow(reader, reenterPartitionIndex, targetGroup, adjustedLo - targetGroupStart);
            final int rowGroupHi = TablePageFrameCursor.toWindowRow(reader, reenterPartitionIndex, targetGroup, partitionHi - targetGroupStart);
            if (adjustedLo > partitionLo) {
                this.reenterPartitionLo = partitionLo;
                this.reenterPartitionHi = adjustedLo;
                this.reenterPartitionFrame = true;
            } else {
                this.reenterPartitionFrame = false;
            }

            remainingRowsInInterval = adjustedLo - partitionLo;
            rampRowCount += partitionHi - adjustedLo;

            frame.partitionLo = adjustedLo;
            frame.partitionHi = partitionHi;
            frame.partitionTimestampLo = reenterPartitionTimestampLo;
            frame.partitionTimestampHi = reenterPartitionTimestampHi;
            // Symbol indexes store index rows, see ParquetMetaFileReader#getRowGroupIndexRowLo.
            frame.pieceShift = metadata.getRowGroupIndexRowLo(targetGroup, targetGroupStart) - targetGroupStart;
            frame.skipSkeleton = false;
            frame.format = PartitionFormat.PARQUET;
            setFramePartitionFrameState(requiresMaterialization);
            frame.parquetMetaDecoder = reenterParquetDecoder;
            frame.rowGroupIndex = targetGroup;
            frame.rowGroupLo = rowGroupLo;
            frame.rowGroupHi = rowGroupHi;
            frame.partitionIndex = reenterPartitionIndex;
            // Update cache to avoid re-scanning skipped row groups on next call
            cachedRowGroupIndex = targetGroup;
            cachedRowGroupStartRow = targetGroupStart;
            return frame;
        }

        // All row groups were skipped
        this.reenterPartitionFrame = false;
        return null;
    }

    private TableReaderPageFrame emitPendingParquetSlice(ParquetMetaFileReader metadata) {
        long sLo = filterState.nextSliceLo();
        final long sHi = filterState.nextSliceHi();
        filterState.advanceSlice();
        if (isParquetPrefixCapped && rampFirstFrameRowCount > 0 && rampRowCount < rampFirstFrameRowCount) {
            final long localBudget = rampFirstFrameRowCount - rampRowCount;
            if (sHi - sLo > localBudget * 2L) {
                final long cut = sHi - localBudget;
                filterState.rewindAndTrimSliceHi(cut);
                sLo = cut;
            }
        }
        final int rg = pendingSliceRg;
        final long rgStart = pendingSliceRgStart;
        final long pLo = pendingSlicePartitionLo;
        final long frameLo = rgStart + sLo;
        final long frameHi = rgStart + sHi;
        if (filterState.hasPendingSlices()) {
            this.reenterPartitionLo = pLo;
            this.reenterPartitionHi = frameLo;
            this.reenterPartitionFrame = true;
        } else {
            clearPendingSlices();
            if (rgStart > pLo) {
                this.reenterPartitionLo = pLo;
                this.reenterPartitionHi = rgStart;
                this.reenterPartitionFrame = true;
            } else {
                this.reenterPartitionFrame = false;
            }
        }
        remainingRowsInInterval = frameLo - pLo;
        rampRowCount += sHi - sLo;
        frame.partitionLo = frameLo;
        frame.partitionHi = frameHi;
        frame.partitionTimestampLo = reenterPartitionTimestampLo;
        frame.partitionTimestampHi = reenterPartitionTimestampHi;
        frame.pieceShift = metadata.getRowGroupIndexRowLo(rg, rgStart) - rgStart;
        frame.skipSkeleton = false;
        frame.format = PartitionFormat.PARQUET;
        setFramePartitionFrameState(false);
        frame.parquetMetaDecoder = reenterParquetDecoder;
        frame.rowGroupIndex = rg;
        frame.rowGroupLo = (int) sLo;
        frame.rowGroupHi = (int) sHi;
        frame.partitionIndex = reenterPartitionIndex;
        cachedRowGroupIndex = rg;
        cachedRowGroupStartRow = rgStart;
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
            cachedRowGroupIndex = -1;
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
