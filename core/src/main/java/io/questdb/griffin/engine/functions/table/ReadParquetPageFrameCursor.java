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

package io.questdb.griffin.engine.functions.table;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.read.IoParquetFile;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerWrapper;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.vm.MemoryCARWImpl;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.engine.functions.table.ParquetFooterCache.CachedParquetFile;
import io.questdb.griffin.engine.table.ParquetFilterState;
import io.questdb.griffin.engine.table.ParquetRowGroupFilter;
import io.questdb.griffin.engine.table.PushdownFilterCondition;
import io.questdb.griffin.engine.table.TablePageFrameCursor;
import io.questdb.griffin.engine.table.parquet.ParquetFileDecoder;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.engine.functions.table.ReadParquetRecordCursor.canProjectMetadata;

/**
 * Page frame cursor for parallel read_parquet() SQL function.
 */
public class ReadParquetPageFrameCursor implements PageFrameCursor {
    private static final long DEFAULT_GAP_BYTES = 64L << 10;
    private static final Log LOG = LogFactory.getLog(ReadParquetPageFrameCursor.class);
    private static final Runnable NOOP_LISTENER = () -> {
    };
    private final ColumnMapping columnMapping = new ColumnMapping();
    private final ParquetFileDecoder decoder;
    private final FilesFacade ff;
    private final DirectLongList filterList;
    private final MemoryCARWImpl filterValues;
    private final ReadParquetPageFrame frame = new ReadParquetPageFrame();
    private final Path ioPath = new Path();
    private final boolean isBinaryAsString;
    private final RecordMetadata metadata;
    private final DirectLongList pendingSlices = new DirectLongList(16, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
    private final DirectIntList projectedParquetCols = new DirectIntList(16, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
    private final @Nullable ObjList<PushdownFilterCondition> pushdownFilterConditions;
    private final DirectLongList tmpPruneRanges = new DirectLongList(16, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
    private final DirectLongList tmpSliceRanges = new DirectLongList(16, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
    private int activeWorkers = 1;
    private @Nullable SqlExecutionCircuitBreakerWrapper circuitBreaker;
    private @Nullable ObjList<PushdownFilterCondition> combinedConditions;
    private @Nullable DirectLongList combinedFilterList;
    private @Nullable MemoryCARWImpl combinedFilterValues;
    private long currentRgStartRow;
    private @Nullable IntList dynamicConditionIndexes;
    private long dynamicFilterBufEnd;
    private @Nullable TablePageFrameCursor.DynamicRowGroupListener dynamicRowGroupListener;
    private @Nullable DirectLongList dynamicSingleFilterScratch;
    private int dynamicStaticConditionCount;
    private int dynamicStaticEntryCount;
    private long filterBufEnd;
    private long gapBytes = DEFAULT_GAP_BYTES;
    private @Nullable IoParquetFile ioFile;
    private boolean isBatchEngine;
    private boolean isDynamicFilterListPrepared;
    private boolean isFilterListPrepared;
    private boolean isParquetPrefixCapped;
    private boolean isReenteringRowGroup;
    private @Nullable CachedParquetFile mappedPages;
    private int parquetPageIndexMinSliceRows = ParquetMetaFileReader.DEFAULT_MIN_SLICE_ROWS;
    private int pendingSliceCursor;
    private int pendingSliceRg = -1;
    private long pendingSliceRgStart;
    private int rampFirstFrameRowCount;
    private long rampRowCount;
    private int reenterRowGroupLo;
    private int reenterRowGroupSize;
    private long rowCount;
    private int rowGroupCount;
    private @Nullable DirectLongList rfPageFilters;
    private int rfPageInputCount;
    private @Nullable IntList rfPageSourceIndexes;
    private @Nullable DirectLongList rfPageStatsBuf;
    private @Nullable TablePageFrameCursor.DynamicPageStatsListener rfPageStatsListener;
    private long skippedRowGroups;
    private @Nullable CachedParquetFile unreleasedPages;

    public ReadParquetPageFrameCursor(FilesFacade ff, RecordMetadata metadata, @Nullable ObjList<PushdownFilterCondition> pushdownFilterConditions) {
        this(ff, metadata, pushdownFilterConditions, false);
    }

    public ReadParquetPageFrameCursor(
            FilesFacade ff,
            RecordMetadata metadata,
            @Nullable ObjList<PushdownFilterCondition> pushdownFilterConditions,
            boolean isBinaryAsString
    ) {
        this.ff = ff;
        this.metadata = metadata;
        this.isBinaryAsString = isBinaryAsString;
        this.decoder = new ParquetFileDecoder();
        this.pushdownFilterConditions = pushdownFilterConditions;
        if (pushdownFilterConditions != null && pushdownFilterConditions.size() > 0) {
            this.filterList = new DirectLongList(
                    (long) pushdownFilterConditions.size() * ParquetRowGroupFilter.LONGS_PER_FILTER,
                    MemoryTag.NATIVE_PARQUET_PARTITION_DECODER,
                    true
            );
            this.filterValues = new MemoryCARWImpl(
                    ParquetRowGroupFilter.FILTER_BUFFER_PAGE_SIZE,
                    ParquetRowGroupFilter.FILTER_BUFFER_MAX_PAGES,
                    MemoryTag.NATIVE_PARQUET_PARTITION_DECODER
            );
        } else {
            this.filterList = null;
            this.filterValues = null;
        }
    }

    @Override
    public void calculateSize(RecordCursor.Counter counter) {
        counter.add(rowCount - frame.partitionHi);
    }

    @Override
    public void close() {
        Misc.free(decoder);
        Misc.free(filterList);
        Misc.free(filterValues);
        combinedFilterList = Misc.free(combinedFilterList);
        combinedFilterValues = Misc.free(combinedFilterValues);
        dynamicSingleFilterScratch = Misc.free(dynamicSingleFilterScratch);
        if (combinedConditions != null) {
            combinedConditions.clear();
        }
        if (dynamicConditionIndexes != null) {
            dynamicConditionIndexes.clear();
        }
        dynamicStaticConditionCount = 0;
        dynamicStaticEntryCount = 0;
        dynamicFilterBufEnd = 0;
        isDynamicFilterListPrepared = false;
        dynamicRowGroupListener = null;
        rfPageFilters = Misc.free(rfPageFilters);
        rfPageStatsBuf = Misc.free(rfPageStatsBuf);
        if (rfPageSourceIndexes != null) {
            rfPageSourceIndexes.clear();
        }
        rfPageStatsListener = null;
        rfPageInputCount = 0;
        Misc.free(pendingSlices);
        Misc.free(projectedParquetCols);
        Misc.free(tmpPruneRanges);
        Misc.free(tmpSliceRanges);
        pendingSliceCursor = 0;
        pendingSliceRg = -1;
        if (circuitBreaker != null) {
            circuitBreaker.clear();
        }
        circuitBreaker = Misc.free(circuitBreaker);
        Throwable failure = closeIoFile(null);
        failure = Misc.freeBestEffort(failure, ioPath);
        try {
            closeMappedPages();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    public @Nullable BufferOwner getMappedPages() {
        return mappedPages;
    }

    private @Nullable Throwable closeIoFile(@Nullable Throwable failure) {
        if (ioFile != null) {
            final IoParquetFile file = ioFile;
            ioFile = null;
            if (file.isOpen()) {
                try {
                    file.release();
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
            try {
                file.closePath();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        return failure;
    }

    private void closeMappedPages() {
        if (mappedPages != null) {
            assert unreleasedPages == null;
            final CachedParquetFile pages = mappedPages;
            mappedPages = null;
            final Throwable failure = pages.release(null);
            if (failure != null && pages.hasResources()) {
                unreleasedPages = pages;
            }
            CairoException.rethrowCleanupFailure(failure);
        } else if (unreleasedPages != null) {
            final CachedParquetFile pages = unreleasedPages;
            final Throwable failure = pages.free(null);
            if (!pages.hasResources()) {
                unreleasedPages = null;
            }
            CairoException.rethrowCleanupFailure(failure);
        }
    }

    @Override
    public ColumnMapping getColumnMapping() {
        return columnMapping;
    }

    @Override
    public long getRemainingRowsInInterval() {
        return 0L;
    }

    @Override
    public long getSkippedRowGroups() {
        return skippedRowGroups;
    }

    @Override
    public StaticSymbolTable getSymbolTable(int columnIndex) {
        return null;
    }

    @Override
    public boolean hasActivePushdownFilter() {
        return (pushdownFilterConditions != null && pushdownFilterConditions.size() > 0)
                || isDynamicFilterListPrepared
                || hasRfPageFilters();
    }

    private boolean hasRfPageFilters() {
        return rfPageFilters != null && rfPageFilters.size() > 0;
    }

    public void setDynamicPageFilters(
            @Nullable IntList scanCols,
            @Nullable IntList columnTypes,
            @Nullable LongList rfHandles,
            @Nullable TablePageFrameCursor.DynamicPageStatsListener listener
    ) {
        if (scanCols == null || scanCols.size() == 0 || columnTypes == null || rfHandles == null) {
            if (rfPageFilters != null) {
                rfPageFilters.clear();
            }
            if (rfPageSourceIndexes != null) {
                rfPageSourceIndexes.clear();
            }
            rfPageStatsListener = null;
            rfPageInputCount = 0;
            return;
        }
        final int n = scanCols.size();
        if (rfPageFilters == null) {
            rfPageFilters = new DirectLongList(2L * n, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
        }
        rfPageFilters.reopen();
        rfPageFilters.clear();
        if (rfPageStatsBuf == null) {
            rfPageStatsBuf = new DirectLongList(2L * n, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
        }
        rfPageStatsBuf.reopen();
        rfPageStatsBuf.clear();
        rfPageStatsBuf.ensureCapacity(2L * n);
        if (rfPageSourceIndexes == null) {
            rfPageSourceIndexes = new IntList(n);
        } else {
            rfPageSourceIndexes.clear();
        }
        rfPageStatsListener = listener;
        rfPageInputCount = n;
        final int parquetColCount = decoder.getColumnCount();
        for (int i = 0; i < n; i++) {
            final int scanCol = scanCols.getQuick(i);
            final int pqCol = scanCol >= 0 && scanCol < columnMapping.getColumnCount()
                    ? columnMapping.getColumnIndex(scanCol)
                    : -1;
            if (pqCol < 0 || pqCol >= parquetColCount) {
                continue;
            }
            final int scanType = ColumnType.setDesignatedTimestampBit(columnTypes.getQuick(i), false);
            final int pqType = ColumnType.setDesignatedTimestampBit(decoder.getColumnType(pqCol), false);
            final int effectiveType = isBinaryAsString && pqType == ColumnType.BINARY && scanType == ColumnType.VARCHAR
                    ? ColumnType.VARCHAR
                    : pqType;
            if (!ParquetFilterState.isRfStatsTypeCompatible(effectiveType, scanType)) {
                continue;
            }
            rfPageFilters.add((pqCol & 0xFFFF_FFFFL) | ((long) effectiveType << 32));
            rfPageFilters.add(rfHandles.getQuick(i));
            rfPageSourceIndexes.add(i);
        }
    }

    public void setDynamicPushdownConditions(
            @Nullable ObjList<PushdownFilterCondition> dynamicConditions,
            @Nullable TablePageFrameCursor.DynamicRowGroupListener listener
    ) {
        if (dynamicConditions == null || dynamicConditions.size() == 0) {
            isDynamicFilterListPrepared = false;
            dynamicRowGroupListener = null;
            dynamicStaticConditionCount = 0;
            dynamicStaticEntryCount = 0;
            dynamicFilterBufEnd = 0;
            if (combinedConditions != null) {
                combinedConditions.clear();
            }
            return;
        }
        final int staticCount = pushdownFilterConditions != null ? pushdownFilterConditions.size() : 0;
        final int totalCount = staticCount + dynamicConditions.size();
        if (combinedConditions == null) {
            combinedConditions = new ObjList<>(totalCount);
        } else {
            combinedConditions.clear();
        }
        if (staticCount > 0) {
            combinedConditions.addAll(pushdownFilterConditions);
        }
        combinedConditions.addAll(dynamicConditions);
        if (combinedFilterList == null) {
            combinedFilterList = new DirectLongList(
                    (long) totalCount * ParquetRowGroupFilter.LONGS_PER_FILTER,
                    MemoryTag.NATIVE_PARQUET_PARTITION_DECODER,
                    true
            );
        }
        if (combinedFilterValues == null) {
            combinedFilterValues = new MemoryCARWImpl(
                    ParquetRowGroupFilter.FILTER_BUFFER_PAGE_SIZE,
                    ParquetRowGroupFilter.FILTER_BUFFER_MAX_PAGES,
                    MemoryTag.NATIVE_PARQUET_PARTITION_DECODER
            );
        }
        if (dynamicConditionIndexes == null) {
            dynamicConditionIndexes = new IntList(totalCount);
        }
        if (dynamicSingleFilterScratch == null) {
            dynamicSingleFilterScratch = new DirectLongList(
                    ParquetRowGroupFilter.LONGS_PER_FILTER,
                    MemoryTag.NATIVE_PARQUET_PARTITION_DECODER,
                    true
            );
        }
        dynamicStaticConditionCount = staticCount;
        dynamicRowGroupListener = listener;
        isDynamicFilterListPrepared = ParquetRowGroupFilter.prepareFilterList(
                decoder.metadata(),
                combinedConditions,
                combinedFilterList,
                combinedFilterValues,
                false,
                dynamicConditionIndexes,
                isBinaryAsString
        );
        if (isDynamicFilterListPrepared) {
            dynamicFilterBufEnd = combinedFilterValues.getAddress() + combinedFilterValues.getAppendOffset();
            int staticEntries = 0;
            for (int i = 0, n = dynamicConditionIndexes.size(); i < n; i++) {
                if (dynamicConditionIndexes.getQuick(i) < staticCount) {
                    staticEntries++;
                }
            }
            dynamicStaticEntryCount = staticEntries;
        } else {
            dynamicFilterBufEnd = 0;
            dynamicStaticEntryCount = 0;
        }
    }

    @Override
    public boolean isExternal() {
        return true;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return null;
    }

    @Override
    public @Nullable PageFrame next(long skipTarget) {
        if (pendingSliceCursor < pendingSlices.size()) {
            return emitPendingSlice();
        }
        if (isReenteringRowGroup) {
            final int rowGroupLo = reenterRowGroupLo;
            final int rowGroupHi = reenterRowGroupSize;
            isReenteringRowGroup = false;
            frame.rowGroupLo = rowGroupLo;
            frame.rowGroupHi = rowGroupHi;
            frame.partitionLo = frame.partitionHi;
            frame.partitionHi = frame.partitionLo + (rowGroupHi - rowGroupLo);
            rampRowCount += rowGroupHi - rowGroupLo;
            return frame;
        }
        while (true) {
            if (circuitBreaker != null) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            final int rowGroupIndex = ++frame.rowGroupIndex;
            if (rowGroupIndex >= rowGroupCount) {
                return null;
            }

            final int rgSize = decoder.metadata().getRowGroupSize(rowGroupIndex);
            final long rgStart = currentRgStartRow;
            currentRgStartRow += rgSize;

            if (hasRfPageFilters()) {
                final DirectLongList staticList = isFilterListPrepared ? filterList : null;
                final long staticEnd = isFilterListPrepared ? filterBufEnd : 0;
                final int code = decoder.canSkipRowGroupWithRf(rowGroupIndex, null, 0, staticList, staticEnd, rfPageFilters);
                if (code == -1) {
                    ParquetRowGroupFilter.recordRowGroupSkipped();
                    skippedRowGroups++;
                    frame.partitionHi = currentRgStartRow;
                    continue;
                }
                if (code >= 0) {
                    if (rfPageStatsListener != null && rfPageSourceIndexes != null && code < rfPageSourceIndexes.size()) {
                        rfPageStatsListener.onDynamicRowGroupByRfIndex(rfPageSourceIndexes.getQuick(code));
                    }
                    skippedRowGroups++;
                    frame.partitionHi = currentRgStartRow;
                    continue;
                }
                final boolean hasUnmatchedDynamic = isDynamicFilterListPrepared
                        && (rfPageSourceIndexes == null || rfPageSourceIndexes.size() < rfPageInputCount);
                if (hasUnmatchedDynamic) {
                    if (ParquetRowGroupFilter.canSkipRowGroupWithDynamic(
                            rowGroupIndex,
                            decoder,
                            combinedFilterList,
                            dynamicFilterBufEnd,
                            dynamicStaticEntryCount,
                            dynamicConditionIndexes,
                            dynamicStaticConditionCount,
                            dynamicSingleFilterScratch,
                            dynamicRowGroupListener
                    )) {
                        skippedRowGroups++;
                        frame.partitionHi = currentRgStartRow;
                        continue;
                    }
                } else if (rfPageStatsListener != null) {
                    rfPageStatsListener.onDynamicRowGroupByRfIndex(-1);
                }
            } else if (isDynamicFilterListPrepared) {
                if (ParquetRowGroupFilter.canSkipRowGroupWithDynamic(
                        rowGroupIndex,
                        decoder,
                        combinedFilterList,
                        dynamicFilterBufEnd,
                        dynamicStaticEntryCount,
                        dynamicConditionIndexes,
                        dynamicStaticConditionCount,
                        dynamicSingleFilterScratch,
                        dynamicRowGroupListener
                )) {
                    skippedRowGroups++;
                    frame.partitionHi = currentRgStartRow;
                    continue;
                }
            } else if (isFilterListPrepared && ParquetRowGroupFilter.canSkipRowGroup(
                    rowGroupIndex,
                    decoder,
                    filterList,
                    filterBufEnd
            )) {
                skippedRowGroups++;
                frame.partitionHi = currentRgStartRow;
                continue;
            }

            if (isBatchEngine) {
                if (prepareBatchSlices(rowGroupIndex, rgSize)) {
                    pendingSliceRg = rowGroupIndex;
                    pendingSliceRgStart = rgStart;
                    return emitPendingSlice();
                }
                frame.partitionHi = currentRgStartRow;
                continue;
            }

            int rowGroupHi = rgSize;
            if (isParquetPrefixCapped && rampFirstFrameRowCount > 0 && rampRowCount < rampFirstFrameRowCount) {
                final long localBudget = rampFirstFrameRowCount - rampRowCount;
                if (rgSize > localBudget * 2L) {
                    rowGroupHi = (int) localBudget;
                    isReenteringRowGroup = true;
                    reenterRowGroupLo = rowGroupHi;
                    reenterRowGroupSize = rgSize;
                }
            }
            frame.rowGroupLo = 0;
            frame.rowGroupHi = rowGroupHi;
            frame.partitionLo = rgStart;
            frame.partitionHi = rgStart + rowGroupHi;
            rampRowCount += rowGroupHi;
            return frame;
        }
    }

    private PageFrame emitPendingSlice() {
        final long sLo = pendingSlices.get(pendingSliceCursor);
        long sHi = pendingSlices.get(pendingSliceCursor + 1);
        pendingSliceCursor += 2;
        if (isParquetPrefixCapped && rampFirstFrameRowCount > 0 && rampRowCount < rampFirstFrameRowCount) {
            final long localBudget = rampFirstFrameRowCount - rampRowCount;
            if (sHi - sLo > localBudget * 2L) {
                final long cut = sLo + localBudget;
                pendingSliceCursor -= 2;
                pendingSlices.set(pendingSliceCursor, cut);
                sHi = cut;
            }
        }
        frame.rowGroupIndex = pendingSliceRg;
        frame.rowGroupLo = (int) sLo;
        frame.rowGroupHi = (int) sHi;
        frame.partitionLo = pendingSliceRgStart + sLo;
        frame.partitionHi = pendingSliceRgStart + sHi;
        rampRowCount += sHi - sLo;
        if (pendingSliceCursor >= pendingSlices.size()) {
            pendingSlices.clear();
            pendingSliceCursor = 0;
            pendingSliceRg = -1;
        }
        return frame;
    }

    private boolean prepareBatchSlices(int rowGroupIndex, int rgSize) {
        pendingSlices.clear();
        pendingSliceCursor = 0;
        if (rgSize <= 0) {
            return false;
        }
        int pruneCount = -1;
        if (mappedPages != null && hasRfPageFilters()) {
            final DirectLongList staticList = isFilterListPrepared ? filterList : null;
            final long staticEnd = isFilterListPrepared ? filterBufEnd : 0;
            pruneCount = decoder.pruneRowGroupPagesWithRf(
                    rowGroupIndex,
                    staticList,
                    staticEnd,
                    rfPageFilters,
                    rfPageStatsBuf,
                    tmpPruneRanges
            );
            reportDynamicPageStats();
            if (pruneCount == 0) {
                return false;
            }
        } else if (mappedPages != null) {
            final DirectLongList activeFilters = isDynamicFilterListPrepared
                    ? combinedFilterList
                    : (isFilterListPrepared ? filterList : null);
            final long activeBufEnd = isDynamicFilterListPrepared ? dynamicFilterBufEnd : filterBufEnd;
            if (activeFilters != null) {
                pruneCount = decoder.pruneRowGroupPages(rowGroupIndex, activeFilters, activeBufEnd, tmpPruneRanges);
                if (pruneCount == 0) {
                    return false;
                }
            }
        }
        final int minSlice = parquetPageIndexMinSliceRows;
        final boolean canSlice = mappedPages != null && activeWorkers > 1 && rowGroupCount < activeWorkers * 2;
        if (pruneCount < 0) {
            appendBatchInterval(rowGroupIndex, 0, rgSize, canSlice, minSlice);
        } else {
            for (int i = 0; i < pruneCount; i++) {
                final long lo = Math.max(0L, tmpPruneRanges.get(2L * i));
                final long hi = Math.min(rgSize, tmpPruneRanges.get(2L * i + 1));
                if (lo < hi) {
                    appendBatchInterval(rowGroupIndex, lo, hi, canSlice, minSlice);
                }
            }
        }
        return pendingSlices.size() > 0;
    }

    private void reportDynamicPageStats() {
        if (rfPageStatsListener != null && rfPageSourceIndexes != null && rfPageStatsBuf != null) {
            final int m = rfPageSourceIndexes.size();
            if (rfPageStatsBuf.size() >= 2L * m) {
                for (int k = 0; k < m; k++) {
                    final long pruned = rfPageStatsBuf.get(2L * k);
                    final long total = rfPageStatsBuf.get(2L * k + 1);
                    if (total > 0) {
                        rfPageStatsListener.onDynamicPageStats(rfPageSourceIndexes.getQuick(k), pruned, total);
                    }
                }
            }
        }
    }

    private void appendBatchInterval(int rowGroupIndex, long ivLo, long ivHi, boolean canSlice, int minSlice) {
        final long span = ivHi - ivLo;
        if (canSlice && span >= 2L * minSlice) {
            final int targetSlices = (int) Math.min(activeWorkers * 2L, span / minSlice);
            final int sliceCount = decoder.computeRgPageSlices(
                    rowGroupIndex,
                    projectedParquetCols,
                    (int) ivLo,
                    (int) ivHi,
                    targetSlices,
                    minSlice,
                    tmpSliceRanges
            );
            if (sliceCount > 0) {
                for (int s = 0; s < sliceCount; s++) {
                    pendingSlices.add(tmpSliceRanges.get(2L * s));
                    pendingSlices.add(tmpSliceRanges.get(2L * s + 1));
                }
                return;
            }
        }
        pendingSlices.add(ivLo);
        pendingSlices.add(ivHi);
    }

    public void of(LPSZ path, SqlExecutionContext executionContext) throws SqlException {
        of(path, executionContext, true);
    }

    public void of(
            LPSZ path,
            SqlExecutionContext executionContext,
            boolean isRecompileOnOversizedAllowed
    ) throws SqlException {
        // Reopen the file, it could have changed
        Misc.free(decoder);
        CairoException.rethrowCleanupFailure(closeIoFile(null));
        closeMappedPages();
        final CairoEngine engine = executionContext.getCairoEngine();
        final SqlExecutionCircuitBreaker sourceBreaker = executionContext.getCircuitBreaker();
        sourceBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        if (circuitBreaker == null && engine != null) {
            circuitBreaker = new SqlExecutionCircuitBreakerWrapper(engine, engine.getConfiguration().getCircuitBreakerConfiguration());
        }
        if (circuitBreaker != null) {
            circuitBreaker.init(sourceBreaker);
        }
        final ParquetFooterCache footerCache = engine != null ? engine.getParquetFooterCache() : null;
        try {
            mappedPages = ParquetFooterCache.openSmallSnapshot(footerCache, ff, path, LOG);
            if (mappedPages != null) {
                decoder.of(mappedPages.getDecoder());
            } else {
                if (!isRecompileOnOversizedAllowed) {
                    throw CairoException.nonCritical()
                            .put("parquet file exceeds page-frame snapshot size limit [path=").put(path)
                            .put(", maxBytes=").put(ParquetFooterCache.getMaxSnapshotFileBytes())
                            .put(']');
                }
                // File exceeds the bounded snapshot cap: stream row groups via pread extents
                // so parallel page-frame execution stays bounded without mapping external files.
                ioPath.of(path);
                final IoParquetFile file = new IoParquetFile(ff, NOOP_LISTENER);
                ioFile = file;
                if (!file.open(ioPath, false, null, footerCache)) {
                    throw CairoException.critical(0)
                            .put("could not open parquet file for explicit IO [path=").put(path).put(']');
                }
                file.checkOpen();
                gapBytes = engine != null ? engine.getConfiguration().getBatchReadLateGapBytes() : DEFAULT_GAP_BYTES;
                decoder.ofIoFile(file, gapBytes);
            }
            columnMapping.clear();
            if (!canProjectMetadata(metadata, decoder, null, columnMapping, isBinaryAsString)) {
                // We need to recompile the factory as the Parquet metadata has changed.
                throw TableReferenceOutOfDateException.of(path);
            }
        } catch (Throwable th) {
            Misc.freeBestEffort(th, decoder);
            closeIoFile(th);
            if (mappedPages != null) {
                assert unreleasedPages == null;
                final CachedParquetFile pages = mappedPages;
                mappedPages = null;
                final Throwable releaseFailure = pages.release(null);
                if (releaseFailure != null) {
                    Misc.foldCleanupFailure(th, releaseFailure);
                    if (pages.hasResources()) {
                        unreleasedPages = pages;
                    }
                }
            }
            throw th;
        }
        this.rowCount = decoder.metadata().getRowCount();
        this.isBatchEngine = executionContext.getQueryEngine() == QueryEngine.BATCH;
        this.activeWorkers = executionContext.getSharedQueryWorkerCount();
        this.parquetPageIndexMinSliceRows = engine != null
                ? engine.getConfiguration().getParquetPageIndexMinSliceRows()
                : ParquetMetaFileReader.DEFAULT_MIN_SLICE_ROWS;
        if (this.isBatchEngine) {
            pendingSlices.reopen();
            projectedParquetCols.reopen();
            tmpPruneRanges.reopen();
            tmpSliceRanges.reopen();
            projectedParquetCols.clear();
            for (int i = 0, n = columnMapping.getColumnCount(); i < n; i++) {
                final int pqCol = columnMapping.getColumnIndex(i);
                if (pqCol >= 0) {
                    projectedParquetCols.add(pqCol);
                }
            }
        }
        isFilterListPrepared = false;
        isDynamicFilterListPrepared = false;
        dynamicRowGroupListener = null;
        if (rfPageFilters != null) {
            rfPageFilters.clear();
        }
        if (rfPageSourceIndexes != null) {
            rfPageSourceIndexes.clear();
        }
        rfPageStatsListener = null;
        rfPageInputCount = 0;
        this.rowGroupCount = decoder.metadata().getRowGroupCount();
        if (pushdownFilterConditions != null) {
            for (int i = 0, n = pushdownFilterConditions.size(); i < n; ++i) {
                pushdownFilterConditions.getQuick(i).init(executionContext);
            }
            isFilterListPrepared = filterList != null && ParquetRowGroupFilter.prepareFilterList(
                    decoder.metadata(),
                    pushdownFilterConditions,
                    filterList,
                    filterValues,
                    // read_parquet() projects external files by name; resolve by name too.
                    false,
                    null,
                    isBinaryAsString
            );
            if (isFilterListPrepared) {
                filterBufEnd = filterValues.getAddress() + filterValues.getAppendOffset();
            } else {
                filterBufEnd = 0;
            }
        }

        this.rampFirstFrameRowCount = 0;
        this.isParquetPrefixCapped = false;
        toTop();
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
    public long size() {
        return rowCount;
    }

    @Override
    public boolean supportsSizeCalculation() {
        return true;
    }

    @Override
    public void toTop() {
        rampRowCount = 0;
        skippedRowGroups = 0;
        currentRgStartRow = 0;
        pendingSlices.clear();
        pendingSliceCursor = 0;
        pendingSliceRg = -1;
        isReenteringRowGroup = false;
        reenterRowGroupLo = 0;
        reenterRowGroupSize = 0;
        frame.clear();
    }

    private class ReadParquetPageFrame implements PageFrame, Mutable {
        private long partitionHi;
        private long partitionLo;
        private int rowGroupHi;
        private int rowGroupIndex;
        private int rowGroupLo;

        @Override
        public void clear() {
            rowGroupIndex = -1;
            rowGroupLo = 0;
            rowGroupHi = 0;
            partitionLo = 0;
            partitionHi = 0;
        }

        @Override
        public long getAuxPageAddress(int columnIndex) {
            return 0;
        }

        @Override
        public long getAuxPageSize(int columnIndex) {
            return 0;
        }

        @Override
        public int getColumnCount() {
            return columnMapping.getColumnCount();
        }

        @Override
        public byte getFormat() {
            return PartitionFormat.PARQUET;
        }

        @Override
        public IndexReader getIndexReader(int columnIndex, int direction) {
            return null;
        }

        @Override
        public long getPageAddress(int columnIndex) {
            return 0;
        }

        @Override
        public long getPageSize(int columnIndex) {
            return 0;
        }

        @Override
        public ParquetFileDecoder getParquetDecoder() {
            return decoder;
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
        public long getPartitionHi() {
            return partitionHi;
        }

        @Override
        public int getPartitionIndex() {
            return 0;
        }

        @Override
        public long getPartitionLo() {
            return partitionLo;
        }
    }
}
