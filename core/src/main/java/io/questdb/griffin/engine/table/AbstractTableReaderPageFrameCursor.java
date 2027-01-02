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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypeDriver;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableReaderMetadata;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.PartitionFrame;
import io.questdb.cairo.sql.PartitionFrameCursor;
import io.questdb.cairo.sql.PartitionFrameState;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.vm.MemoryCARWImpl;
import io.questdb.cairo.vm.NullMemoryCMR;
import io.questdb.cairo.vm.api.MemoryR;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

abstract class AbstractTableReaderPageFrameCursor implements TablePageFrameCursor {
    protected final int columnCount;
    protected final IntList columnIndexes;
    protected final ColumnMapping columnMapping = new ColumnMapping();
    protected final LongList columnPageAddresses = new LongList();
    protected final LongList columnPageTops = new LongList();
    protected final IntList columnSizeShifts;
    // Reader column indexes of the non-timestamp dedup keys, and their pages for the current
    // custom-decode window as PageFrame.DEDUP_KEY_PAGE_CELLS longs per key.
    protected final IntList dedupKeyColumns = new IntList();
    protected final LongList dedupKeyPages = new LongList();
    protected final DirectLongList filterList;
    protected final MemoryCARWImpl filterValues;
    protected final TableReaderPageFrame frame = new TableReaderPageFrame();
    protected final LongList pageSizes = new LongList();
    protected final @Nullable ObjList<PushdownFilterCondition> pushdownFilterConditions;
    protected final int sharedQueryWorkerCount;
    protected long cachedBaseRowStart;
    protected int cachedRowGroupIndex;
    protected long cachedRowGroupStartRow;
    protected long filterBufEnd = -1;
    // When true, cap the leading Parquet row group's first frame to the remaining rampFirstFrameRowCount
    // prefix budget so lazy local-prefix reads do not serialize an entire large row group on one thread.
    protected boolean isParquetPrefixCapped;
    protected int pageFrameMaxRows;
    protected int pageFrameMinRows;
    protected PartitionFrameCursor partitionFrameCursor;
    protected int preparedNativeBaseWindow = -1;
    // The rows of the first frame of a ramp-up, 0 when every frame takes its regular size.
    protected int rampFirstFrameRowCount;
    // The rows of the readable frames walked since the top, which size the frames of a ramp-up.
    protected long rampRowCount;
    protected TableReader reader;
    // Per-frame row cap: a native partition frame or a parquet row group larger than this is re-entered and
    // split into several bounded frames of at most this many rows. Zero means no cap.
    protected long reenterPageFrameRowLimit;
    protected ParquetPartitionDecoder reenterParquetDecoder;
    protected byte reenterPartitionFormat;
    protected boolean reenterPartitionFrame = false; // true when the current Partition Frame is not entirely exhausted
    protected long reenterPartitionFrameState;
    protected long reenterPartitionHi;
    protected int reenterPartitionIndex;
    protected long reenterPartitionLo;
    protected long remainingRowsInInterval;
    protected long timestampPageAddress;
    protected long timestampPageSize;
    protected long timestampPageTop;

    AbstractTableReaderPageFrameCursor(
            IntList columnIndexes,
            IntList columnSizeShifts,
            @Nullable ObjList<PushdownFilterCondition> pushdownFilterConditions,
            int sharedQueryWorkerCount
    ) {
        this.columnIndexes = columnIndexes;
        this.columnSizeShifts = columnSizeShifts;
        this.columnCount = columnIndexes.size();
        this.sharedQueryWorkerCount = sharedQueryWorkerCount;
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
    public final void calculateSize(RecordCursor.Counter counter) {
        partitionFrameCursor.calculateSize(counter);
    }

    @Override
    public final void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, RecordCursor.Counter counter) {
        partitionFrameCursor.calculateSize(circuitBreaker, counter);
    }

    @Override
    public final void close() {
        partitionFrameCursor = Misc.free(partitionFrameCursor);
        Misc.free(filterList);
        Misc.free(filterValues);
    }

    @Override
    public final ColumnMapping getColumnMapping() {
        return columnMapping;
    }

    @Override
    public final LongList getIntervals() {
        return partitionFrameCursor != null ? partitionFrameCursor.getIntervals() : null;
    }

    @Override
    public final long getRemainingRowsInInterval() {
        return remainingRowsInInterval;
    }

    @Override
    public final StaticSymbolTable getSymbolTable(int columnIndex) {
        return reader.getSymbolTable(columnIndexes.getQuick(columnIndex));
    }

    @Override
    public final TableReader getTableReader() {
        return reader;
    }

    @Override
    public final boolean hasActivePushdownFilter() {
        return pushdownFilterConditions != null && pushdownFilterConditions.size() > 0;
    }

    @Override
    public boolean hasCustomFrames() {
        return reader.hasAnyDelta();
    }

    @Override
    public final boolean hasInexactFrames() {
        return partitionFrameCursor.hasInexactRowCount();
    }

    @Override
    public final boolean hasIntervalFilter() {
        return partitionFrameCursor != null && partitionFrameCursor.hasIntervalFilter();
    }

    @Override
    public final SymbolTable newSymbolTable(int columnIndex) {
        return reader.newSymbolTable(columnIndexes.getQuick(columnIndex));
    }

    @Override
    public final TablePageFrameCursor of(SqlExecutionContext executionContext, PartitionFrameCursor partitionFrameCursor) throws SqlException {
        this.partitionFrameCursor = partitionFrameCursor;
        this.reader = partitionFrameCursor.getTableReader();
        TablePageFrameCursor.buildColumnMapping(columnMapping, columnIndexes, reader.getMetadata());
        dedupKeyColumns.clear();
        dedupKeyPages.clear();
        this.pageFrameMinRows = executionContext.getPageFrameMinRows();
        this.pageFrameMaxRows = executionContext.getPageFrameMaxRows();
        this.rampFirstFrameRowCount = 0;
        this.isParquetPrefixCapped = false;
        if (pushdownFilterConditions != null) {
            for (int i = 0, n = pushdownFilterConditions.size(); i < n; i++) {
                pushdownFilterConditions.getQuick(i).init(executionContext);
            }
        }
        toTop();
        return this;
    }

    @Override
    public final void rampUpFrameSizes(int firstFrameRowCount) {
        rampUpFrameSizes(firstFrameRowCount, false);
    }

    @Override
    public final void rampUpFrameSizes(int firstFrameRowCount, boolean isParquetPrefixCapped) {
        assert firstFrameRowCount > 0;
        this.rampFirstFrameRowCount = firstFrameRowCount;
        this.isParquetPrefixCapped = isParquetPrefixCapped;
    }

    @Override
    public final void setPageFrameMaxRows(int maxRows) {
        pageFrameMaxRows = maxRows;
    }

    @Override
    public final long size() {
        return partitionFrameCursor.size();
    }

    @Override
    public final long sizeEstimate() {
        return partitionFrameCursor.sizeEstimate();
    }

    @Override
    public final long sizeUpperBound() {
        return partitionFrameCursor.sizeUpperBound();
    }

    @Override
    public final boolean supportsSizeCalculation() {
        return partitionFrameCursor.supportsSizeCalculation();
    }

    protected final void clearAddresses() {
        columnPageAddresses.setAll(2 * columnCount, 0);
        columnPageTops.setAll(columnCount, 0);
        pageSizes.setAll(2 * columnCount, -1);
        preparedNativeBaseWindow = -1;
        timestampPageAddress = 0;
        timestampPageSize = 0;
        timestampPageTop = 0;
        clearDedupKeyPages();
    }

    protected final void clearReenterPartitionFrameState() {
        reenterPartitionFrameState = 0;
    }

    protected final void fillNativeAddresses(int base, long physicalLo, long physicalHi) {
        for (int i = 0; i < columnCount; i++) {
            final int columnIndex = columnIndexes.getQuick(i);
            final int readerColIndex = TableReader.getPrimaryColumnIndex(base, columnIndex);
            final MemoryR colMem = reader.getColumn(readerColIndex);
            // When the entire column is NULL we make it skip the whole of the partition frame, by handing the
            // arithmetic below a top that cancels the frame's own high row exactly.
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
                    final long auxOffsetHi = columnTypeDriver.getAuxVectorSize(partitionHiAdjusted);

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
    protected final long getNativeFrameRowLimit() {
        if (rampFirstFrameRowCount > 0) {
            final int rampDivisor = Math.min(Math.max(sharedQueryWorkerCount, 1), NativeFrameBoundaries.MAX_RAMP_WORKER_DIVISOR);
            final long rampRowLimit = Math.max(rampFirstFrameRowCount, rampRowCount / rampDivisor);
            return Math.min(reenterPageFrameRowLimit, rampRowLimit);
        }
        return reenterPageFrameRowLimit;
    }

    protected final TableReaderPageFrame populateSkipSkeletonFrame(PartitionFrame partitionFrame, long lo, long hi) {
        clearReenterPartitionFrameState();
        frame.partitionIndex = reenterPartitionIndex;
        frame.partitionLo = lo;
        frame.partitionHi = hi;
        frame.pieceShift = 0;
        frame.skipSkeleton = true;
        frame.format = partitionFrame.getPartitionFormat();
        frame.rowGroupIndex = -1;
        frame.rowGroupLo = -1;
        frame.rowGroupHi = -1;
        frame.partitionFrameRowLo = -1;
        frame.partitionFrameRowHi = -1;
        final ParquetPartitionDecoder partitionDecoder = partitionFrame.getParquetMetaDecoder();
        frame.parquetMetaDecoder = frame.format == PartitionFormat.PARQUET ? partitionDecoder : null;
        frame.partitionFrameState = 0;
        return frame;
    }

    protected final void prepareNativePartitionFrameBaseColumns(int base, int window) {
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

    protected final void prepareParquetFilterList() {
        filterBufEnd = -1;
        if (filterList != null && ParquetRowGroupFilter.prepareFilterList(
                reenterParquetDecoder.metadata(),
                pushdownFilterConditions,
                filterList,
                filterValues,
                // native-table partitions: resolve the Parquet column by stable id so a
                // renamed column maps correctly despite the frozen Parquet name.
                true
        )) {
            filterBufEnd = filterValues.getAddress() + filterValues.getAppendOffset();
        }
    }

    protected final void setFramePartitionFrameState(boolean requiresMaterialization) {
        frame.partitionFrameState = requiresMaterialization ? reenterPartitionFrameState : 0;
    }

    protected final void setFrameRowBounds(int window, long logicalLo, long logicalHi, boolean requiresMaterialization) {
        frame.partitionFrameRowLo = logicalLo;
        frame.partitionFrameRowHi = logicalHi;
        if (requiresMaterialization) {
            frame.rowGroupLo = 0;
            frame.rowGroupHi = Math.toIntExact(logicalHi - logicalLo);
        } else {
            frame.rowGroupLo = TablePageFrameCursor.toWindowRow(reader, reenterPartitionIndex, window, logicalLo);
            frame.rowGroupHi = TablePageFrameCursor.toWindowRow(reader, reenterPartitionIndex, window, logicalHi);
        }
    }

    protected final void setReenterPartitionFrameState(PartitionFrame partitionFrame) {
        reenterPartitionFrameState = partitionFrame.getPartitionFrameState();
        initDedupKeyPages(reader.getMetadata(), reenterPartitionFrameState);
    }

    private void clearDedupKeyPages() {
        for (int key = 0, n = dedupKeyColumns.size(); key < n; key++) {
            final int offset = key * PageFrame.DEDUP_KEY_PAGE_CELLS;
            for (int cell = PageFrame.DEDUP_KEY_PAGE_DATA_ADDRESS; cell < PageFrame.DEDUP_KEY_PAGE_CELLS; cell++) {
                dedupKeyPages.setQuick(offset + cell, 0);
            }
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
        }
        if (ColumnType.isVarSize(reader.getMetadata().getColumnType(columnIndex))) {
            final MemoryR aux = reader.getColumn(primary + 1);
            if (aux != null && !(aux instanceof NullMemoryCMR)) {
                auxSize = aux.size();
                auxAddress = auxSize == 0 ? 0 : aux.getPageAddress(0);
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

    protected final class TableReaderPageFrame implements PageFrame {
        byte format;
        ParquetPartitionDecoder parquetMetaDecoder;
        long partitionFrameRowHi;
        long partitionFrameRowLo;
        long partitionFrameState;
        long partitionHi;
        int partitionIndex;
        long partitionLo;
        long pieceShift;
        int rowGroupHi;
        int rowGroupIndex;
        int rowGroupLo;
        boolean skipSkeleton;

        @Override
        public long getAuxPageAddress(int columnIndex) {
            return columnPageAddresses.getQuick(2 * columnIndex + 1);
        }

        @Override
        public long getAuxPageSize(int columnIndex) {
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
        public long getIndexRowHi() {
            return partitionHi + pieceShift;
        }

        @Override
        public long getIndexRowLo() {
            return partitionLo + pieceShift;
        }

        @Override
        public long getPageAddress(int columnIndex) {
            return columnPageAddresses.getQuick(2 * columnIndex);
        }

        @Override
        public long getPageSize(int columnIndex) {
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
        public long getPartitionFrameRowHi() {
            return partitionFrameRowHi;
        }

        @Override
        public long getPartitionFrameRowLo() {
            return partitionFrameRowLo;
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
