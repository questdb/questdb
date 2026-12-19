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

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.ReaderScanProfile;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.PartitionFrameCursor;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.TimeFrame;
import io.questdb.cairo.sql.TimeFrameCursor;
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.parquet.ParquetDecoder;
import io.questdb.jit.CompiledFilter;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

public final class SelectedRecordCursorFactory extends AbstractRecordCursorFactory {
    private final RecordCursorFactory base;
    private final IntList columnCrossIndex;
    private final SelectedRecordCursor cursor;
    private final boolean needsProjection;
    private SelectedPageFrameCursor pageFrameCursor;
    private ObjList<SelectedRecordCursor> sharedCursors;
    private SelectedTablePageFrameCursor tablePageFrameCursor;
    private SelectedTimeFrameCursor timeFrameCursor;

    public SelectedRecordCursorFactory(RecordMetadata metadata, IntList columnCrossIndex, RecordCursorFactory base) {
        super(metadata);
        this.base = base;
        this.columnCrossIndex = columnCrossIndex;
        this.cursor = new SelectedRecordCursor(columnCrossIndex, base.recordCursorSupportsRandomAccess());
        // True when the cursor must wrap its base to expose only the projected columns.
        // isCrossedIndex covers reorder; the size check covers drop-only-with-identity-mapping
        // (kept columns are at base[0..size-1]). Without the size check, page frame consumers
        // that iterate by base columnMapping size would walk past the projected metadata.
        this.needsProjection = isCrossedIndex(columnCrossIndex)
                || columnCrossIndex.size() != base.getMetadata().getColumnCount();
    }

    public static boolean isCrossedIndex(IntList columnCrossIndex) {
        for (int i = 0, n = columnCrossIndex.size(); i < n; i++) {
            if (columnCrossIndex.get(i) != i) {
                return true;
            }
        }
        return false;
    }

    @Override
    public boolean canPeelForTopK() {
        return true;
    }

    @Override
    public boolean followedOrderByAdvice() {
        return base.followedOrderByAdvice();
    }

    @Override
    public RecordCursorFactory getBaseFactory() {
        return base;
    }

    // Pure column re-mapping: stability is exactly the base's.
    @Override
    public boolean isNonDeterministic() {
        return base.isNonDeterministic();
    }

    @Override
    public boolean isStableAcrossRewinds() {
        return base.isStableAcrossRewinds();
    }

    @Override
    public boolean isStableWithinExecution() {
        return base.isStableWithinExecution();
    }

    // to be used in combination with compiled filter
    @Nullable
    public ObjList<Function> getBindVarFunctions() {
        return base.getBindVarFunctions();
    }

    // to be used in combination with compiled filter
    @Nullable
    public MemoryCARW getBindVarMemory() {
        return base.getBindVarMemory();
    }

    @Override
    public IntList getColumnCrossIndex() {
        return columnCrossIndex;
    }

    @Override
    public CompiledFilter getCompiledFilter() {
        return base.getCompiledFilter();
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        final RecordCursor baseCursor = base.getCursor(executionContext);
        if (!needsProjection) {
            return baseCursor;
        }
        try {
            cursor.of(baseCursor);
            return cursor;
        } catch (Throwable th) {
            cursor.close();
            throw th;
        }
    }

    @Override
    public Function getFilter() {
        return base.getFilter();
    }

    @Override
    public PageFrameCursor getPageFrameCursor(SqlExecutionContext executionContext, int order) throws SqlException {
        final PageFrameCursor baseCursor = base.getPageFrameCursor(executionContext, order);
        if (baseCursor == null || !needsProjection) {
            return baseCursor;
        }
        try {
            // Claim only what the base provides: a table base keeps the TablePageFrameCursor
            // surface (parents such as the horizon joins downcast to it), while a non-table
            // base such as read_parquet() - whose page-frame cursor is a plain PageFrameCursor -
            // gets a plain projection wrapper instead of a getTableReader()/hasIntervalFilter()/
            // toPartition() contract it cannot honor.
            if (baseCursor instanceof TablePageFrameCursor tableBaseCursor) {
                if (tablePageFrameCursor == null) {
                    tablePageFrameCursor = new SelectedTablePageFrameCursor(columnCrossIndex);
                }
                return tablePageFrameCursor.wrap(tableBaseCursor);
            }
            if (pageFrameCursor == null) {
                pageFrameCursor = new SelectedPageFrameCursor(columnCrossIndex);
            }
            return pageFrameCursor.wrap(baseCursor);
        } catch (Throwable th) {
            Misc.free(baseCursor);
            throw th;
        }
    }

    @Override
    public int getScanDirection() {
        return base.getScanDirection();
    }

    @Override
    public RecordCursorFactory getTailWindowBase() {
        return base;
    }

    @Override
    public RecordCursor getSharedCursor(SqlExecutionContext executionContext, int sharedId) throws SqlException {
        if (!needsProjection) {
            return base.getSharedCursor(executionContext, sharedId);
        }
        if (sharedCursors == null) {
            sharedCursors = new ObjList<>();
        }
        int idx = sharedId - 1;
        SelectedRecordCursor shared = sharedCursors.getQuiet(idx);
        if (shared == null) {
            shared = new SelectedRecordCursor(columnCrossIndex, base.recordCursorSupportsRandomAccess());
            sharedCursors.extendAndSet(idx, shared);
        }
        shared.of(base.getSharedCursor(executionContext, sharedId));
        return shared;
    }

    @Override
    public TimeFrameCursor getTimeFrameCursor(SqlExecutionContext executionContext) throws SqlException {
        TimeFrameCursor baseCursor = base.getTimeFrameCursor(executionContext);
        if (baseCursor == null || !needsProjection) {
            return baseCursor;
        }
        if (timeFrameCursor == null) {
            timeFrameCursor = new SelectedTimeFrameCursor(columnCrossIndex, base.recordCursorSupportsRandomAccess(), getMetadata().getTimestampIndex());
        }
        return timeFrameCursor.of(baseCursor);
    }

    @Override
    public void halfClose() {
        base.halfClose();
    }

    // The column the metadata marks as the timestamp must pass through the base's own timestamp: a timestamp(col)
    // claim over another column of the base marks a column that may hold NULL in rows of any order.
    @Override
    public boolean hasTableScanTimestamp() {
        final int timestampIndex = getMetadata().getTimestampIndex();
        return timestampIndex > -1
                && columnCrossIndex.getQuick(timestampIndex) == base.getMetadata().getTimestampIndex()
                && base.hasTableScanTimestamp();
    }

    @Override
    public boolean implementsLimit() {
        return base.implementsLimit();
    }

    @Override
    public boolean isProjection() {
        return true;
    }

    @Override
    public ConcurrentTimeFrameCursor newTimeFrameCursor() {
        ConcurrentTimeFrameCursor baseCursor = base.newTimeFrameCursor();
        if (baseCursor == null || !needsProjection) {
            return baseCursor;
        }
        return new SelectedConcurrentTimeFrameCursor(baseCursor, getMetadata().getTimestampIndex());
    }

    @Override
    public boolean recordCursorSupportsLongTopK(int columnIndex) {
        if (columnIndex < 0 || columnIndex >= columnCrossIndex.size()) {
            return false;
        }
        return base.recordCursorSupportsLongTopK(columnCrossIndex.getQuick(columnIndex));
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return base.recordCursorSupportsRandomAccess();
    }

    @Override
    public RecordCursorFactory rewrapOverTopK(RecordCursorFactory topK, RecordMetadata orderedMetadata) {
        RecordCursorFactory rewrappedBase = base.rewrapOverTopK(topK, base.getMetadata());
        // Shares columnCrossIndex with the orphaned wrapper. Per the
        // RecordCursorFactory.rewrapOverTopK contract, the caller must not close the orphan;
        // its state has transferred here. Same precedent as the AsOf and LatestBy peels.
        return new SelectedRecordCursorFactory(orderedMetadata, columnCrossIndex, rewrappedBase);
    }

    @Override
    public boolean supportsConcurrentTimeFrameCursor() {
        return base.supportsConcurrentTimeFrameCursor();
    }

    @Override
    public boolean supportsPageFrameCursor() {
        return base.supportsPageFrameCursor();
    }

    @Override
    public boolean supportsReversePageFrameCursor() {
        return base.supportsReversePageFrameCursor();
    }

    @Override
    public boolean supportsReversePageFrameScan() {
        return base.supportsReversePageFrameScan();
    }

    @Override
    public boolean supportsSharedCursors() {
        return base.supportsSharedCursors();
    }

    @Override
    public boolean supportsTimeFrameCursor() {
        return base.supportsTimeFrameCursor();
    }

    @Override
    public boolean supportsUpdateRowId(TableToken tableToken) {
        return base.supportsUpdateRowId(tableToken);
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("SelectedRecord");
        sink.child(base);
    }

    @Override
    public int translateOrderByColumnToBase(int projectedIndex) {
        if (projectedIndex < 0 || projectedIndex >= columnCrossIndex.size()) {
            return -1;
        }
        return base.translateOrderByColumnToBase(columnCrossIndex.getQuick(projectedIndex));
    }

    @Override
    public boolean usesCompiledFilter() {
        return base.usesCompiledFilter();
    }

    @Override
    public boolean usesIndex() {
        return base.usesIndex();
    }

    @Override
    protected void _close() {
        base.close();
        Misc.clear(sharedCursors);
    }

    // This wrapper handles column remapping for ConcurrentTimeFrameCursor when a
    // SelectedRecordCursorFactory wraps another factory. Column remapping for symbol
    // tables and page frame data is handled by SelectedPageFrameCursor (which wraps
    // the delegate's frameCursor). This wrapper only needs to:
    // 1. Override getTimestampIndex() to return the selected timestamp index.
    // 2. Pass the selected timestamp index to the delegate via of() so that
    //    ConcurrentTimeFrameCursorImpl.open() reads timestamps from the correct
    //    position in the logically-remapped address cache.
    // Record data access works correctly without wrapping because the address cache
    // is populated with SelectedPageFrame data (logically-indexed), and the join code
    // accesses it using logical column indices from the selected metadata.
    static final class SelectedConcurrentTimeFrameCursor implements ConcurrentTimeFrameCursor {
        private final ConcurrentTimeFrameCursor delegate;
        private final int selectedTimestampIndex;

        SelectedConcurrentTimeFrameCursor(
                ConcurrentTimeFrameCursor delegate,
                int selectedTimestampIndex
        ) {
            this.delegate = delegate;
            this.selectedTimestampIndex = selectedTimestampIndex;
        }

        @Override
        public void close() {
            delegate.close();
        }

        @Override
        public Record getRecord() {
            return delegate.getRecord();
        }

        @Override
        public StaticSymbolTable getSymbolTable(int columnIndex) {
            return delegate.getSymbolTable(columnIndex);
        }

        @Override
        public TimeFrame getTimeFrame() {
            return delegate.getTimeFrame();
        }

        @Override
        public int getTimestampIndex() {
            return selectedTimestampIndex;
        }

        @Override
        public void jumpTo(int frameIndex) {
            delegate.jumpTo(frameIndex);
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return delegate.newSymbolTable(columnIndex);
        }

        @Override
        public boolean next() {
            return delegate.next();
        }

        @Override
        public ConcurrentTimeFrameCursor of(
                ConcurrentTimeFrameState sharedState,
                TablePageFrameCursor frameCursor,
                int timestampIndex
        ) {
            delegate.of(sharedState, frameCursor, selectedTimestampIndex);
            return this;
        }

        @Override
        public long open() {
            return delegate.open();
        }

        @Override
        public boolean prev() {
            return delegate.prev();
        }

        @Override
        public void recordAt(Record record, long rowId) {
            delegate.recordAt(record, rowId);
        }

        @Override
        public void recordAt(Record record, int frameIndex, long rowIndex) {
            delegate.recordAt(record, frameIndex, rowIndex);
        }

        @Override
        public void recordAtRowIndex(Record record, long rowIndex) {
            delegate.recordAtRowIndex(record, rowIndex);
        }

        @Override
        public void seekEstimate(long timestamp) {
            delegate.seekEstimate(timestamp);
        }

        @Override
        public void setParquetDecodeHint(ParquetDecodeHint hint) {
            delegate.setParquetDecodeHint(hint);
        }

        @Override
        public void toTop() {
            delegate.toTop();
        }
    }

    private static class SelectedPageFrame implements PageFrame {
        private final IntList columnCrossIndex;
        private PageFrame baseFrame;

        private SelectedPageFrame(IntList columnCrossIndex) {
            this.columnCrossIndex = columnCrossIndex;
        }

        @Override
        public long getAuxPageAddress(int columnIndex) {
            return baseFrame.getAuxPageAddress(columnCrossIndex.getQuick(columnIndex));
        }

        @Override
        public long getAuxPageSize(int columnIndex) {
            return baseFrame.getAuxPageSize(columnCrossIndex.getQuick(columnIndex));
        }

        @Override
        public int getColumnCount() {
            return columnCrossIndex.size();
        }

        @Override
        public byte getColumnSource(int columnIndex) {
            // Per-column source must be remapped through the projection so that a
            // projected covered column still reports COVERED (and a non-covered
            // base column reports DIRECT). Without this the projection wrapper
            // would report the PageFrame default (DIRECT) for every column and
            // PageFrameAddressCache.add would record the frame as non-covered,
            // no-op'ing the worker covered-decode arm.
            return baseFrame.getColumnSource(columnCrossIndex.getQuick(columnIndex));
        }

        @Override
        public int getCoveredIncludeIndex(int columnIndex) {
            // PER-COLUMN remap: the include (sidecar) index a covered column
            // decodes from must follow the projected column space so the
            // worker-decoded covered buffers line up with the projected columns.
            return baseFrame.getCoveredIncludeIndex(columnCrossIndex.getQuick(columnIndex));
        }

        @Override
        public int[] getCoveredIncludeIndices() {
            // Per-frame set of sidecar columns to decode -- pass through.
            return baseFrame.getCoveredIncludeIndices();
        }

        @Override
        public int getCoveredKey() {
            // Per-frame resolved WHERE symbol key -- pass through.
            return baseFrame.getCoveredKey();
        }

        @Override
        public long getCoveredRowHi() {
            // Per-frame base row range -- pass through.
            return baseFrame.getCoveredRowHi();
        }

        @Override
        public long getCoveredRowLo() {
            // Per-frame base row range -- pass through.
            return baseFrame.getCoveredRowLo();
        }

        @Override
        public long getDedupKeyPage(int key, int cell) {
            return baseFrame.getDedupKeyPage(key, cell);
        }

        @Override
        public int getDedupKeyPageCount() {
            return baseFrame.getDedupKeyPageCount();
        }

        @Override
        public long getDesignatedTimestampPageAddress() {
            return baseFrame.getDesignatedTimestampPageAddress();
        }

        @Override
        public long getDesignatedTimestampPageSize() {
            return baseFrame.getDesignatedTimestampPageSize();
        }

        @Override
        public long getDesignatedTimestampPageTop() {
            return baseFrame.getDesignatedTimestampPageTop();
        }

        @Override
        public byte getFormat() {
            return baseFrame.getFormat();
        }

        @Override
        public IndexReader getIndexReader(int columnIndex, int direction) {
            return baseFrame.getIndexReader(columnCrossIndex.getQuick(columnIndex), direction);
        }

        @Override
        public long getIndexRowHi() {
            return baseFrame.getIndexRowHi();
        }

        @Override
        public long getIndexRowLo() {
            return baseFrame.getIndexRowLo();
        }

        @Override
        public long getPageAddress(int columnIndex) {
            return baseFrame.getPageAddress(columnCrossIndex.getQuick(columnIndex));
        }

        @Override
        public long getPageSize(int columnIndex) {
            return baseFrame.getPageSize(columnCrossIndex.getQuick(columnIndex));
        }

        @Override
        public long getPageTop(int columnIndex) {
            return baseFrame.getPageTop(columnCrossIndex.getQuick(columnIndex));
        }

        @Override
        public ParquetDecoder getParquetDecoder() {
            return baseFrame.getParquetDecoder();
        }

        @Override
        public int getParquetRowGroup() {
            return baseFrame.getParquetRowGroup();
        }

        @Override
        public int getParquetRowGroupHi() {
            return baseFrame.getParquetRowGroupHi();
        }

        @Override
        public int getParquetRowGroupLo() {
            return baseFrame.getParquetRowGroupLo();
        }

        @Override
        public long getPartitionFrameRowHi() {
            return baseFrame.getPartitionFrameRowHi();
        }

        @Override
        public long getPartitionFrameRowLo() {
            return baseFrame.getPartitionFrameRowLo();
        }

        @Override
        public long getPartitionFrameState() {
            return baseFrame.getPartitionFrameState();
        }

        @Override
        public long getPartitionHi() {
            return baseFrame.getPartitionHi();
        }

        @Override
        public int getPartitionIndex() {
            return baseFrame.getPartitionIndex();
        }

        @Override
        public long getPartitionLo() {
            return baseFrame.getPartitionLo();
        }

        @Override
        public long getResolvedRowCount() {
            return baseFrame.getResolvedRowCount();
        }

        @Override
        public long getRowCountHi() {
            return baseFrame.getRowCountHi();
        }

        @Override
        public long getRowCountLo() {
            return baseFrame.getRowCountLo();
        }

        @Override
        public boolean isSkipSkeleton() {
            return baseFrame.isSkipSkeleton();
        }

        public SelectedPageFrame of(PageFrame basePageFrame) {
            this.baseFrame = basePageFrame;
            return this;
        }
    }

    /**
     * Projects the base page-frame cursor through the crossed column index. Claims only the
     * plain {@link PageFrameCursor} surface, so it can sit over any base (e.g. read_parquet()).
     * When the base cursor is a {@link TablePageFrameCursor}, the factory hands out
     * {@link SelectedTablePageFrameCursor} instead so parents that downcast to the table
     * surface keep working.
     */
    private static class SelectedPageFrameCursor implements PageFrameCursor {
        private final IntList columnCrossIndex;
        private final ColumnMapping columnMapping = new ColumnMapping();
        private final SelectedPageFrame pageFrame;
        private PageFrameCursor baseCursor;

        private SelectedPageFrameCursor(IntList columnCrossIndex) {
            this.columnCrossIndex = columnCrossIndex;
            this.pageFrame = new SelectedPageFrame(columnCrossIndex);
        }

        @Override
        public void calculateSize(RecordCursor.Counter counter) {
            baseCursor.calculateSize(counter);
        }

        @Override
        public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, RecordCursor.Counter counter) {
            baseCursor.calculateSize(circuitBreaker, counter);
        }

        @Override
        public void close() {
            baseCursor = Misc.free(baseCursor);
        }

        @Override
        public ColumnMapping getColumnMapping() {
            return columnMapping;
        }

        @Override
        public long getRemainingRowsInInterval() {
            return baseCursor.getRemainingRowsInInterval();
        }

        @Override
        public StaticSymbolTable getSymbolTable(int columnIndex) {
            return baseCursor.getSymbolTable(columnCrossIndex.getQuick(columnIndex));
        }

        @Override
        public boolean hasActivePushdownFilter() {
            return baseCursor.hasActivePushdownFilter();
        }

        @Override
        public boolean hasCustomFrames() {
            return baseCursor.hasCustomFrames();
        }

        @Override
        public boolean hasInexactFrames() {
            return baseCursor.hasInexactFrames();
        }

        @Override
        public boolean isExternal() {
            return baseCursor.isExternal();
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return baseCursor.newSymbolTable(columnCrossIndex.getQuick(columnIndex));
        }

        @Override
        public @Nullable PageFrame next(long skipTarget) {
            PageFrame baseFrame = baseCursor.next(skipTarget);
            return baseFrame != null ? pageFrame.of(baseFrame) : null;
        }

        @Override
        public void rampUpFrameSizes(int firstFrameRowCount) {
            baseCursor.rampUpFrameSizes(firstFrameRowCount);
        }

        @Override
        public void rampUpFrameSizes(int firstFrameRowCount, boolean isParquetPrefixCapped) {
            baseCursor.rampUpFrameSizes(firstFrameRowCount, isParquetPrefixCapped);
        }

        @Override
        public void releaseConsumedFrames() {
            baseCursor.releaseConsumedFrames();
        }

        @Override
        public void releaseOpenPartitions() {
            baseCursor.releaseOpenPartitions();
        }

        @Override
        public void setScanProfile(ReaderScanProfile profile) {
            baseCursor.setScanProfile(profile);
        }

        @Override
        public long size() {
            return baseCursor.size();
        }

        @Override
        public long sizeEstimate() {
            return baseCursor.sizeEstimate();
        }

        @Override
        public long sizeUpperBound() {
            return baseCursor.sizeUpperBound();
        }

        @Override
        public boolean supportsSizeCalculation() {
            return baseCursor.supportsSizeCalculation();
        }

        @Override
        public void toTop() {
            baseCursor.toTop();
        }

        private SelectedPageFrameCursor wrap(PageFrameCursor baseCursor) {
            this.baseCursor = baseCursor;
            // Project the base column mapping through columnCrossIndex so that this cursor's
            // mapping stays parallel with the projected metadata. Page frame consumers like
            // PageFrameAddressCache assume mapping[i] corresponds to metadata column i.
            final ColumnMapping baseMapping = baseCursor.getColumnMapping();
            columnMapping.clear();
            // Delta merging needs the designated timestamp even when the projection omits it.
            columnMapping.setTimestamp(
                    baseMapping.getTimestampColumnIndex(),
                    baseMapping.getTimestampWriterIndex(),
                    baseMapping.getTimestampType()
            );
            for (int i = 0, n = columnCrossIndex.size(); i < n; i++) {
                final int basePos = columnCrossIndex.getQuick(i);
                columnMapping.addColumn(
                        baseMapping.getColumnIndex(basePos),
                        baseMapping.getWriterIndex(basePos),
                        baseMapping.getOriginalWriterIndex(basePos)
                );
            }
            return this;
        }
    }

    /**
     * The projection wrapper over a table base: extends the plain projection with the
     * {@link TablePageFrameCursor} surface, delegating the table-specific methods to the typed
     * base cursor. The factory hands this wrapper out only when the base cursor is a
     * {@link TablePageFrameCursor}, so no cast can fail.
     */
    private static final class SelectedTablePageFrameCursor extends SelectedPageFrameCursor implements TablePageFrameCursor {
        private TablePageFrameCursor tableBaseCursor;

        private SelectedTablePageFrameCursor(IntList columnCrossIndex) {
            super(columnCrossIndex);
        }

        @Override
        public void close() {
            tableBaseCursor = null;
            super.close();
        }

        @Override
        public TableReader getTableReader() {
            return tableBaseCursor.getTableReader();
        }

        @Override
        public boolean hasIntervalFilter() {
            return tableBaseCursor.hasIntervalFilter();
        }

        // This wrapper is initialized via wrap(TablePageFrameCursor), not via of(PartitionFrameCursor, ...).
        // The base factory's getPageFrameCursor() handles partition-level initialization internally,
        // then we wrap the already-initialized result.
        @Override
        public TablePageFrameCursor of(SqlExecutionContext executionContext, PartitionFrameCursor partitionFrameCursor) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void toPartition(int partitionIndex) {
            tableBaseCursor.toPartition(partitionIndex);
        }

        private SelectedTablePageFrameCursor wrap(TablePageFrameCursor baseCursor) {
            this.tableBaseCursor = baseCursor;
            super.wrap(baseCursor);
            return this;
        }
    }

    public static final class SelectedTimeFrameCursor implements TimeFrameCursor {
        private final IntList columnCrossIndex;
        private final SelectedRecord recordA;
        private final SelectedRecord recordB;
        private final int selectedTimestampIndex;
        private TimeFrameCursor baseCursor;

        public SelectedTimeFrameCursor(IntList columnCrossIndex, boolean supportsRandomAccess, int selectedTimestampIndex) {
            this.columnCrossIndex = columnCrossIndex;
            this.selectedTimestampIndex = selectedTimestampIndex;
            this.recordA = new SelectedRecord(columnCrossIndex);
            if (supportsRandomAccess) {
                this.recordB = new SelectedRecord(columnCrossIndex);
            } else {
                this.recordB = null;
            }
        }

        @Override
        public void close() {
            baseCursor = Misc.free(baseCursor);
        }

        @Override
        public IndexReader getIndexReaderForCurrentFrame(int columnIndex, int direction) {
            return baseCursor.getIndexReaderForCurrentFrame(columnCrossIndex.getQuick(columnIndex), direction);
        }

        @Override
        public long getIndexRowLoForCurrentFrame() {
            return baseCursor.getIndexRowLoForCurrentFrame();
        }

        @Override
        public Record getRecord() {
            return recordA;
        }

        @Override
        public Record getRecordB() {
            if (recordB != null) {
                return recordB;
            }
            throw new UnsupportedOperationException();
        }

        @Override
        public StaticSymbolTable getSymbolTable(int columnIndex) {
            return baseCursor.getSymbolTable(columnCrossIndex.getQuick(columnIndex));
        }

        @Override
        public TimeFrame getTimeFrame() {
            return baseCursor.getTimeFrame();
        }

        @Override
        public int getTimestampIndex() {
            return selectedTimestampIndex;
        }

        @Override
        public void jumpTo(int frameIndex) {
            baseCursor.jumpTo(frameIndex);
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return baseCursor.newSymbolTable(columnCrossIndex.getQuick(columnIndex));
        }

        @Override
        public boolean next() {
            return baseCursor.next();
        }

        public SelectedTimeFrameCursor of(TimeFrameCursor baseCursor) {
            this.baseCursor = baseCursor;
            recordA.of(baseCursor.getRecord());
            if (recordB != null) {
                recordB.of(baseCursor.getRecordB());
            }
            return this;
        }

        @Override
        public long open() {
            return baseCursor.open();
        }

        @Override
        public boolean prev() {
            return baseCursor.prev();
        }

        @Override
        public void recordAt(Record record, long rowId) {
            record = ((SelectedRecord) record).getBaseRecord();
            baseCursor.recordAt(record, rowId);
        }

        @Override
        public void recordAt(Record record, int frameIndex, long rowIndex) {
            record = ((SelectedRecord) record).getBaseRecord();
            baseCursor.recordAt(record, frameIndex, rowIndex);
        }

        @Override
        public void recordAtRowIndex(Record record, long rowIndex) {
            record = ((SelectedRecord) record).getBaseRecord();
            baseCursor.recordAtRowIndex(record, rowIndex);
        }

        @Override
        public boolean recordAtSourceRow(Record record, long sourceRowRef, long timestamp) {
            return baseCursor.recordAtSourceRow(
                    ((SelectedRecord) record).getBaseRecord(),
                    sourceRowRef,
                    timestamp
            );
        }

        @Override
        public void seekEstimate(long timestamp) {
            baseCursor.seekEstimate(timestamp);
        }

        @Override
        public void setParquetDecodeHint(ParquetDecodeHint hint) {
            baseCursor.setParquetDecodeHint(hint);
        }

        @Override
        public void toTop() {
            baseCursor.toTop();
        }
    }
}
