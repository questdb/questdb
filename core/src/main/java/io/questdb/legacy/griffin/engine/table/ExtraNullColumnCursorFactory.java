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

package io.questdb.legacy.griffin.engine.table;

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.EmptySymbolMapReader;
import io.questdb.cairo.ReaderScanProfile;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.DataSource;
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
import io.questdb.griffin.engine.table.ExtraNullColumnRecord;
import io.questdb.griffin.engine.table.TablePageFrameCursor;
import io.questdb.griffin.engine.table.parquet.ParquetDecoder;
import io.questdb.jit.CompiledFilter;
import io.questdb.legacy.cairo.sql.LegacyRecordCursorFactory;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

public final class ExtraNullColumnCursorFactory extends AbstractRecordCursorFactory implements LegacyRecordCursorFactory {
    private final RecordCursorFactory base;
    private final int columnSplit;
    private final ExtraNullColumnRecordCursor cursor;
    // Per spliced column, the type tag of its empty value (ColumnType.UNDEFINED for NULL), parallel
    // to emptyValues. Null exactly when emptyValues is null.
    @Nullable
    private final IntList emptyValueTypes;
    // Per spliced column, the raw bits of the empty value that getBool(), getDouble() or getLong()
    // reports; null means every spliced column is NULL. Both lists are immutable after
    // construction, so every record, cursor and worker shares them read-only.
    @Nullable
    private final LongList emptyValues;
    private ExtraNullColumnPageFrameCursor pageFrameCursor;
    private ExtraNullColumnTablePageFrameCursor tablePageFrameCursor;
    private ExtraNullColumnTimeFrameCursor timeFrameCursor;

    public ExtraNullColumnCursorFactory(RecordMetadata metadata, int columnSplit, RecordCursorFactory base) {
        this(metadata, columnSplit, base, null, null);
    }

    public ExtraNullColumnCursorFactory(
            RecordMetadata metadata,
            int columnSplit,
            RecordCursorFactory base,
            @Nullable LongList emptyValues,
            @Nullable IntList emptyValueTypes
    ) {
        super(metadata);
        assert (emptyValues == null) == (emptyValueTypes == null);
        assert emptyValues == null || (emptyValues.size() == metadata.getColumnCount() - columnSplit
                && emptyValueTypes.size() == emptyValues.size());
        assert emptyValueTypes == null || hasEmptyValueTypesOfMetadata(metadata, columnSplit, emptyValueTypes);
        this.base = base;
        this.columnSplit = columnSplit;
        this.emptyValues = emptyValues;
        this.emptyValueTypes = emptyValueTypes;
        this.cursor = new ExtraNullColumnRecordCursor(columnSplit, base.recordCursorSupportsRandomAccess(), emptyValues, emptyValueTypes);
    }

    @Override
    public boolean followedOrderByAdvice() {
        return base.followedOrderByAdvice();
    }

    @Override
    public RecordCursorFactory getBaseFactory() {
        return base;
    }

    @Nullable
    public ObjList<Function> getBindVarFunctions() {
        return LegacyRecordCursorFactory.getBindVarFunctions(base);
    }

    @Nullable
    public MemoryCARW getBindVarMemory() {
        return LegacyRecordCursorFactory.getBindVarMemory(base);
    }

    @Override
    public CompiledFilter getCompiledFilter() {
        return LegacyRecordCursorFactory.getCompiledFilter(base);
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        final RecordCursor baseCursor = base.getCursor(executionContext);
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
        // Page frames can only report NULL for the spliced columns, see supportsPageFrameCursor().
        assert emptyValues == null;
        final PageFrameCursor baseCursor = base.getPageFrameCursor(executionContext, order);
        try {
            // Claim only what the base provides: a table base keeps the TablePageFrameCursor
            // surface (parallel hash-join row-count checks and live-view routing read its table
            // reader and interval filter), while a non-table base such as read_parquet() - whose
            // page-frame cursor is a plain PageFrameCursor - gets a plain null-padding wrapper
            // instead of a getTableReader()/hasIntervalFilter()/toPartition() contract it cannot
            // honor.
            if (baseCursor instanceof TablePageFrameCursor tableBaseCursor) {
                if (tablePageFrameCursor == null) {
                    tablePageFrameCursor = new ExtraNullColumnTablePageFrameCursor(columnSplit, getMetadata().getColumnCount());
                }
                return tablePageFrameCursor.wrap(tableBaseCursor);
            }
            if (pageFrameCursor == null) {
                pageFrameCursor = new ExtraNullColumnPageFrameCursor(columnSplit, getMetadata().getColumnCount());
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
    public TimeFrameCursor getTimeFrameCursor(SqlExecutionContext executionContext) throws SqlException {
        TimeFrameCursor baseCursor = base.getTimeFrameCursor(executionContext);
        if (timeFrameCursor == null) {
            timeFrameCursor = new ExtraNullColumnTimeFrameCursor(columnSplit, base.recordCursorSupportsRandomAccess(), getMetadata().getTimestampIndex(), emptyValues, emptyValueTypes);
        }
        return timeFrameCursor.of(baseCursor);
    }

    @Override
    public void halfClose() {
        LegacyRecordCursorFactory.halfClose(base);
    }

    @Override
    public boolean implementsLimit() {
        return base.implementsLimit();
    }

    @Override
    public boolean isStableAcrossRewinds() {
        return base.isStableAcrossRewinds();
    }

    @Override
    public boolean recordCursorSupportsLongTopK(int columnIndex) {
        // Only the master columns below the split exist in the base. The spliced columns
        // come from this factory's own records, so the base cannot answer for them.
        return columnIndex < columnSplit && base.recordCursorSupportsLongTopK(columnIndex);
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return base.recordCursorSupportsRandomAccess();
    }

    @Override
    public boolean supportsConcurrentTimeFrameCursor() {
        // The concurrent time-frame cursor reads every column from page-frame memory, and page
        // frames carry no memory for the spliced columns. Only the record-based time-frame cursor
        // from getTimeFrameCursor() can serve their NULL and empty values.
        return false;
    }

    @Override
    public boolean supportsPageFrameCursor() {
        // Page frames carry no memory for the spliced columns, so they can only report NULL.
        // The empty values exist only in the records.
        return emptyValues == null && base.supportsPageFrameCursor();
    }

    @Override
    public boolean supportsReversePageFrameCursor() {
        return emptyValues == null && base.supportsReversePageFrameCursor();
    }

    @Override
    public boolean supportsReversePageFrameScan() {
        return emptyValues == null && base.supportsReversePageFrameScan();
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
        sink.type(emptyValues != null ? "ExtraEmptyValueColumnRecord" : "ExtraNullColumnRecord");
        sink.child(base);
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
    }

    // Spliced column k holds the empty value of the aggregate that metadata column columnSplit + k
    // describes, so every typed empty value must match that column's type.
    private static boolean hasEmptyValueTypesOfMetadata(RecordMetadata metadata, int columnSplit, IntList emptyValueTypes) {
        for (int k = 0, n = emptyValueTypes.size(); k < n; k++) {
            final int typeTag = emptyValueTypes.getQuick(k);
            if (typeTag != ColumnType.UNDEFINED && typeTag != ColumnType.tagOf(metadata.getColumnType(columnSplit + k))) {
                return false;
            }
        }
        return true;
    }

    private static class ExtraNullColumnPageFrame implements PageFrame {
        private final int columnCount;
        private final int columnSplit;
        private PageFrame baseFrame;

        private ExtraNullColumnPageFrame(int columnSplit, int columnCount) {
            this.columnSplit = columnSplit;
            this.columnCount = columnCount;
        }

        @Override
        public long getAuxPageAddress(int columnIndex) {
            return columnIndex < columnSplit ? baseFrame.getAuxPageAddress(columnIndex) : 0;
        }

        @Override
        public long getAuxPageSize(int columnIndex) {
            return columnIndex < columnSplit ? baseFrame.getAuxPageSize(columnIndex) : 0;
        }

        @Override
        public int getColumnCount() {
            return columnCount;
        }

        @Override
        public byte getColumnSource(int columnIndex) {
            // Below the split columns delegate 1:1 to the base (so a covered base
            // column still reports COVERED and drives the worker covered-decode
            // arm); the synthetic null-padding columns above the split are DIRECT.
            return columnIndex < columnSplit ? baseFrame.getColumnSource(columnIndex) : DataSource.DIRECT;
        }

        @Override
        public int getCoveredIncludeIndex(int columnIndex) {
            // Per-column: below the split delegate to the base; synthetic null
            // columns above the split have no sidecar include index.
            return columnIndex < columnSplit ? baseFrame.getCoveredIncludeIndex(columnIndex) : -1;
        }

        @Override
        public int[] getCoveredIncludeIndices() {
            // Per-frame set of sidecar columns to decode -- pass through to base.
            return baseFrame.getCoveredIncludeIndices();
        }

        @Override
        public int getCoveredKey() {
            // Per-frame resolved WHERE symbol key -- pass through to base.
            return baseFrame.getCoveredKey();
        }

        @Override
        public long getCoveredRowHi() {
            // Per-frame base row range -- pass through to base.
            return baseFrame.getCoveredRowHi();
        }

        @Override
        public long getCoveredRowLo() {
            // Per-frame base row range -- pass through to base.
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
            return columnIndex < columnSplit ? baseFrame.getIndexReader(columnIndex, direction) : null;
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
            return columnIndex < columnSplit ? baseFrame.getPageAddress(columnIndex) : 0;
        }

        @Override
        public long getPageSize(int columnIndex) {
            return columnIndex < columnSplit ? baseFrame.getPageSize(columnIndex) : 0;
        }

        @Override
        public long getPageTop(int columnIndex) {
            return columnIndex < columnSplit ? baseFrame.getPageTop(columnIndex) : 0;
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

        public ExtraNullColumnPageFrame of(PageFrame basePageFrame) {
            this.baseFrame = basePageFrame;
            return this;
        }
    }

    /**
     * Pads the base page-frame cursor with synthetic null columns above the split. Claims only
     * the plain {@link PageFrameCursor} surface, so it can sit over any base (e.g.
     * read_parquet()). When the base cursor is a {@link TablePageFrameCursor}, the factory hands
     * out {@link ExtraNullColumnTablePageFrameCursor} instead so parents that downcast to the
     * table surface keep working.
     */
    private static class ExtraNullColumnPageFrameCursor implements PageFrameCursor {
        private final int columnCount;
        private final ColumnMapping columnMapping = new ColumnMapping();
        private final int columnSplit;
        private final ExtraNullColumnPageFrame pageFrame;
        private PageFrameCursor baseCursor;

        private ExtraNullColumnPageFrameCursor(int columnSplit, int columnCount) {
            this.pageFrame = new ExtraNullColumnPageFrame(columnSplit, columnCount);
            this.columnCount = columnCount;
            this.columnSplit = columnSplit;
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
            return columnIndex < columnSplit ? baseCursor.getSymbolTable(columnIndex) : EmptySymbolMapReader.INSTANCE;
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
            return columnIndex < columnSplit ? baseCursor.newSymbolTable(columnIndex) : EmptySymbolMapReader.INSTANCE;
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

        private ExtraNullColumnPageFrameCursor wrap(PageFrameCursor baseCursor) {
            this.baseCursor = baseCursor;
            // The mapping must stay parallel with this cursor's metadata: every consumer
            // (PageFrameAddressCache, PageFrameMemoryPool.resolveParquetColumn,
            // SelectedPageFrameCursor.wrap) indexes it by query column. The base only
            // maps its own columnSplit columns, so the synthetic null columns above the
            // split need entries of their own. They belong to no reader, writer or
            // parquet column, so all three indexes are -1: columnIdToParquetIdx keys are
            // never negative, which leaves the column undecoded with page address 0. That
            // address reads as NULL, matching the record in NULL mode. A factory with
            // empty values reports no page-frame support (supportsPageFrameCursor()).
            columnMapping.copyFrom(baseCursor.getColumnMapping());
            assert columnMapping.getColumnCount() == columnSplit
                    : "base column mapping must cover exactly the split columns";
            for (int i = columnMapping.getColumnCount(); i < columnCount; i++) {
                columnMapping.addColumn(-1, -1, -1);
            }
            return this;
        }
    }

    /**
     * The null-padding wrapper over a table base: extends the plain wrapper with the
     * {@link TablePageFrameCursor} surface, delegating the table-specific methods to the typed
     * base cursor. The factory hands this wrapper out only when the base cursor is a
     * {@link TablePageFrameCursor}, so no cast can fail.
     */
    private static final class ExtraNullColumnTablePageFrameCursor extends ExtraNullColumnPageFrameCursor implements TablePageFrameCursor {
        private TablePageFrameCursor tableBaseCursor;

        private ExtraNullColumnTablePageFrameCursor(int columnSplit, int columnCount) {
            super(columnSplit, columnCount);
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

        private ExtraNullColumnTablePageFrameCursor wrap(TablePageFrameCursor baseCursor) {
            this.tableBaseCursor = baseCursor;
            super.wrap(baseCursor);
            return this;
        }
    }

    public static final class ExtraNullColumnTimeFrameCursor implements TimeFrameCursor {
        private final int columnSplit;
        private final ExtraNullColumnRecord recordA;
        private final ExtraNullColumnRecord recordB;
        private final int selectedTimestampIndex;
        private TimeFrameCursor baseCursor;

        public ExtraNullColumnTimeFrameCursor(
                int columnSplit,
                boolean supportsRandomAccess,
                int selectedTimestampIndex,
                @Nullable LongList emptyValues,
                @Nullable IntList emptyValueTypes
        ) {
            this.selectedTimestampIndex = selectedTimestampIndex;
            this.recordA = ExtraNullColumnRecordCursor.newRecord(columnSplit, emptyValues, emptyValueTypes);
            if (supportsRandomAccess) {
                this.recordB = ExtraNullColumnRecordCursor.newRecord(columnSplit, emptyValues, emptyValueTypes);
            } else {
                this.recordB = null;
            }
            this.columnSplit = columnSplit;
        }

        @Override
        public void close() {
            baseCursor = Misc.free(baseCursor);
        }

        @Override
        public IndexReader getIndexReaderForCurrentFrame(int columnIndex, int direction) {
            return columnIndex < columnSplit
                    ? baseCursor.getIndexReaderForCurrentFrame(columnIndex, direction)
                    : null;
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
            return columnIndex < columnSplit ? baseCursor.getSymbolTable(columnIndex) : EmptySymbolMapReader.INSTANCE;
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
            return columnIndex < columnSplit ? baseCursor.newSymbolTable(columnIndex) : EmptySymbolMapReader.INSTANCE;
        }

        @Override
        public boolean next() {
            return baseCursor.next();
        }

        public ExtraNullColumnTimeFrameCursor of(TimeFrameCursor baseCursor) {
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
            record = ((ExtraNullColumnRecord) record).getBaseRecord();
            baseCursor.recordAt(record, rowId);
        }

        @Override
        public void recordAt(Record record, int frameIndex, long rowIndex) {
            record = ((ExtraNullColumnRecord) record).getBaseRecord();
            baseCursor.recordAt(record, frameIndex, rowIndex);
        }

        @Override
        public void recordAtRowIndex(Record record, long rowIndex) {
            record = ((ExtraNullColumnRecord) record).getBaseRecord();
            baseCursor.recordAtRowIndex(record, rowIndex);
        }

        @Override
        public boolean recordAtSourceRow(Record record, long sourceRowRef, long timestamp) {
            return baseCursor.recordAtSourceRow(
                    ((ExtraNullColumnRecord) record).getBaseRecord(),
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
