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
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.VirtualFunctionRecord;
import io.questdb.griffin.PriorityMetadata;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.columns.ColumnFunction;
import io.questdb.griffin.engine.functions.memoization.MemoizerFunction;
import io.questdb.griffin.engine.groupby.GroupByUtils;
import io.questdb.std.DirectLongLongSortedList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

public class VirtualFunctionRecordCursor implements RecordCursor {
    protected final VirtualFunctionRecord recordA;
    private final ObjList<Function> functions;
    private final int memoizerCount;
    private final ObjList<MemoizerFunction> memoizers;
    private final PriorityMetadata priorityMetadata;
    private final VirtualFunctionRecord recordB;
    private final boolean supportsRandomAccess;
    protected RecordCursor baseCursor;
    private VirtualFunctionRecord memoizedRecord;

    public VirtualFunctionRecordCursor(
            @NotNull PriorityMetadata priorityMetadata,
            @NotNull ObjList<Function> functions,
            @NotNull ObjList<MemoizerFunction> memoizers,
            boolean supportsRandomAccess,
            int virtualColumnReservedSlots
    ) {
        this.priorityMetadata = priorityMetadata;
        this.functions = functions;
        this.memoizers = memoizers;
        this.memoizerCount = memoizers.size();
        this.supportsRandomAccess = supportsRandomAccess;
        if (supportsRandomAccess && memoizerCount > 0) {
            this.recordA = new MemoizedVirtualFunctionRecord(functions, virtualColumnReservedSlots);
            this.recordB = new MemoizedVirtualFunctionRecord(functions, virtualColumnReservedSlots);
        } else {
            this.recordA = new VirtualFunctionRecord(functions, virtualColumnReservedSlots);
            this.recordB = supportsRandomAccess ? new VirtualFunctionRecord(functions, virtualColumnReservedSlots) : null;
        }
    }

    @Override
    public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, Counter counter) {
        assert baseCursor != null;
        baseCursor.calculateSize(circuitBreaker, counter);
    }

    @Override
    public void close() {
        baseCursor = Misc.free(baseCursor);
        for (int i = 0, n = functions.size(); i < n; i++) {
            functions.getQuick(i).cursorClosed();
        }
    }

    @Override
    public void collectFrameMemoryPools(ObjList<PageFrameMemoryPool> out) {
        if (baseCursor != null) {
            baseCursor.collectFrameMemoryPools(out);
        }
    }

    @Override
    public void expectLastRows(long rowCount) {
        baseCursor.expectLastRows(rowCount);
    }

    @Override
    public void expectLimitedIteration() {
        baseCursor.expectLimitedIteration();
    }

    public int getLongTopKColumnIndex(int columnIndex) {
        if (!supportsRandomAccess) {
            return -1;
        }
        ColumnFunction columnFunction = ColumnFunction.unwrap(functions.getQuick(columnIndex));
        if (columnFunction == null) {
            return -1;
        }
        final int virtualColumnIndex = columnFunction.getColumnIndex();
        final int columnType = priorityMetadata.getColumnType(virtualColumnIndex);
        if (columnType == ColumnType.LONG || ColumnType.isTimestamp(columnType)) {
            return priorityMetadata.getBaseColumnIndex(virtualColumnIndex);
        }
        return -1;
    }

    @Override
    public Record getRecord() {
        return recordA;
    }

    @Override
    public Record getRecordB() {
        if (supportsRandomAccess) {
            return recordB;
        }
        throw new UnsupportedOperationException();
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return (SymbolTable) functions.getQuick(columnIndex);
    }

    @Override
    public boolean hasNext() {
        final boolean result = baseCursor.hasNext();
        if (result) {
            clearMemos();
        }
        return result;
    }

    @Override
    public boolean isKnownEmpty() {
        return baseCursor.isKnownEmpty();
    }

    @Override
    public void longTopK(DirectLongLongSortedList list, int columnIndex) {
        final int baseColumnIndex = getLongTopKColumnIndex(columnIndex);
        assert baseColumnIndex != -1;
        baseCursor.longTopK(list, baseColumnIndex);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return ((SymbolFunction) functions.getQuick(columnIndex)).newSymbolTable();
    }

    public void of(RecordCursor cursor) {
        baseCursor = cursor;
        recordA.of(baseCursor.getRecord());
        if (recordB != null) {
            recordB.of(baseCursor.getRecordB());
        }
        cursor.toTop();
    }

    @Override
    public long preComputedStateSize() {
        return 0;
    }

    @Override
    public void recordAt(Record record, long atRowId) {
        if (supportsRandomAccess) {
            assert baseCursor != null;
            baseCursor.recordAt(((VirtualFunctionRecord) record).getBaseRecord(), atRowId);
            clearMemos();
        } else {
            throw new UnsupportedOperationException();
        }
    }

    @Override
    public long remainingMasterRowCount() {
        assert baseCursor != null;
        return baseCursor.remainingMasterRowCount();
    }

    @Override
    public long resolveBaseRowId(long rowId) {
        return baseCursor != null ? baseCursor.resolveBaseRowId(rowId) : rowId;
    }

    @Override
    public void setParquetDecodeHint(ParquetDecodeHint hint) {
        if (baseCursor != null) {
            baseCursor.setParquetDecodeHint(hint);
        }
    }

    @Override
    public void setRecordAtRows(@Nullable RowIdSource source) {
        if (baseCursor != null) {
            baseCursor.setRecordAtRows(source);
        }
    }

    @Override
    public void cancelTailWindow() {
        if (baseCursor != null) {
            baseCursor.cancelTailWindow();
        }
    }

    @Override
    public long getTailWindowOriginalSize() {
        return baseCursor != null ? baseCursor.getTailWindowOriginalSize() : -1;
    }

    @Override
    public boolean isSizeCheap() {
        return baseCursor == null || baseCursor.isSizeCheap();
    }

    @Override
    public long size() {
        assert baseCursor != null;
        return baseCursor.size();
    }

    @Override
    public long sizeEstimate() {
        return baseCursor != null ? baseCursor.sizeEstimate() : -1;
    }

    @Override
    public long sizeUpperBound() {
        return baseCursor != null ? baseCursor.sizeUpperBound() : -1;
    }

    @Override
    public void skipRows(Counter rowCount, long maxRowsAfterSkip) {
        assert baseCursor != null;
        baseCursor.skipRows(rowCount, maxRowsAfterSkip);
    }

    @Override
    public void toTop() {
        assert baseCursor != null;
        baseCursor.toTop();
        GroupByUtils.toTop(functions);
    }

    void clearMemos() {
        for (int i = 0; i < memoizerCount; i++) {
            memoizers.getQuick(i).clearMemo();
        }
    }

    private final class MemoizedVirtualFunctionRecord extends VirtualFunctionRecord {
        private MemoizedVirtualFunctionRecord(ObjList<Function> functions, int virtualColumnReservedSlots) {
            super(functions, virtualColumnReservedSlots);
        }

        @Override
        protected Function getFunction(int columnIndex) {
            // A filter can populate record A's cache after recordAt(B), before B is read.
            if (memoizedRecord != this) {
                clearMemos();
                memoizedRecord = this;
            }
            return super.getFunction(columnIndex);
        }
    }

}
