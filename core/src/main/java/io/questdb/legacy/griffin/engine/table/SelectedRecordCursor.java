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

import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.engine.table.SelectedRecord;
import io.questdb.std.DirectLongLongSortedList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

class SelectedRecordCursor implements RecordCursor {
    private final IntList columnCrossIndex;
    private final SelectedRecord recordA;
    private final SelectedRecord recordB;
    private RecordCursor baseCursor;
    private IntHashSet baseUsedColumns;

    public SelectedRecordCursor(IntList columnCrossIndex, boolean supportsRandomAccess) {
        this.recordA = new SelectedRecord(columnCrossIndex);
        if (supportsRandomAccess) {
            this.recordB = new SelectedRecord(columnCrossIndex);
        } else {
            this.recordB = null;
        }
        this.columnCrossIndex = columnCrossIndex;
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
    public void collectFrameMemoryPools(ObjList<PageFrameMemoryPool> out) {
        baseCursor.collectFrameMemoryPools(out);
    }

    @Override
    public void expectLimitedIteration() {
        baseCursor.expectLimitedIteration();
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
    public SymbolTable getSymbolTable(int columnIndex) {
        return baseCursor.getSymbolTable(columnCrossIndex.getQuick(columnIndex));
    }

    @Override
    public boolean hasNext() {
        return baseCursor.hasNext();
    }

    @Override
    public boolean isKnownEmpty() {
        return baseCursor.isKnownEmpty();
    }

    @Override
    public void longTopK(DirectLongLongSortedList list, int columnIndex) {
        baseCursor.longTopK(list, columnCrossIndex.getQuick(columnIndex));
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return baseCursor.newSymbolTable(columnCrossIndex.getQuick(columnIndex));
    }

    @Override
    public long preComputedStateSize() {
        return baseCursor.preComputedStateSize();
    }

    @Override
    public void recordAt(Record record, long atRowId) {
        baseCursor.recordAt(((SelectedRecord) record).getBaseRecord(), atRowId);
    }

    @Override
    public long resolveBaseRowId(long rowId) {
        return baseCursor.resolveBaseRowId(rowId);
    }

    @Override
    public void setParentUsedColumns(@Nullable IntHashSet columnIndexes) {
        if (columnIndexes == null) {
            baseCursor.setParentUsedColumns(null);
            return;
        }
        if (baseUsedColumns == null) {
            baseUsedColumns = new IntHashSet(columnIndexes.size());
        } else {
            baseUsedColumns.clear();
        }
        for (int i = 0, n = columnIndexes.size(); i < n; i++) {
            baseUsedColumns.add(columnCrossIndex.getQuick(columnIndexes.get(i)));
        }
        baseCursor.setParentUsedColumns(baseUsedColumns);
    }

    @Override
    public void setParquetDecodeHint(ParquetDecodeHint hint) {
        baseCursor.setParquetDecodeHint(hint);
    }

    @Override
    public void setRecordAtRows(@Nullable RowIdSource source) {
        baseCursor.setRecordAtRows(source);
    }

    @Override
    public void cancelTailWindow() {
        baseCursor.cancelTailWindow();
    }

    @Override
    public long getTailWindowOriginalSize() {
        return baseCursor.getTailWindowOriginalSize();
    }

    @Override
    public boolean isSizeCheap() {
        return baseCursor.isSizeCheap();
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
    public void skipRows(Counter rowCount, long maxRowsAfterSkip) {
        baseCursor.skipRows(rowCount, maxRowsAfterSkip);
    }

    @Override
    public void toTop() {
        baseCursor.toTop();
    }

    void of(RecordCursor cursor) {
        this.baseCursor = cursor;
        recordA.of(cursor.getRecord());
        if (recordB != null) {
            recordB.of(cursor.getRecordB());
        }
    }
}
