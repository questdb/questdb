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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

class FilteredRecordCursor implements RecordCursor {
    private final Function filter;
    private RecordCursor base;
    private Record record;

    public FilteredRecordCursor(Function filter) {
        this.filter = filter;
    }

    @Override
    public void close() {
        if (base != null) {
            Throwable failure = Misc.freeBestEffort(null, base);
            base = null;
            record = null;
            failure = Function.cursorClosedBestEffort(failure, filter);
            CairoException.rethrowCleanupFailure(failure);
        }
    }

    @Override
    public void collectFrameMemoryPools(ObjList<PageFrameMemoryPool> out) {
        if (base != null) {
            base.collectFrameMemoryPools(out);
        }
    }

    @Override
    public void expectLimitedIteration() {
        base.expectLimitedIteration();
    }

    @Override
    public Record getRecord() {
        return record;
    }

    @Override
    public Record getRecordB() {
        return base.getRecordB();
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return base.getSymbolTable(columnIndex);
    }

    @Override
    public boolean hasNext() {
        while (base.hasNext()) {
            if (filter.getBool(record)) {
                return true;
            }
        }
        return false;
    }

    @Override
    public boolean isKnownEmpty() {
        // the filter drops rows of the base, so it keeps no row of an empty base
        return base.isKnownEmpty();
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return base.newSymbolTable(columnIndex);
    }

    @Override
    public long preComputedStateSize() {
        return 0;
    }

    @Override
    public void recordAt(Record record, long atRowId) {
        base.recordAt(record, atRowId);
    }

    @Override
    public long resolveBaseRowId(long rowId) {
        return base != null ? base.resolveBaseRowId(rowId) : rowId;
    }

    @Override
    public void setParquetDecodeHint(ParquetDecodeHint hint) {
        base.setParquetDecodeHint(hint);
    }

    @Override
    public void setRecordAtRows(@Nullable RowIdSource source) {
        base.setRecordAtRows(source);
    }

    @Override
    public long size() {
        return -1;
    }

    @Override
    public void toTop() {
        base.toTop();
        filter.toTop();
    }

    void of(RecordCursor base, SqlExecutionContext executionContext) throws SqlException {
        final Record rec = base.getRecord();
        this.base = base;
        this.record = rec;
        try {
            filter.init(this, executionContext);
        } catch (Throwable th) {
            this.base = null;
            this.record = null;
            AsyncFilterUtils.cursorClosedBestEffort(th, filter);
            throw th;
        }
    }
}
