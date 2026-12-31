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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

public class LatestBySubQueryRecordCursorFactory extends AbstractTreeSetRecordCursorFactory {
    private final int columnIndex;
    private final Record.CharSequenceFunction func;
    private final boolean indexed;
    private Function filter;
    private RecordCursorFactory recordCursorFactory;

    public LatestBySubQueryRecordCursorFactory(
            @NotNull CairoConfiguration configuration,
            @NotNull RecordMetadata metadata,
            @NotNull PartitionFrameCursorFactory partitionFrameCursorFactory,
            int columnIndex,
            @NotNull RecordCursorFactory recordCursorFactory,
            @Nullable Function filter,
            boolean indexed,
            @NotNull Record.CharSequenceFunction func,
            @NotNull IntList columnIndexes,
            @NotNull IntList columnSizeShifts
    ) {
        super(configuration, metadata, partitionFrameCursorFactory, columnIndexes, columnSizeShifts);

        try {
            this.recordCursorFactory = recordCursorFactory;
            this.filter = filter;
            this.indexed = indexed;
            final IntHashSet symbolKeys;
            final PageFrameRecordCursor cursor;
            if (indexed) {
                symbolKeys = new IntHashSet();
                if (filter != null) {
                    cursor = new LatestByValuesIndexedFilteredRecordCursor(configuration, metadata, columnIndex, rows, symbolKeys, filter);
                } else {
                    cursor = new LatestByValuesIndexedRecordCursor(configuration, metadata, columnIndex, symbolKeys, rows);
                }
            } else {
                final LatestByValueListRecordCursor valueListCursor = new LatestByValueListRecordCursor(
                        configuration, metadata, columnIndex, filter, configuration.getDefaultSymbolCapacity(), true, false
                );
                symbolKeys = valueListCursor.getIncludedSymbolKeys();
                cursor = valueListCursor;
            }
            this.cursor = new PageFrameRecordCursorWrapper(cursor, symbolKeys);
            this.columnIndex = columnIndex;
            this.func = func;
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    // The cursor reads the sub-query and computes its partition frames when it opens, and a rewind replays them.
    @Override
    public boolean isStableAcrossRewinds() {
        return (filter == null || filter.isStableWithinExecution())
                && (recordCursorFactory == null || recordCursorFactory.isStableAcrossRewinds());
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return true;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("LatestBySubQuery");
        LatestByCompiledFilter.addJitAttr(sink, filter);
        sink.child("Subquery", recordCursorFactory);
        sink.child(cursor);
        sink.child(partitionFrameCursorFactory);
    }

    @Override
    public boolean usesCompiledFilter() {
        return filter instanceof LatestByCompiledFilter;
    }

    // Holds the LATEST BY key sub-query in a private field and does not expose it through
    // getBaseFactory() - the base is the partition frame scan, not the sub-query - so the
    // external-source property is propagated explicitly. Without this, a mat-view predicate
    // sub-query of the shape "WHERE key IN (SELECT ... FROM read_parquet(...)) LATEST ON ..."
    // is accepted and the view then refreshes against an untracked external file.
    @Override
    public boolean usesExternalDataSource() {
        return recordCursorFactory != null && recordCursorFactory.usesExternalDataSource();
    }

    @Override
    public boolean usesIndex() {
        return indexed;
    }

    @Override
    protected void _close() {
        final PageFrameRecordCursor cursor = this.cursor;
        this.cursor = null;
        final Function filter = this.filter;
        this.filter = null;
        final RecordCursorFactory recordCursorFactory = this.recordCursorFactory;
        this.recordCursorFactory = null;
        Throwable failure = null;
        try {
            super._close();
        } catch (Throwable th) {
            failure = th;
        }
        failure = Misc.freeBestEffort(failure, recordCursorFactory);
        failure = Misc.freeBestEffort(failure, cursor);
        failure = Misc.freeBestEffort(failure, filter);
        CairoException.rethrowCleanupFailure(failure);
    }

    private class PageFrameRecordCursorWrapper implements PageFrameRecordCursor {
        private final PageFrameRecordCursor delegate;
        private final IntHashSet symbolKeys;
        private RecordCursor baseCursor;

        private PageFrameRecordCursorWrapper(PageFrameRecordCursor delegate, IntHashSet symbolKeys) {
            this.delegate = delegate;
            this.symbolKeys = symbolKeys;
        }

        @Override
        public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, Counter counter) {
            if (baseCursor != null) {
                buildSymbolKeys();
                baseCursor = Misc.free(baseCursor);
            }

            delegate.calculateSize(circuitBreaker, counter);
        }

        @Override
        public void close() {
            final RecordCursor baseCursor = this.baseCursor;
            this.baseCursor = null;
            Throwable failure = Misc.freeBestEffort(null, baseCursor);
            failure = Misc.freeBestEffort(failure, delegate);
            CairoException.rethrowCleanupFailure(failure);
        }

        @Override
        public void collectFrameMemoryPools(ObjList<PageFrameMemoryPool> out) {
            delegate.collectFrameMemoryPools(out);
        }

        @Override
        public PageFrameCursor getPageFrameCursor() {
            return delegate.getPageFrameCursor();
        }

        @Override
        public Record getRecord() {
            return delegate.getRecord();
        }

        @Override
        public Record getRecordB() {
            return delegate.getRecordB();
        }

        @Override
        public StaticSymbolTable getSymbolTable(int columnIndex) {
            return delegate.getSymbolTable(columnIndex);
        }

        @Override
        public boolean hasNext() {
            if (baseCursor != null) {
                buildSymbolKeys();
                baseCursor = Misc.free(baseCursor);
            }
            return delegate.hasNext();
        }

        @Override
        public boolean isUsingIndex() {
            return delegate.isUsingIndex();
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return delegate.newSymbolTable(columnIndex);
        }

        @Override
        public void of(PageFrameCursor cursor, SqlExecutionContext executionContext) throws SqlException {
            if (baseCursor != null) {
                baseCursor = Misc.free(baseCursor);
            }
            baseCursor = recordCursorFactory.getCursor(executionContext);
            symbolKeys.clear();
            delegate.of(cursor, executionContext);
        }

        @Override
        public long preComputedStateSize() {
            return baseCursor == null ? 1 : 0;
        }

        @Override
        public void recordAt(Record record, long atRowId) {
            delegate.recordAt(record, atRowId);
        }

        @Override
        public long resolveBaseRowId(long rowId) {
            return delegate.resolveBaseRowId(rowId);
        }

        @Override
        public void setParquetDecodeHint(ParquetDecodeHint hint) {
            delegate.setParquetDecodeHint(hint);
        }

        @Override
        public boolean isSizeCheap() {
            return delegate == null || delegate.isSizeCheap();
        }

        @Override
        public long size() {
            return delegate.size();
        }

        @Override
        public long sizeEstimate() {
            return delegate != null ? delegate.sizeEstimate() : -1;
        }

        @Override
        public long sizeUpperBound() {
            return delegate != null ? delegate.sizeUpperBound() : -1;
        }

        @Override
        public void skipRows(Counter rowCount, long maxRowsAfterSkip) {
            if (baseCursor != null) {
                buildSymbolKeys();
                baseCursor = Misc.free(baseCursor);
            }
            delegate.skipRows(rowCount, maxRowsAfterSkip);
        }

        @Override
        public void toPlan(PlanSink sink) {
            delegate.toPlan(sink);
        }

        @Override
        public void toTop() {
            delegate.toTop();
        }

        private void buildSymbolKeys() {
            final StaticSymbolTable symbolTable = delegate.getSymbolTable(columnIndex);
            final Record record = baseCursor.getRecord();
            StringSink sink = Misc.getThreadLocalSink();
            while (baseCursor.hasNext()) {
                int symbolKey = symbolTable.keyOf(func.get(record, 0, sink));
                if (symbolKey != SymbolTable.VALUE_NOT_FOUND) {
                    symbolKeys.add(indexed ? TableUtils.toIndexKey(symbolKey) : symbolKey);
                }
            }
        }
    }
}
