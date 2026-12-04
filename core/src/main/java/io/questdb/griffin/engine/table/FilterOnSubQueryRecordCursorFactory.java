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
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.RowCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.IntList;
import io.questdb.std.IntObjHashMap;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

public class FilterOnSubQueryRecordCursorFactory extends AbstractPageFrameRecordCursorFactory {
    private final int columnIndex;
    private final ObjList<RowCursorFactory> cursorFactories;
    private final int[] cursorFactoriesIdx;
    private final IntObjHashMap<RowCursorFactory> factoriesA = new IntObjHashMap<>(64, 0.5, -5);
    private final IntObjHashMap<RowCursorFactory> factoriesB = new IntObjHashMap<>(64, 0.5, -5);
    private final Record.CharSequenceFunction func;
    private PageFrameRecordCursorWrapper cursor;
    private Function filter;
    private RecordCursorFactory recordCursorFactory;
    private HeapRowCursorFactory rowCursorFactory;

    public FilterOnSubQueryRecordCursorFactory(
            @NotNull CairoConfiguration configuration,
            @NotNull RecordMetadata metadata,
            @NotNull PartitionFrameCursorFactory partitionFrameCursorFactory,
            @NotNull RecordCursorFactory recordCursorFactory,
            int columnIndex,
            @Nullable Function filter,
            @NotNull Record.CharSequenceFunction func,
            @NotNull IntList columnIndexes,
            @NotNull IntList columnSizeShifts
    ) {
        super(metadata, partitionFrameCursorFactory, columnIndexes, columnSizeShifts);

        this.recordCursorFactory = recordCursorFactory;
        this.filter = filter;
        this.func = func;
        cursorFactories = new ObjList<>();
        cursorFactoriesIdx = new int[]{0};
        rowCursorFactory = new HeapRowCursorFactory(cursorFactories, cursorFactoriesIdx);
        final PageFrameRecordCursorImpl pageFrameRecordCursor = new PageFrameRecordCursorImpl(
                configuration,
                metadata,
                rowCursorFactory,
                false,
                filter
        );
        cursor = new PageFrameRecordCursorWrapper(pageFrameRecordCursor);
        this.columnIndex = columnIndex;
    }

    @Override
    public RecordCursorFactory getBaseFactory() {
        return recordCursorFactory;
    }

    // The heap cursor merges the rows of the per-key index cursors, which walk forward, in row id order, so the rows
    // ascend only over frames that ascend, while the factory reports a forward scan whatever frames it reads.
    @Override
    public boolean hasTableScanTimestamp() {
        return partitionFrameCursorFactory.getOrder() == PartitionFrameCursorFactory.ORDER_ASC && isTimestampTableDesignated();
    }

    @Override
    public int getScanDirection() {
        // Rows come out of a HeapRowCursorFactory merging one index row cursor per matching
        // symbol key, so within a single partition frame they are ascending by row id - but
        // across frames the order is whatever the partition frame cursor hands out. The planner
        // does hand this factory an ORDER_DESC frame cursor (model.isForceBackwardScan(), e.g.
        // "... where sym in (<sub-query>) order by ts desc"), and the emission is then a
        // sawtooth: partitions descending, rows ascending within each. Measured over 4 daily
        // partitions with 46 matching rows: 42 ascending steps, 3 descending, 0 equal. That is
        // neither FORWARD nor BACKWARD, so the frame order has to be consulted.
        //
        // FilterOnValuesRecordCursorFactory and FilterOnExcludedValuesRecordCursorFactory guard
        // the same way but also test heapCursorUsed, because they can pick a sequential cursor
        // that walks symbol keys in turn instead. This class has no such choice - it always
        // builds a HeapRowCursorFactory - so there is nothing to test here beyond the order.
        if (partitionFrameCursorFactory.getOrder() == PartitionFrameCursorFactory.ORDER_ASC) {
            return SCAN_DIRECTION_FORWARD;
        }
        return SCAN_DIRECTION_OTHER;
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return true;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("FilterOnSubQuery");
        sink.optAttr("filter", filter);
        sink.child(recordCursorFactory);
        sink.child(partitionFrameCursorFactory);
    }

    @Override
    protected void _close() {
        final PageFrameRecordCursorWrapper cursor = this.cursor;
        this.cursor = null;
        final Function filter = this.filter;
        this.filter = null;
        final RecordCursorFactory recordCursorFactory = this.recordCursorFactory;
        this.recordCursorFactory = null;
        final HeapRowCursorFactory rowCursorFactory = this.rowCursorFactory;
        this.rowCursorFactory = null;
        Throwable failure = null;
        try {
            super._close();
        } catch (Throwable th) {
            failure = th;
        }
        failure = Misc.freeBestEffort(failure, filter);
        failure = Misc.freeBestEffort(failure, rowCursorFactory);
        failure = Misc.freeBestEffort(failure, cursor);
        failure = Misc.freeBestEffort(failure, recordCursorFactory);
        factoriesA.clear();
        factoriesB.clear();
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    protected RecordCursor initRecordCursor(
            PageFrameCursor frameCursor,
            SqlExecutionContext executionContext
    ) throws SqlException {
        cursor.of(frameCursor, executionContext);
        return cursor;
    }

    private class PageFrameRecordCursorWrapper implements RecordCursor {
        private final PageFrameRecordCursor delegate;
        private RecordCursor baseCursor;
        private IntObjHashMap<RowCursorFactory> factories;
        private IntObjHashMap<RowCursorFactory> targetFactories;

        private PageFrameRecordCursorWrapper(PageFrameRecordCursor delegate) {
            this.delegate = delegate;
            this.factories = factoriesA;
        }

        @Override
        public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, Counter counter) {
            if (baseCursor != null) {
                buildFactories();
                baseCursor = Misc.free(baseCursor);
            }

            delegate.calculateSize(circuitBreaker, counter);
        }

        @Override
        public void close() {
            baseCursor = Misc.free(baseCursor);
            delegate.close();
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
                buildFactories();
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

        public void of(PageFrameCursor cursor, SqlExecutionContext executionContext) throws SqlException {
            if (baseCursor != null) {
                baseCursor = Misc.free(baseCursor);
            }
            baseCursor = recordCursorFactory.getCursor(executionContext);
            if (factories == factoriesA) {
                targetFactories = factoriesB;
            } else {
                targetFactories = factoriesA;
            }
            cursorFactories.clear();
            targetFactories.clear();
            delegate.of(cursor, executionContext);
            if (filter != null) {
                filter.init(delegate, executionContext);
            }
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
        public void setParquetDecodeHint(ParquetDecodeHint hint) {
            delegate.setParquetDecodeHint(hint);
        }

        @Override
        public long size() {
            return delegate.size();
        }

        @Override
        public void skipRows(Counter rowCount, long maxRowsAfterSkip) {
            if (baseCursor != null) {
                buildFactories();
                baseCursor = Misc.free(baseCursor);
            }

            delegate.skipRows(rowCount, maxRowsAfterSkip);
        }

        @Override
        public void toTop() {
            delegate.toTop();
        }

        private void buildFactories() {
            final StaticSymbolTable symbolTable = delegate.getPageFrameCursor().getSymbolTable(columnIndex);
            final Record record = baseCursor.getRecord();
            StringSink sink = Misc.getThreadLocalSink();
            while (baseCursor.hasNext()) {
                final CharSequence symbol = func.get(record, 0, sink);
                int symbolKey = symbolTable.keyOf(symbol);
                if (symbolKey != SymbolTable.VALUE_NOT_FOUND) {
                    final int targetIndex = targetFactories.keyIndex(symbolKey);
                    if (targetIndex > -1) {
                        final RowCursorFactory rowCursorFactory;
                        final int index = factories.keyIndex(symbolKey);
                        if (index < 0) {
                            rowCursorFactory = factories.valueAtQuick(index);
                        } else {
                            // we could be constantly re-hashing factories, which is why
                            // we cannot reliably tell that one of them could be using cursor that
                            // belongs to index reader
                            if (filter == null) {
                                rowCursorFactory = new SymbolIndexRowCursorFactory(
                                        columnIndex,
                                        symbolKey,
                                        IndexReader.DIR_FORWARD,
                                        null
                                );
                            } else {
                                rowCursorFactory = new SymbolIndexFilteredRowCursorFactory(
                                        columnIndex,
                                        symbolKey,
                                        filter,
                                        IndexReader.DIR_FORWARD,
                                        null
                                );
                            }
                        }

                        targetFactories.putAt(targetIndex, symbolKey, rowCursorFactory);
                        cursorFactories.add(rowCursorFactory);
                    }
                }
            }

            factories.clear();
            factories = targetFactories;
            cursorFactoriesIdx[0] = cursorFactories.size();
        }
    }
}
