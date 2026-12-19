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

package io.questdb.griffin.engine.functions.date;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.std.IntList;

public class GenerateSeriesLongRecordCursorFactory extends AbstractGenerateSeriesRecordCursorFactory {
    private static final RecordMetadata METADATA;
    private GenerateSeriesLongRecordCursor cursor;

    public GenerateSeriesLongRecordCursorFactory(Function startFunc, Function endFunc, Function stepFunc, IntList argPositions) throws SqlException {
        this(METADATA, startFunc, endFunc, stepFunc, argPositions);
    }

    GenerateSeriesLongRecordCursorFactory(RecordMetadata metadata, Function startFunc, Function endFunc, Function stepFunc, IntList argPositions) throws SqlException {
        super(metadata, startFunc, endFunc, stepFunc, argPositions);
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        if (cursor == null) {
            cursor = new GenerateSeriesLongRecordCursor();
        }
        openSeries(executionContext, cursor.series);
        cursor.of(executionContext);
        return cursor;
    }

    @Override
    public BatchSource newBatchSource(IntList columnIndexes) {
        return new SeriesBatchSource(this, columnIndexes) {
            private final ArithmeticSeries series = new ArithmeticSeries();

            @Override
            void append(ColumnBuffer buffer) {
                buffer.appendLong(series.value);
            }

            @Override
            boolean nextRow() {
                return series.next();
            }

            @Override
            public long reportedSize() {
                return series.size;
            }

            @Override
            void openSeries(SqlExecutionContext executionContext) throws SqlException {
                GenerateSeriesLongRecordCursorFactory.this.openSeries(executionContext, series);
            }
        };
    }

    void openSeries(SqlExecutionContext executionContext, ArithmeticSeries series) throws SqlException {
        try (var ignored = arguments.open(executionContext)) {
            series.of(startFunc.getLong(null), endFunc.getLong(null), stepFunc.getLong(null), stepPosition);
        }
    }

    private static class GenerateSeriesLongRecordCursor extends AbstractGenerateSeriesRecordCursor {
        private final GenerateSeriesLongRecord recordA = new GenerateSeriesLongRecord();
        private final GenerateSeriesLongRecord recordB = new GenerateSeriesLongRecord();
        private final ArithmeticSeries series = new ArithmeticSeries();

        @Override
        public Record getRecord() {
            return recordA;
        }

        @Override
        public Record getRecordB() {
            return recordB;
        }

        @Override
        public boolean hasNext() {
            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
            if (series.next()) {
                recordA.curr = series.value;
                return true;
            }
            return false;
        }

        @Override
        public long preComputedStateSize() {
            return 0;
        }

        @Override
        public void recordAt(Record record, long atRowId) {
            ((GenerateSeriesLongRecord) record).curr = series.valueAt(atRowId - 1);
        }

        @Override
        public long size() {
            return series.size;
        }

        @Override
        public void skipRows(Counter rowCount, long maxRowsAfterSkip) {
            final long rowsToSkip = Math.max(0, Math.min(rowCount.get(), series.size - series.rowIndex));
            series.rowIndex += rowsToSkip;
            // Leaves the record on the last row skipped over, or on toTop()'s sentinel when
            // nothing was skipped, so a skip of 0 stays a positional no-op.
            recordAt(recordA, series.rowIndex);
            rowCount.dec(rowsToSkip);
        }

        @Override
        public void toTop() {
            series.toTop();
            recordA.curr = series.value;
        }

        private class GenerateSeriesLongRecord implements Record {
            private long curr;

            @Override
            public long getLong(int col) {
                return curr;
            }

            @Override
            public long getRowId() {
                // Derived rather than read off the cursor, because recordB is positioned by
                // recordAt() and carries no index of its own. curr is on-grid at
                // start + step * (rowId - 1), so measuring the offset as an unsigned
                // magnitude keeps a span that overflows a signed long dividing correctly.
                // toTop()'s sentinel is the one position that is not a row, and it can wrap
                // to the far side of start - so recognise it by its exact value rather than
                // by which side of start it appears to fall on.
                final long start = series.start;
                final long step = series.step;
                if (curr == start - step) {
                    return 0;
                }
                final long offset = curr - start;
                return Long.divideUnsigned(step > 0 ? offset : -offset, Math.abs(step)) + 1;
            }

            @Override
            public long getTimestamp(int col) {
                return curr;
            }
        }
    }

    static {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(0, new TableColumnMetadata("generate_series", ColumnType.LONG));
        METADATA = metadata;
    }
}
