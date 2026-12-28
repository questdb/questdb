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
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchSeriesProvider;
import io.questdb.griffin.engine.functions.table.ArithmeticSeries;
import io.questdb.std.IntList;
import org.jetbrains.annotations.Nullable;

public class GenerateSeriesLongRecordCursorFactory extends AbstractGenerateSeriesRecordCursorFactory implements BatchSeriesProvider {
    private static final RecordMetadata METADATA;
    private GenerateSeriesLongRecordCursor cursor;

    public GenerateSeriesLongRecordCursorFactory(Function startFunc, Function endFunc, Function stepFunc, IntList argPositions) throws SqlException {
        this(METADATA, startFunc, endFunc, stepFunc, argPositions);
    }

    GenerateSeriesLongRecordCursorFactory(RecordMetadata metadata, Function startFunc, Function endFunc, Function stepFunc, IntList argPositions) throws SqlException {
        super(metadata, startFunc, endFunc, stepFunc, argPositions);
    }

    @Override
    public @Nullable Throwable closeSeries(@Nullable Throwable failure) {
        return arguments.release(failure);
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        if (cursor == null) {
            cursor = new GenerateSeriesLongRecordCursor();
        }
        cursor.direction = SCAN_DIRECTION_OTHER;
        openSeries(executionContext, cursor.series);
        final long step = cursor.series.getStep();
        cursor.direction = step > 0 ? SCAN_DIRECTION_FORWARD : step < 0 ? SCAN_DIRECTION_BACKWARD : SCAN_DIRECTION_OTHER;
        cursor.of(executionContext);
        return cursor;
    }

    @Override
    public int getScanDirection() {
        if (cursor != null && cursor.direction != SCAN_DIRECTION_OTHER) {
            return cursor.direction;
        }
        return super.getScanDirection();
    }

    @Override
    public boolean isDivisible() {
        if (!hasConstantArguments()) {
            return true;
        }
        final ArithmeticSeries series = new ArithmeticSeries();
        try {
            readArguments(series);
        } catch (SqlException e) {
            // the call fails when it opens
            return false;
        }
        return !BatchRuntime.isSmall(series.getSize());
    }

    @Override
    public void openSeries(SqlExecutionContext executionContext, ArithmeticSeries series) throws SqlException {
        try (var ignored = arguments.open(executionContext)) {
            readArguments(series);
        }
    }

    void readArguments(ArithmeticSeries series) throws SqlException {
        series.of(startFunc.getLong(null), endFunc.getLong(null), stepFunc.getLong(null), stepPosition);
    }

    private static class GenerateSeriesLongRecordCursor extends AbstractGenerateSeriesRecordCursor {
        private final GenerateSeriesLongRecord recordA = new GenerateSeriesLongRecord();
        private final GenerateSeriesLongRecord recordB = new GenerateSeriesLongRecord();
        private final ArithmeticSeries series = new ArithmeticSeries();
        private int direction = SCAN_DIRECTION_OTHER;

        @Override
        public void close() {
            direction = SCAN_DIRECTION_OTHER;
        }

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
                recordA.curr = series.getValue();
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
            return series.getSize();
        }

        @Override
        public void skipRows(Counter rowCount, long maxRowsAfterSkip) {
            // Leaves the record on the last row skipped over, or on toTop()'s sentinel when
            // nothing was skipped, so a skip of 0 stays a positional no-op.
            rowCount.dec(series.skip(rowCount.get()));
            recordA.curr = series.getValue();
        }

        @Override
        public void toTop() {
            series.toTop();
            recordA.curr = series.getValue();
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
                final long start = series.getStart();
                final long step = series.getStep();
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
