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
import io.questdb.std.Numbers;

public final class GenerateSeriesDoubleRecordCursorFactory extends AbstractGenerateSeriesRecordCursorFactory {
    private static final RecordMetadata METADATA;
    private GenerateSeriesDoubleRecordCursor cursor;

    public GenerateSeriesDoubleRecordCursorFactory(Function startFunc, Function endFunc, Function stepFunc, IntList argPositions) throws SqlException {
        super(METADATA, startFunc, endFunc, stepFunc, argPositions);
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        if (cursor == null) {
            cursor = new GenerateSeriesDoubleRecordCursor();
        }
        openSeries(executionContext, cursor.series);
        cursor.of(executionContext);
        return cursor;
    }

    /**
     * The direction of a constant step: the compensated sum of a positive step never decreases, as the error it carries
     * stays below half a unit in the last place of the series value, and that of a negative step never increases.
     */
    @Override
    public int getScanDirection() {
        if (!stepFunc.isConstant()) {
            return SCAN_DIRECTION_OTHER;
        }
        final double step = stepFunc.getDouble(null);
        return step > 0 ? SCAN_DIRECTION_FORWARD : step < 0 ? SCAN_DIRECTION_BACKWARD : SCAN_DIRECTION_OTHER;
    }

    @Override
    public BatchSource newBatchSource(IntList columnIndexes) {
        return new SeriesBatchSource(this, columnIndexes) {
            private final DoubleSeries series = new DoubleSeries();

            @Override
            void append(ColumnBuffer buffer) {
                buffer.appendDouble(series.value);
            }

            @Override
            boolean nextRow() {
                return series.next();
            }

            @Override
            void openSeries(SqlExecutionContext executionContext) throws SqlException {
                GenerateSeriesDoubleRecordCursorFactory.this.openSeries(executionContext, series);
            }
        };
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return false;
    }

    private void openSeries(SqlExecutionContext executionContext, DoubleSeries series) throws SqlException {
        try (var ignored = arguments.open(executionContext)) {
            series.of(startFunc.getDouble(null), endFunc.getDouble(null), stepFunc.getDouble(null), stepPosition);
        }
    }

    /**
     * The rows of a DOUBLE series, which accumulates the step with Kahan summation. The record cursor and the batch
     * source walk it alike.
     */
    private static final class DoubleSeries {
        private double compensation;
        private double end;
        private double start;
        private double step;
        private double value;

        boolean next() {
            kahanInc(step);
            if (Numbers.isNull(value)) {
                return false;
            }
            return step >= 0 ? value <= end : value >= end;
        }

        void of(double start, double end, double step, int stepPosition) throws SqlException {
            if (step == 0d) {
                throw SqlException.$(stepPosition, "step cannot be zero");
            }
            // swap the ends when the step runs against them, so that they bound a range
            if (start <= end && step < 0 || start >= end && step > 0) {
                final double temp = start;
                start = end;
                end = temp;
            }
            this.start = start;
            this.end = end;
            this.step = step;
            toTop();
        }

        void toTop() {
            value = start;
            compensation = 0.0;
            kahanInc(-step);
        }

        private void kahanInc(double step) {
            final double y = step - compensation;
            final double t = value + y;
            compensation = t - value - y;
            value = t;
        }
    }

    private static class GenerateSeriesDoubleRecordCursor extends AbstractGenerateSeriesRecordCursor {
        private final DoubleSeries series = new DoubleSeries();
        private final Record record = new Record() {
            @Override
            public double getDouble(int col) {
                return series.value;
            }
        };

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        public boolean hasNext() {
            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
            return series.next();
        }

        @Override
        public long preComputedStateSize() {
            return 0;
        }

        @Override
        public long size() {
            return -1;
        }

        @Override
        public void toTop() {
            series.toTop();
        }
    }

    static {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(0, new TableColumnMetadata("generate_series", ColumnType.DOUBLE));
        METADATA = metadata;
    }
}
