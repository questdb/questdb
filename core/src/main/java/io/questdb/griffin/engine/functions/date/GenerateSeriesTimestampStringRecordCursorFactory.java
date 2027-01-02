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
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchSeriesProvider;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.engine.functions.table.ArithmeticSeries;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import org.jetbrains.annotations.Nullable;


public class GenerateSeriesTimestampStringRecordCursorFactory extends AbstractGenerateSeriesRecordCursorFactory implements BatchSeriesProvider {
    private static final RecordMetadata METADATA_MICROS;
    private static final RecordMetadata METADATA_NANOS;
    private static final ThreadLocal<PeriodSeries> tlPeriodSeries = ThreadLocal.withInitial(PeriodSeries::new);
    private final TimestampDriver timestampDriver;
    private GenerateSeriesTimestampStringRecordCursor cursor;

    public GenerateSeriesTimestampStringRecordCursorFactory(int timestampType, Function startFunc, Function endFunc, Function stepFunc, IntList argPositions) throws SqlException {
        super(getMetadata(timestampType), startFunc, endFunc, stepFunc, argPositions);
        this.timestampDriver = ColumnType.getTimestampDriver(timestampType);
    }

    @Override
    public @Nullable Throwable closeSeries(@Nullable Throwable failure) {
        return arguments.release(failure);
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        if (cursor == null) {
            cursor = new GenerateSeriesTimestampStringRecordCursor();
        }
        openSeries(executionContext, cursor.series);
        cursor.of(executionContext);
        return cursor;
    }

    @Override
    public int getScanDirection() {
        if (cursor != null && cursor.series.direction != SCAN_DIRECTION_OTHER) {
            return cursor.series.direction;
        }
        // The cursor has not been opened yet (getScanDirection() is plan-time metadata).
        final PeriodSeries period = constantPeriod();
        return period == null || period.stride == 0 ? SCAN_DIRECTION_OTHER : period.stride > 0 ? SCAN_DIRECTION_FORWARD : SCAN_DIRECTION_BACKWARD;
    }

    @Override
    public boolean isDivisible() {
        if (!hasConstantWidth()) {
            return false;
        }
        if (!hasConstantArguments()) {
            return true;
        }
        final ArithmeticSeries series = new ArithmeticSeries();
        try {
            readArguments(new PeriodSeries(series));
        } catch (SqlException e) {
            // the call fails when it opens
            return false;
        }
        return !BatchRuntime.isSmall(series.getSize());
    }

    @Override
    public BatchSource newBatchSource(IntList columnIndexes) {
        return hasConstantWidth() ? BatchSeriesProvider.super.newBatchSource(columnIndexes) : new SeriesBatchSource(this, columnIndexes) {
            private final PeriodSeries series = new PeriodSeries();

            @Override
            public int getScanDirection() {
                return series.direction;
            }

            @Override
            void append(ColumnBuffer buffer) {
                buffer.appendLong(series.value);
            }

            @Override
            boolean nextRow() {
                return series.next();
            }

            @Override
            void openSeries(SqlExecutionContext executionContext) throws SqlException {
                GenerateSeriesTimestampStringRecordCursorFactory.this.openSeries(executionContext, series);
            }
        };
    }

    @Override
    public void openSeries(SqlExecutionContext executionContext, ArithmeticSeries series) throws SqlException {
        openSeries(executionContext, new PeriodSeries(series));
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        if (cursor == null) {
            return false;
        } else {
            return cursor.series.isArithmetic;
        }
    }

    static RecordMetadata getMetadata(int timestampType) {
        return switch (timestampType) {
            case ColumnType.TIMESTAMP_MICRO -> METADATA_MICROS;
            case ColumnType.TIMESTAMP_NANO -> METADATA_NANOS;
            default -> null;
        };
    }

    /**
     * The period of a constant step, parsed as the cursor parses it, until the next call on this thread. Null for a
     * bind-variable step, which is only known at runtime, and for a step the cursor rejects, which fails the query.
     */
    private @Nullable PeriodSeries constantPeriod() {
        if (!stepFunc.isConstant()) {
            return null;
        }
        final PeriodSeries period = tlPeriodSeries.get();
        try {
            period.parse(stepFunc.getStrA(null), stepPosition);
        } catch (SqlException e) {
            return null;
        }
        return period;
    }

    /**
     * Whether the step is known to be no calendar step.
     */
    private boolean hasConstantWidth() {
        final PeriodSeries period = constantPeriod();
        return period != null && period.hasConstantWidth();
    }

    private void openSeries(SqlExecutionContext executionContext, PeriodSeries series) throws SqlException {
        series.direction = SCAN_DIRECTION_OTHER;
        try (var ignored = arguments.open(executionContext)) {
            readArguments(series);
        }
        series.direction = series.stride > 0 ? SCAN_DIRECTION_FORWARD : SCAN_DIRECTION_BACKWARD;
    }

    private void readArguments(PeriodSeries series) throws SqlException {
        series.of(
                timestampDriver,
                timestampDriver.from(startFunc.getTimestamp(null), ColumnType.getTimestampType(startFunc.getType())),
                timestampDriver.from(endFunc.getTimestamp(null), ColumnType.getTimestampType(endFunc.getType())),
                stepFunc.getStrA(null),
                stepPosition
        );
    }

    private static class GenerateSeriesTimestampStringRecordCursor extends AbstractGenerateSeriesRecordCursor {
        private final GenerateSeriesTimestampStringRecord recordA = new GenerateSeriesTimestampStringRecord();
        private final GenerateSeriesTimestampStringRecord recordB = new GenerateSeriesTimestampStringRecord();
        private final PeriodSeries series = new PeriodSeries();

        @Override
        public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, Counter counter) {
            while (hasNext()) {
                counter.inc();
            }
        }

        @Override
        public Record getRecord() {
            return recordA;
        }

        @Override
        public Record getRecordB() {
            if (series.isArithmetic) {
                return recordB;
            }
            throw new UnsupportedOperationException();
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
            if (series.isArithmetic) {
                ((GenerateSeriesTimestampStringRecord) record).curr = series.arithmetic.valueAt(atRowId - 1);
                return;
            }
            throw new UnsupportedOperationException();
        }

        @Override
        public long size() {
            // a calendar step has no constant width, so only the walk knows its row count
            return series.isArithmetic ? series.arithmetic.getSize() : -1;
        }

        @Override
        public void skipRows(Counter rowCount, long maxRowsAfterSkip) {
            if (series.isArithmetic) {
                // Leaves the record on the last row skipped over, or on toTop()'s sentinel
                // when nothing was skipped, so a skip of 0 stays a positional no-op.
                rowCount.dec(series.arithmetic.skip(rowCount.get()));
                recordA.curr = series.arithmetic.getValue();
            } else {
                super.skipRows(rowCount, maxRowsAfterSkip);
            }
        }

        @Override
        public void toTop() {
            series.toTop();
            recordA.curr = series.value;
        }

        private class GenerateSeriesTimestampStringRecord implements Record {
            private long curr;

            @Override
            public long getLong(int col) {
                return curr;
            }

            @Override
            public long getRowId() {
                if (series.isArithmetic) {
                    // Derived rather than read off the cursor, because recordB is positioned
                    // by recordAt() and carries no index of its own. curr is on-grid at
                    // start + step * (rowId - 1), so measuring the offset as an unsigned
                    // magnitude keeps a span that overflows a signed long dividing correctly.
                    // toTop()'s sentinel is the one position that is not a row, and it can
                    // wrap to the far side of start - so recognise it by its exact value
                    // rather than by which side of start it appears to fall on.
                    final long start = series.arithmetic.getStart();
                    final long step = series.arithmetic.getStep();
                    if (curr == start - step) {
                        return 0;
                    }
                    final long offset = curr - start;
                    return Long.divideUnsigned(step > 0 ? offset : -offset, Math.abs(step)) + 1;
                }
                throw new UnsupportedOperationException();
            }

            @Override
            public long getTimestamp(int col) {
                return curr;
            }
        }
    }

    /**
     * The rows of a TIMESTAMP series with a period step. A step of constant width walks an arithmetic series; a
     * calendar step, months or years, has no constant width and walks by calendar addition. The record cursor and the
     * batch source walk it alike.
     */
    private static final class PeriodSeries {
        private final ArithmeticSeries arithmetic;
        private TimestampDriver.TimestampAddMethod adder;
        private int direction = SCAN_DIRECTION_OTHER;
        private long end;
        private boolean isArithmetic;
        // rows handed out on the calendar arm
        private long rowIndex;
        private long start;
        private int stride;
        private char unit;
        private long value;

        PeriodSeries() {
            this(new ArithmeticSeries());
        }

        PeriodSeries(ArithmeticSeries arithmetic) {
            this.arithmetic = arithmetic;
        }

        private static SqlException invalidPeriod(CharSequence stepStr, int stepPosition) {
            return SqlException.$(stepPosition, "invalid period [period=")
                    .put(stepStr)
                    .put(']');
        }

        boolean hasConstantWidth() {
            return unit != 'M' && unit != 'y';
        }

        boolean next() {
            if (isArithmetic) {
                if (arithmetic.next()) {
                    value = arithmetic.getValue();
                    return true;
                }
                return false;
            }
            // The first row is the start itself: a position one step before it would clamp the day of month, and the
            // walk back from there would miss the start's day.
            final long next = rowIndex == 0 ? start : adder.add(value, stride);
            if (rowIndex > 0 && (stride >= 0 ? next <= value : next >= value)) {
                // A calendar step moves strictly in its own direction whenever it lands
                // inside the long range, and the calendar addition does not clamp - so a
                // step that failed to move ran off the end and wrapped. Every position
                // after that is inside the series by comparison and outside it in fact,
                // which is what used to carry this walk through the whole far half of the
                // range.
                return false;
            }
            value = next;
            if (stride >= 0 ? value > end : value < end) {
                return false;
            }
            rowIndex++;
            return true;
        }

        void of(TimestampDriver driver, long start, long end, CharSequence step, int stepPosition) throws SqlException {
            parse(step, stepPosition);
            // n:nanos U:micros u:micros-compatibility T:millis s:seconds m:minutes
            // h:hours H:hours-compatibility d:days w:weeks M:months y:years
            adder = driver.getAddMethod(unit);
            if (adder == null) {
                throw invalidPeriod(step, stepPosition);
            }
            if (adder.add(0, stride) == 0) {
                throw SqlException.$(stepPosition, "step cannot be zero");
            }
            isArithmetic = hasConstantWidth();
            if (isArithmetic) {
                arithmetic.of(start, end, stepTicks(driver), stride > 0);
            } else {
                // swap the ends when the step runs against them, so that they bound a range
                if (start <= end && stride < 0 || start >= end && stride > 0) {
                    final long temp = start;
                    start = end;
                    end = temp;
                }
                this.start = start;
                this.end = end;
            }
            toTop();
        }

        void toTop() {
            if (isArithmetic) {
                arithmetic.toTop();
                value = arithmetic.getValue();
            } else {
                rowIndex = 0;
            }
        }

        private void parse(CharSequence str, int position) throws SqlException {
            if (str == null) {
                throw SqlException.$(position, "null step");
            }

            int len = str.length();
            switch (len) {
                case 0:
                    throw SqlException.$(position, "empty step");
                case 1:
                    unit = str.charAt(0);
                    stride = 1;
                    break;
                case 2:
                    // rule out edge case: -y, -h etc.
                    if (str.charAt(0) == '-') {
                        unit = str.charAt(1);
                        stride = -1;
                        break;
                    }
                default:
                    unit = str.charAt(str.length() - 1);
                    try {
                        stride = Numbers.parseInt(str, 0, str.length() - 1);
                    } catch (NumericException ignored) {
                        throw invalidPeriod(str, position);
                    }
            }
        }

        // the step's width in the driver's ticks
        private long stepTicks(TimestampDriver driver) {
            return switch (unit) {
                case 'w' -> driver.fromWeeks(stride);
                case 'd' -> driver.fromDays(stride);
                // 'H' alongside 'h' for the same reason getAddMethod takes both: SAMPLE BY
                // spells hours with a capital, and a step this switch does not name is one
                // every random-access path - a sorted read, a LIMIT with an offset - raises on.
                case 'h', 'H' -> driver.fromHours(stride);
                case 'm' -> driver.fromMinutes(stride);
                case 's' -> driver.fromSeconds(stride);
                case 'T' -> driver.fromMillis(stride);
                case 'U', 'u' -> driver.fromMicros(stride);
                default -> {
                    // the driver's add method took the unit, and the calendar units walk by addition
                    assert unit == 'n';
                    yield driver.fromNanos(stride);
                }
            };
        }
    }

    static {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(0, new TableColumnMetadata("generate_series", ColumnType.TIMESTAMP_MICRO));
        metadata.setTimestampIndex(0);
        METADATA_MICROS = metadata;

        final GenericRecordMetadata metadata1 = new GenericRecordMetadata();
        metadata1.add(0, new TableColumnMetadata("generate_series", ColumnType.TIMESTAMP_NANO));
        metadata1.setTimestampIndex(0);
        METADATA_NANOS = metadata1;
    }
}
