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

package io.questdb.griffin.batch;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.date.AbstractTimestampFloorFromOffsetFunctionFactory;
import io.questdb.griffin.engine.functions.date.DateTruncFunctionFactory;
import io.questdb.griffin.engine.functions.date.TimestampAddFunctionFactory;
import io.questdb.griffin.engine.functions.date.TimestampAddWithTimezoneFunctionFactory;
import io.questdb.griffin.engine.functions.date.TimestampFloorFunctionFactory;
import io.questdb.griffin.engine.functions.date.ToTimezoneTimestampFunctionFactory;
import io.questdb.griffin.engine.functions.date.VarcharDateFunctionUtils;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Chars;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.datetime.DateFormat;
import io.questdb.std.datetime.DateLocale;
import io.questdb.std.datetime.DateLocaleFactory;
import io.questdb.std.datetime.TimeZoneRules;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.millitime.DateFormatFactory;
import io.questdb.std.datetime.millitime.DateFormatUtils;
import io.questdb.std.datetime.millitime.Dates;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;

import java.util.function.LongUnaryOperator;

final class BatchTemporal {
    static FixedWidthKernel compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final ScalarLowering.Operation operation = call.getOverload().getScalarLowering();
        return switch (operation) {
            case NOW -> {
                final Now now = new Now(call.getDataType());
                owner.register(now);
                yield now;
            }
            case SYSDATE -> {
                final MillisecondClock clock = owner.getConfiguration().getMillisecondClock();
                yield row -> clock.getTicks();
            }
            case SYSTIMESTAMP, SYSTIMESTAMP_NS -> {
                final SystemTimestamp timestamp = new SystemTimestamp(operation == ScalarLowering.Operation.SYSTIMESTAMP_NS);
                owner.register(timestamp);
                yield timestamp;
            }
            case TIMESTAMP_FLOOR_OFFSET, TIMESTAMP_FLOOR_OFFSET_UTC ->
                    floorOffset(call, input, owner, operation == ScalarLowering.Operation.TIMESTAMP_FLOOR_OFFSET_UTC);
            case PG_POSTMASTER_START_TIME -> row -> Micros.STARTUP_TIMESTAMP;
            case INTERVAL_START, INTERVAL_END -> owner.intervalEndpoint(call.argumentAt(0), input, operation == ScalarLowering.Operation.INTERVAL_END);
            case TIMESTAMP_SEQUENCE -> sequence(call, input, owner);
            case TIMESTAMP_SHUFFLE -> shuffle(call, owner);
            case DATEADD -> add(call, input, owner);
            case DATEADD_WITH_TIMEZONE -> addWithZone(call, input, owner);
            case DATEDIFF -> diff(call, input, owner);
            case EXTRACT -> {
                final ConstantExpression part = BatchExpressionCompiler.constantArgument(call, 0);
                final BoundExpression arg = call.argumentAt(1);
                final FixedWidthKernel ts = owner.timestamp(arg, input);
                final TimestampDriver driver = ColumnType.getTimestampDriver(ColumnType.getTimestampType(arg.getDataType()));
                final LongUnaryOperator extract = BatchTimestampPart.extract(FunctionInstantiator.constantFunction(part).getStrA(null), part.getPosition(), driver);
                yield row -> extract.applyAsLong(ts.get(row));
            }
            case DATE_TRUNC, TIMESTAMP_CEIL, TIMESTAMP_FLOOR, TIMESTAMP_FLOOR_FROM -> truncate(operation, call, input, owner);
            case ADD_TIMESTAMP_LONG, SUB_TIMESTAMP_LONG -> {
                final FixedWidthKernel ts = owner.timestamp(call.argumentAt(0), input);
                final FixedWidthKernel delta = owner.argument(call.argumentAt(1), ColumnType.LONG, input);
                final boolean add = operation == ScalarLowering.Operation.ADD_TIMESTAMP_LONG;
                yield row -> {
                    final long value = ts.get(row);
                    final long offset = delta.get(row);
                    return value == Numbers.LONG_NULL || offset == Numbers.LONG_NULL ? Numbers.LONG_NULL : add ? value + offset : value - offset;
                };
            }
            case TO_DATE, TO_PG_DATE, TO_TIMESTAMP -> parse(operation, call, input, owner);
            case TO_TIMEZONE, TO_UTC -> zone(call, input, owner, operation == ScalarLowering.Operation.TO_UTC);
            default -> throw new AssertionError(operation);
        };
    }

    static TextKernel format(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final ConstantExpression constant = BatchExpressionCompiler.constantArgument(call, 1);
        final CharSequence pattern = FunctionInstantiator.constantFunction(constant).getStrA(null);
        if (pattern == null) {
            throw SqlException.$(constant.getPosition(), "format must not be null");
        }
        final BoundExpression arg = call.argumentAt(0);
        final boolean date = call.getOverload().getArgType(0) == ColumnType.DATE;
        final FixedWidthKernel value = date ? owner.argument(arg, ColumnType.DATE, input) : owner.timestamp(arg, input);
        final DateFormat format = date ? DateFormatFactory.INSTANCE.get(pattern)
                : ColumnType.getTimestampDriver(ColumnType.getImplicitTimestampType(arg.getDataType())).getTimestampDateFormatFactory().get(pattern);
        final DateLocale locale = owner.getConfiguration().getDefaultDateLocale();
        return new Utf16Result() {
            @Override
            public CharSequence string(int row, boolean secondary) {
                final long ts = value.get(row);
                if (ts == Numbers.LONG_NULL) {
                    return null;
                }
                final StringSink sink = sink(secondary);
                sink.clear();
                format.format(ts, locale, "Z", sink);
                return sink;
            }
        };
    }

    private static FixedWidthKernel add(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final BoundExpression period = call.argumentAt(0);
        final BoundExpression stride = call.argumentAt(1);
        final FixedWidthKernel count = owner.argument(stride, ColumnType.INT, input);
        final FixedWidthKernel ts = owner.timestamp(call.argumentAt(2), input);
        final int type = call.getDataType();
        if (period instanceof ConstantExpression constant) {
            final char unit = FunctionInstantiator.constantFunction(constant).getChar(null);
            final TimestampDriver.TimestampAddMethod method = TimestampAddFunctionFactory.addMethod(unit, type, period.getPosition());
            return row -> {
                final int n = (int) count.get(row);
                final long t = ts.get(row);
                return n == Numbers.INT_NULL || t == Numbers.LONG_NULL ? Numbers.LONG_NULL : method.add(t, n);
            };
        }
        final FixedWidthKernel unit = owner.argument(period, ColumnType.CHAR, input);
        final int position = stride.getPosition();
        final TimestampDriver driver = ColumnType.getTimestampDriver(type);
        return row -> {
            final char u = (char) unit.get(row);
            final int n = (int) count.get(row);
            final long t = ts.get(row);
            if (n == Numbers.INT_NULL) {
                throw CairoException.nonCritical().position(position).put("`null` is not a valid stride");
            }
            return t == Numbers.LONG_NULL ? Numbers.LONG_NULL : driver.add(t, u, n);
        };
    }

    private static FixedWidthKernel addWithZone(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final BoundExpression period = call.argumentAt(0);
        final BoundExpression stride = call.argumentAt(1);
        final BoundExpression zone = call.argumentAt(3);
        final FixedWidthKernel ts = owner.timestamp(call.argumentAt(2), input);
        final FixedWidthKernel count = owner.argument(stride, ColumnType.INT, input);
        final int type = call.getDataType();
        final int stridePosition = stride.getPosition();
        if (period instanceof ConstantExpression unit && zone instanceof ConstantExpression name) {
            final TimeZoneRules rules = TimestampAddWithTimezoneFunctionFactory.constantZone(
                    FunctionInstantiator.constantFunction(name).getStrA(null), type, zone.getPosition());
            final TimestampDriver.TimestampAddMethod method = TimestampAddFunctionFactory.addMethod(
                    FunctionInstantiator.constantFunction(unit).getChar(null), type, period.getPosition());
            return row -> {
                final long t = ts.get(row);
                final int n = (int) count.get(row);
                if (n == Numbers.INT_NULL) {
                    throw CairoException.nonCritical().position(stridePosition).put("`null` is not a valid stride");
                }
                return TimestampAddWithTimezoneFunctionFactory.compute(t, rules, n, method);
            };
        }
        final FixedWidthKernel unit = owner.argument(period, ColumnType.CHAR, input);
        final TextKernel text = owner.text(zone, input);
        final TimestampDriver driver = ColumnType.getTimestampDriver(type);
        final int periodPosition = period.getPosition();
        final int zonePosition = zone.getPosition();
        return row -> TimestampAddWithTimezoneFunctionFactory.add(driver, ts.get(row),
                (int) count.get(row), (char) unit.get(row), text.string(row, false), stridePosition, periodPosition, zonePosition);
    }

    private static FixedWidthKernel diff(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final BoundExpression period = call.argumentAt(0);
        final BoundExpression start = call.argumentAt(1);
        final BoundExpression end = call.argumentAt(2);
        final int startType = ColumnType.getTimestampType(start.getDataType());
        final int endType = ColumnType.getTimestampType(end.getDataType());
        final TimestampDriver driver = ColumnType.getTimestampDriver(ColumnType.getImplicitTimestampType(start.getDataType(), end.getDataType()));
        final FixedWidthKernel a = owner.timestamp(start, input);
        final FixedWidthKernel b = owner.timestamp(end, input);
        if (period instanceof ConstantExpression constant) {
            final TimestampDriver.TimestampDiffMethod method = driver.getTimestampDiffMethod(FunctionInstantiator.constantFunction(constant).getChar(null));
            if (method == null) {
                return row -> Numbers.LONG_NULL;
            }
            return row -> {
                final long l = driver.from(a.get(row), startType);
                final long r = driver.from(b.get(row), endType);
                return l == Numbers.LONG_NULL || r == Numbers.LONG_NULL ? Numbers.LONG_NULL : method.diff(l, r);
            };
        }
        final FixedWidthKernel unit = owner.argument(period, ColumnType.CHAR, input);
        return row -> driver.getPeriodBetween((char) unit.get(row), a.get(row), b.get(row), startType, endType);
    }

    private static FixedWidthKernel floorOffset(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner, boolean utc) throws SqlException {
        final ConstantExpression unit = BatchExpressionCompiler.constantArgument(call, 0);
        final ConstantExpression from = BatchExpressionCompiler.constantArgument(call, 2);
        final FixedWidthKernel ts = owner.timestamp(call.argumentAt(1), input);
        final TimestampDriver driver = ColumnType.getTimestampDriver(call.getDataType());
        final String units = Chars.toString(FunctionInstantiator.constantFunction(unit).getStrA(null));
        final long originValue = FunctionInstantiator.constantFunction(from).getTimestamp(null);
        final long origin = originValue == Numbers.LONG_NULL ? Numbers.LONG_NULL : driver.from(originValue, ColumnType.getTimestampType(from.getDataType()));
        final int unitPosition = unit.getPosition();
        final int offsetPosition = call.argumentAt(3).getPosition();
        final int zonePosition = call.argumentAt(4).getPosition();

        final class Floor implements FixedWidthKernel {
            private LongUnaryOperator operation;

            @Override
            public long get(int row) {
                final long value = ts.get(row);
                return value == Numbers.LONG_NULL ? value : operation.applyAsLong(value);
            }
        }
        final Floor floor = new Floor();
        owner.prepare(call, 3, 5, (values, positions) -> floor.operation = AbstractTimestampFloorFromOffsetFunctionFactory.columnFloor(driver, units,
                unitPosition, origin, values.getQuick(3).getStrA(null), offsetPosition, values.getQuick(4).getStrA(null), zonePosition, utc));
        return floor;
    }

    private static FixedWidthKernel sequence(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final BoundExpression first = call.argumentAt(0);
        final boolean constant = first instanceof ConstantExpression;
        final long initial;
        final FixedWidthKernel start;
        if (first instanceof ConstantExpression c) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(call.getDataType());
            initial = driver.from(FunctionInstantiator.constantFunction(c).getTimestamp(null), c.getDataType());
            if (initial == Numbers.LONG_NULL) {
                return row -> Numbers.LONG_NULL;
            }
            start = null;
        } else {
            initial = 0;
            start = first.getDataType() == ColumnType.SYMBOL ? BatchConversions.textNumber(first, ColumnType.LONG, input, owner)
                    : owner.argument(first, ColumnType.LONG, input);
        }
        final FixedWidthKernel step = owner.argument(call.argumentAt(1), ColumnType.LONG, input);
        class Sequence implements FixedWidthKernel, BatchKernel.State {
            private long next;

            @Override
            public long get(int row) {
                final long value = next;
                next += step.get(row);
                return constant ? value : value + start.get(row);
            }

            @Override
            public void open(SymbolTableSource source, SqlExecutionContext context) {
                toTop();
            }

            // timestamp_sequence rewinds its counter independently of its start and increment
            @Override
            public boolean isRewindingArguments() {
                return false;
            }

            @Override
            public void toTop() {
                next = initial;
            }
        }
        final Sequence sequence = new Sequence();
        owner.register(sequence);
        return sequence;
    }

    private static FixedWidthKernel shuffle(FunctionExpression call, BatchExpressionCompiler owner) {
        final ConstantExpression first = BatchExpressionCompiler.constantArgument(call, 0);
        final ConstantExpression last = BatchExpressionCompiler.constantArgument(call, 1);
        final TimestampDriver driver = ColumnType.getTimestampDriver(call.getDataType());
        final long a = driver.from(FunctionInstantiator.constantFunction(first).getTimestamp(null), ColumnType.getTimestampType(first.getDataType()));
        final long b = driver.from(FunctionInstantiator.constantFunction(last).getTimestamp(null), ColumnType.getTimestampType(last.getDataType()));
        if (a == Numbers.LONG_NULL || b == Numbers.LONG_NULL) {
            return row -> Numbers.LONG_NULL;
        }
        final long start = Math.min(a, b);
        final long range = Math.max(a, b) - start;
        class Shuffle implements FixedWidthKernel, BatchKernel.State {
            private Rnd random;

            @Override
            public long get(int row) {
                return start + random.nextPositiveLong() % range;
            }

            @Override
            public void open(SymbolTableSource source, SqlExecutionContext context) {
                random = context.getRandom();
            }
        }
        final Shuffle shuffle = new Shuffle();
        owner.register(shuffle);
        return shuffle;
    }

    private static FixedWidthKernel parse(ScalarLowering.Operation operation, FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {        final TextKernel text = owner.text(call.argumentAt(0), input);
        final boolean utf8 = call.getOverload().getArgType(0) == ColumnType.VARCHAR;
        if (call.getArgumentCount() == 1 && operation != ScalarLowering.Operation.TO_PG_DATE) {
            return row -> {
                try {
                    return utf8 ? Numbers.parseLong(text.varchar(row, false)) : Numbers.parseLong(text.string(row, false));
                } catch (NumericException e) {
                    return Numbers.LONG_NULL;
                }
            };
        }
        final DateFormat format;
        final DateLocale locale;
        final boolean ascii;
        if (call.getArgumentCount() == 1) {
            format = DateFormatUtils.PG_DATE_FORMAT;
            locale = DateLocaleFactory.EN_LOCALE;
            ascii = true;
        } else {
            final ConstantExpression constant = BatchExpressionCompiler.constantArgument(call, 1);
            final CharSequence pattern = FunctionInstantiator.constantFunction(constant).getStrA(null);
            if (pattern == null) {
                throw SqlException.$(constant.getPosition(), "pattern is required");
            }
            final int type = call.getDataType();
            format = type == ColumnType.DATE ? DateFormatFactory.INSTANCE.get(pattern) : ColumnType.getTimestampDriver(type).getTimestampDateFormatFactory().get(pattern);
            locale = owner.getConfiguration().getDefaultDateLocale();
            ascii = utf8 && VarcharDateFunctionUtils.isAsciiOnlyPattern(pattern);
        }
        if (utf8 && !ascii) {
            return row -> VarcharDateFunctionUtils.parse(text.varchar(row, false), format, locale);
        }
        return row -> {
            final CharSequence value;
            if (utf8) {
                final Utf8Sequence v = text.varchar(row, false);
                value = v == null ? null : v.asAsciiCharSequence();
            } else {
                value = text.string(row, false);
            }
            try {
                return value == null ? Numbers.LONG_NULL : format.parse(value, locale);
            } catch (NumericException e) {
                return Numbers.LONG_NULL;
            }
        };
    }

    private static FixedWidthKernel truncate(ScalarLowering.Operation operation, FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final ConstantExpression constant = BatchExpressionCompiler.constantArgument(call, 0);
        final int position = constant.getPosition();
        final TimestampDriver driver = ColumnType.getTimestampDriver(call.getDataType());
        final FixedWidthKernel ts = owner.timestamp(call.argumentAt(1), input);
        final CharSequence units = FunctionInstantiator.constantFunction(constant).getStrA(null);
        final TimestampDriver.TimestampFloorMethod floor;
        switch (operation) {
            case DATE_TRUNC -> floor = driver.getTimestampFloorMethod(DateTruncFunctionFactory.unit(units, position));
            case TIMESTAMP_FLOOR -> floor = TimestampFloorFunctionFactory.floorMethod(driver, units, position);
            case TIMESTAMP_CEIL -> {
                final char unit = FunctionInstantiator.constantFunction(constant).getChar(null);
                final TimestampDriver.TimestampCeilMethod ceil = driver.getTimestampCeilMethod(unit);
                floor = ceil::ceil;
            }
            case TIMESTAMP_FLOOR_FROM -> {
                final ConstantExpression origin = BatchExpressionCompiler.constantArgument(call, 2);
                final int stride = CommonUtils.getStrideMultiple(units, position);
                final char unit = CommonUtils.getStrideUnit(units, position);
                final long from = FunctionInstantiator.constantFunction(origin).getTimestamp(null);
                final long offset = from == Numbers.LONG_NULL ? Numbers.LONG_NULL : driver.from(from, ColumnType.getTimestampType(origin.getDataType()));
                final TimestampDriver.TimestampFloorWithOriginMethod method = driver.getTimestampFloorWithOriginMethod(unit);
                floor = t -> method.floor(t, stride, offset);
            }
            default -> throw new AssertionError(operation);
        }
        return row -> {
            final long t = ts.get(row);
            return t == Numbers.LONG_NULL ? t : floor.floor(t);
        };
    }

    private static FixedWidthKernel zone(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner, boolean utc) throws SqlException {
        final FixedWidthKernel ts = owner.timestamp(call.argumentAt(0), input);
        final BoundExpression zone = call.argumentAt(1);
        final int type = call.getDataType();
        final TimestampDriver driver = ColumnType.getTimestampDriver(type);
        if (zone instanceof ConstantExpression c) {
            final CharSequence name = FunctionInstantiator.constantFunction(c).getStrA(null);
            return fixedZone(ts, name, zone.getPosition(), type, utc);
        }
        if ((zone.getFunctionFlags() & BoundExpression.RUNTIME_CONSTANT) != 0 && owner.isRowIndependent(zone)) {
            final int position = zone.getPosition();
            final class RuntimeZone implements FixedWidthKernel {
                private FixedWidthKernel convert;

                @Override
                public long get(int row) {
                    return convert.get(row);
                }
            }
            final RuntimeZone runtime = new RuntimeZone();
            owner.prepare(call, 1, 2, (values, positions) -> runtime.convert = fixedZone(ts, values.getQuick(1).getStrA(null), position, type, utc));
            return runtime;
        }
        final TextKernel text = owner.text(zone, input);
        return row -> {
            final long t = ts.get(row);
            if (t == Numbers.LONG_NULL) {
                return t;
            }
            final CharSequence name = text.string(row, false);
            if (name == null) {
                return t;
            }
            try {
                return utc ? driver.toUTC(t, DateLocaleFactory.EN_LOCALE, name) : driver.toTimezone(t, DateLocaleFactory.EN_LOCALE, name);
            } catch (NumericException e) {
                return t;
            }
        };
    }

    private static FixedWidthKernel fixedZone(FixedWidthKernel ts, CharSequence name, int position, int type, boolean utc) throws SqlException {
        final TimeZoneRules rules = ToTimezoneTimestampFunctionFactory.constantZoneRules(name, position, type);
        final long offset = rules == null ? ColumnType.getTimestampDriver(type).fromMinutes(Numbers.decodeLowInt(Dates.parseOffset(name, 0, name.length()))) : 0;
        return row -> {
            final long t = ts.get(row);
            if (t == Numbers.LONG_NULL) {
                return t;
            }
            return utc ? t - (rules == null ? offset : rules.getLocalOffset(t)) : t + (rules == null ? offset : rules.getOffset(t));
        };
    }

    private static final class Now extends BatchOperands.Constant implements BatchKernel.State {
        private final int type;

        private Now(int type) {
            super(0);
            this.type = type;
        }

        @Override
        public void open(SymbolTableSource source, SqlExecutionContext context) {
            value = context.getNow(type);
        }
    }

    /** The clock of the execution's context, which each row reads. */
    private static final class SystemTimestamp implements FixedWidthKernel, BatchKernel.State {
        private final boolean nanos;
        private SqlExecutionContext context;

        private SystemTimestamp(boolean nanos) {
            this.nanos = nanos;
        }

        @Override
        public void cursorClosed() {
            context = null;
        }

        @Override
        public long get(int row) {
            return nanos ? context.getNanosecondTimestamp() : context.getMicrosecondTimestamp();
        }

        @Override
        public void open(SymbolTableSource source, SqlExecutionContext context) {
            this.context = context;
        }
    }
}
