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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.griffin.DecimalUtil;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Decimal256;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;

import java.math.RoundingMode;

/** The casts to and from DECIMAL. */
final class BatchDecimalCast {
    private BatchDecimalCast() {
    }

    static DecimalKernel toDecimal(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final BoundExpression arg = call.argumentAt(0);
        final int to = call.getDataType();
        final int pos = call.getArgumentPosition(0);
        final int castPosition = call.getPosition();
        final int from = arg.getDataType();
        final int precision = ColumnType.getDecimalPrecision(to);
        final int scale = ColumnType.getDecimalScale(to);
        final DecimalKernel reader;
        switch (ColumnType.tagOf(from)) {
            case ColumnType.STRING, ColumnType.SYMBOL, ColumnType.CHAR, ColumnType.VARCHAR -> {
                final TextKernel text = owner.text(arg, input);
                reader = from == ColumnType.VARCHAR ? (row, value) -> {
                    final Utf8Sequence seq = text.varchar(row, false);
                    if (seq == null) {
                        value.ofRawNull();
                    } else {
                        try {
                            value.ofString(seq.asAsciiCharSequence(), precision, scale);
                        } catch (NumericException ex) {
                            throw ImplicitCastException.inconvertibleValue(seq, from, to).position(pos);
                        }
                    }
                } : (row, value) -> {
                    final CharSequence str = text.string(row, false);
                    if (str == null) {
                        value.ofRawNull();
                    } else {
                        try {
                            value.ofString(str, precision, scale);
                        } catch (NumericException ex) {
                            throw ImplicitCastException.inconvertibleValue(str, from, to).position(pos);
                        }
                    }
                };
            }
            case ColumnType.FLOAT, ColumnType.DOUBLE -> {
                final FixedWidthKernel number = owner.argument(arg, from, input);
                if (from == ColumnType.FLOAT) {
                    final StringSink sink = new StringSink();
                    reader = (row, value) -> {
                        final float f = Float.intBitsToFloat((int) number.get(row));
                        if (!Numbers.isFinite(f)) {
                            value.ofRawNull();
                        } else {
                            sink.clear();
                            sink.put(f);
                            try {
                                value.ofString(sink, 0, sink.length(), precision, scale, false, true);
                            } catch (NumericException ex) {
                                throw ImplicitCastException.inconvertibleValue(sink, from, to).position(pos);
                            }
                        }
                    };
                } else {
                    reader = (row, value) -> {
                        final double d = Double.longBitsToDouble(number.get(row));
                        if (!Numbers.isFinite(d)) {
                            value.ofRawNull();
                        } else {
                            try {
                                Numbers.doubleToDecimal(d, value, precision, scale, true);
                            } catch (NumericException ex) {
                                throw ImplicitCastException.inconvertibleValue(d, from, to).position(pos);
                            }
                        }
                    };
                }
            }
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP -> {
                final int integerType = from == ColumnType.DATE || ColumnType.isTimestamp(from) ? ColumnType.LONG : from;
                final FixedWidthKernel number = owner.argument(arg, integerType, input);
                final int integerDigits = precision - scale;
                final long max = integerDigits == 0 ? 0 : Numbers.getMaxValue(integerDigits);
                reader = (row, value) -> {
                    final long v = number.get(row);
                    if (integerType == ColumnType.INT && v == Numbers.INT_NULL || integerType == ColumnType.LONG && v == Numbers.LONG_NULL) {
                        value.ofRawNull();
                    } else if (integerDigits < 19 && (v > max || v < -max)) {
                        throw ImplicitCastException.inconvertibleValue(v, integerType, to).position(pos);
                    } else {
                        value.ofLong(v, 0);
                        value.rescale(scale);
                    }
                };
            }
            case ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32, ColumnType.DECIMAL64, ColumnType.DECIMAL128, ColumnType.DECIMAL256 -> {
                final DecimalKernel source = owner.decimal(arg, input);
                final int sourceScale = ColumnType.getDecimalScale(from);
                if (sourceScale == scale && ColumnType.getDecimalPrecision(from) <= precision) {
                    reader = source;
                } else {
                    final Decimal256 original = new Decimal256();
                    reader = (row, value) -> {
                        source.load(row, original);
                        value.copyFrom(original);
                        if (!value.isNull()) {
                            try {
                                value.rescale(scale);
                            } catch (NumericException ex) {
                                throw ImplicitCastException.inconvertibleValue(original, from, to).position(castPosition);
                            }
                            if (!value.comparePrecision(precision)) {
                                if (sourceScale == scale) {
                                    original.setScale(0);
                                }
                                throw ImplicitCastException.inconvertibleValue(original, from, to).position(castPosition);
                            }
                        }
                    };
                }
            }
            case ColumnType.NULL -> reader = (row, value) -> value.ofRawNull();
            // a decimal casts from text, numbers, temporal values and decimals
            default -> throw new AssertionError("no decimal cast of " + ColumnType.nameOf(from));
        }
        return reader;
    }

    static FixedWidthKernel toNumber(BoundExpression arg, int to, int position, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final int type = arg.getDataType();
        final int precision = ColumnType.getDecimalPrecision(type);
        final int scale = ColumnType.isDecimal(type) ? ColumnType.getDecimalScale(type) : 0;
        final Decimal256 original = new Decimal256();
        if (to == ColumnType.DOUBLE || to == ColumnType.FLOAT) {
            final DecimalKernel source = owner.decimal(arg, input);
            final StringSink sink = new StringSink();
            return to == ColumnType.DOUBLE ? row -> {
                source.load(row, original);
                return Double.doubleToRawLongBits(original.isNull() ? Double.NaN : DecimalUtil.toDouble(sink, original, scale, precision));
            } : row -> {
                source.load(row, original);
                return Float.floatToRawIntBits(original.isNull() ? Float.NaN : DecimalUtil.toFloat(sink, original, scale, precision));
            };
        }
        final long min;
        final long max;
        switch (to) {
            case ColumnType.BYTE -> {
                min = Byte.MIN_VALUE;
                max = Byte.MAX_VALUE;
            }
            case ColumnType.SHORT -> {
                min = Short.MIN_VALUE;
                max = Short.MAX_VALUE;
            }
            case ColumnType.INT -> {
                min = Integer.MIN_VALUE;
                max = Integer.MAX_VALUE;
            }
            case ColumnType.LONG -> {
                min = Long.MIN_VALUE;
                max = Long.MAX_VALUE;
            }
            // a decimal casts to DOUBLE, FLOAT and the integers
            default -> throw new AssertionError("no cast of a decimal to " + ColumnType.nameOf(to));
        }
        final DecimalKernel source = owner.decimal(arg, input);
        final long nil = FixedBits.nullOf(to);
        final Decimal256 rounded = scale > 0 ? new Decimal256() : original;
        return row -> {
            source.load(row, original);
            if (original.isNull()) {
                return nil;
            }
            if (scale > 0) {
                rounded.copyFrom(original);
                rounded.round(0, RoundingMode.DOWN);
            }
            if (rounded.isNegative() ? Decimal256.compare(rounded, -1, -1, -1, min) < 0 : Decimal256.compare(rounded, 0, 0, 0, max) > 0) {
                throw ImplicitCastException.inconvertibleValue(original, type, to).position(position);
            }
            return rounded.getLl();
        };
    }
}
