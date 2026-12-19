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
import io.questdb.cairo.TimestampDriver;
import io.questdb.griffin.batch.kernel.ColumnKernels;
import io.questdb.std.Numbers;

import java.util.function.IntToDoubleFunction;

final class BatchPrimitiveCast {
    static FixedWidthKernel compile(FixedWidthKernel input, int source, int target, BatchExpressionCompiler owner) {
        final int from = ColumnType.tagOf(source);
        final int to = ColumnType.tagOf(target);
        // a DATE or a microsecond timestamp can overflow nanoseconds, see BatchConversions.convertsWithoutFailure
        if (from == ColumnType.TIMESTAMP) {
            if (to == ColumnType.DATE) {
                final TimestampDriver driver = ColumnType.getTimestampDriver(source);
                return row -> driver.toDate(input.get(row));
            }
            if (to == ColumnType.TIMESTAMP) {
                final TimestampDriver driver = ColumnType.getTimestampDriver(target);
                final FixedWidthKernel converted = row -> driver.from(input.get(row), source);
                return ColumnType.isTimestampNano(target) && ColumnType.isTimestampMicro(source) ? owner.fallible(converted) : converted;
            }
        } else if (from == ColumnType.DATE && to == ColumnType.TIMESTAMP) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(target);
            final FixedWidthKernel converted = row -> driver.fromDate(input.get(row));
            return ColumnType.isTimestampNano(target) ? owner.fallible(converted) : converted;
        }
        if (source == target || isIntegralWidening(from, to)) {
            return input;
        }
        final ColumnKernels conversion = ColumnKernels.conversion(from, to);
        if (conversion != null) {
            return BatchArithmetic.of(conversion, target, input, null, owner);
        }
        if (from == ColumnType.FLOAT || from == ColumnType.DOUBLE) {
            return fromFloating(input, from, to);
        }
        if (from == ColumnType.BOOLEAN && to == ColumnType.CHAR) {
            return row -> input.get(row) != 0 ? 'T' : 'F';
        }
        // a CHAR reads as a digit, which it may not be
        if (from == ColumnType.CHAR && to == ColumnType.BOOLEAN) {
            return owner.fallible(row -> charToBoolean((char) input.get(row)));
        }
        final FixedWidthKernel integer = switch (from) {
            case ColumnType.CHAR -> owner.fallible(row -> digit((char) input.get(row), target));
            case ColumnType.INT -> row -> Numbers.intToLong((int) input.get(row));
            default -> input;
        };
        return switch (to) {
            case ColumnType.BOOLEAN -> row -> {
                final long value = integer.get(row);
                return value != Numbers.LONG_NULL && value != 0 ? 1 : 0;
            };
            case ColumnType.BYTE -> row -> (byte) integer.get(row);
            case ColumnType.SHORT -> row -> (short) integer.get(row);
            case ColumnType.CHAR -> row -> (char) integer.get(row);
            case ColumnType.INT -> row -> {
                final long value = integer.get(row);
                return value == Numbers.LONG_NULL ? Numbers.INT_NULL : (int) value;
            };
            case ColumnType.FLOAT -> row -> Float.floatToRawIntBits(Numbers.longToFloat(integer.get(row)));
            case ColumnType.DOUBLE -> row -> {
                final long value = integer.get(row);
                return Double.doubleToRawLongBits(value == Numbers.LONG_NULL ? Double.NaN : (double) value);
            };
            default -> integer;
        };
    }

    /** Whether an argument getter of the overload's declared {@code target} type reads a {@code source} value. */
    static boolean isWidening(int source, int target) {
        final int from = ColumnType.tagOf(source);
        return switch (ColumnType.tagOf(target)) {
            case ColumnType.BYTE -> from == ColumnType.CHAR;
            case ColumnType.SHORT -> from == ColumnType.BYTE || from == ColumnType.CHAR;
            case ColumnType.CHAR -> from == ColumnType.SHORT;
            case ColumnType.INT -> from == ColumnType.BYTE || from == ColumnType.SHORT || from == ColumnType.CHAR;
            case ColumnType.LONG -> from == ColumnType.BYTE || from == ColumnType.SHORT || from == ColumnType.CHAR || from == ColumnType.INT
                    || from == ColumnType.DATE || from == ColumnType.TIMESTAMP;
            case ColumnType.FLOAT -> from == ColumnType.BYTE || from == ColumnType.SHORT || from == ColumnType.CHAR || from == ColumnType.INT
                    || from == ColumnType.LONG || from == ColumnType.DATE || from == ColumnType.TIMESTAMP;
            case ColumnType.DOUBLE -> from == ColumnType.BYTE || from == ColumnType.SHORT || from == ColumnType.CHAR || from == ColumnType.INT
                    || from == ColumnType.LONG || from == ColumnType.DATE || from == ColumnType.TIMESTAMP || from == ColumnType.FLOAT;
            default -> false;
        };
    }

    static boolean isPrimitive(int type) {
        final int tag = ColumnType.tagOf(type);
        return tag >= ColumnType.BOOLEAN && tag <= ColumnType.DOUBLE;
    }

    private static boolean isIntegralWidening(int from, int to) {
        return switch (to) {
            case ColumnType.SHORT -> from == ColumnType.BYTE;
            case ColumnType.INT -> from == ColumnType.BYTE || from == ColumnType.SHORT;
            case ColumnType.LONG -> from == ColumnType.BYTE || from == ColumnType.SHORT || from == ColumnType.DATE || from == ColumnType.TIMESTAMP;
            default -> false;
        };
    }

    private static int charToBoolean(char value) {
        return switch (value) {
            case '0', 'F', 'f' -> 0;
            case '1', 'T', 't' -> 1;
            default -> throw ImplicitCastException.inconvertibleValue(value, ColumnType.CHAR, ColumnType.BOOLEAN);
        };
    }

    private static int digit(char value, int target) {
        if (value >= '0' && value <= '9') {
            return value - '0';
        }
        throw ImplicitCastException.inconvertibleValue(value, ColumnType.CHAR, target);
    }

    private static FixedWidthKernel fromFloating(FixedWidthKernel input, int from, int to) {
        final IntToDoubleFunction read = from == ColumnType.FLOAT
                ? row -> Float.intBitsToFloat((int) input.get(row))
                : row -> Double.longBitsToDouble(input.get(row));
        return switch (to) {
            case ColumnType.BOOLEAN -> row -> {
                final double value = read.applyAsDouble(row);
                return Double.isFinite(value) && value != 0 ? 1 : 0;
            };
            case ColumnType.BYTE -> row -> (byte) inRange(read.applyAsDouble(row), Byte.MIN_VALUE, Byte.MAX_VALUE, 0);
            case ColumnType.SHORT -> row -> (short) inRange(read.applyAsDouble(row), Short.MIN_VALUE, Short.MAX_VALUE, 0);
            case ColumnType.CHAR -> row -> (char) read.applyAsDouble(row);
            case ColumnType.INT -> {
                final double max = from == ColumnType.FLOAT ? (double) (float) Integer.MAX_VALUE : Integer.MAX_VALUE;
                yield row -> (int) inRange(read.applyAsDouble(row), Integer.MIN_VALUE, max, Numbers.INT_NULL);
            }
            case ColumnType.FLOAT -> row -> Float.floatToRawIntBits((float) inRange(read.applyAsDouble(row), -Float.MAX_VALUE, Float.MAX_VALUE, Double.NaN));
            case ColumnType.DOUBLE -> row -> Double.doubleToRawLongBits(read.applyAsDouble(row));
            default -> row -> (long) inRange(read.applyAsDouble(row), Long.MIN_VALUE, Long.MAX_VALUE, Numbers.LONG_NULL);
        };
    }

    private static double inRange(double value, double min, double max, double otherwise) {
        return value >= min && value <= max ? value : otherwise;
    }
}
