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
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.TimestampDriver;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Decimal256;
import io.questdb.std.Interval;
import io.questdb.std.Numbers;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8StringSink;

/** Casts to STRING and VARCHAR: the text of a value of any type. */
final class BatchTextCast {
    private BatchTextCast() {
    }

    static TextKernel compile(BoundExpression arg, int targetType, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final boolean utf8 = targetType == ColumnType.VARCHAR;
        final int type = arg.getDataType();
        final Writer writer;
        if (type == ColumnType.STRING || type == ColumnType.SYMBOL || type == ColumnType.VARCHAR) {
            final TextKernel operand = owner.text(arg, input);
            if (utf8) {
                writer = (row, secondary, sink) -> {
                    final Utf8Sequence value = operand.varchar(row, secondary);
                    sink.put(value);
                    return value != null;
                };
            } else {
                writer = (row, secondary, sink) -> {
                    final CharSequence value = operand.string(row, secondary);
                    sink.put(value);
                    return value != null;
                };
            }
        } else if (type == ColumnType.UUID) {
            final Value128Kernel value = owner.value128(arg, input);
            writer = (row, secondary, sink) -> SqlUtil.implicitCastUuidAsStr(value.lo(row), value.hi(row), sink);
        } else if (type == ColumnType.LONG256) {
            final Long256Kernel value = owner.long256(arg, input);
            writer = (row, secondary, sink) -> SqlUtil.implicitCastLong256AsStr(value.long256(row, false), sink);
        } else if (ColumnType.isGeoHash(type)) {
            final FixedWidthKernel value = owner.value(arg, input);
            final int flags = GeoHashes.getBitFlags(type);
            writer = (row, secondary, sink) -> {
                final long hash = value.get(row);
                if (hash != GeoHashes.NULL) {
                    GeoHashes.appendNoQuotes(hash, flags, sink);
                }
                return true;
            };
        } else if (ColumnType.isInterval(type)) {
            final IntervalKernel value = owner.interval(arg, input);
            writer = (row, secondary, sink) -> putInterval(value.interval(row), type, sink);
        } else if (ColumnType.isDecimal(type)) {
            final DecimalKernel decimal = owner.decimal(arg, input);
            final Decimal256 scratch = new Decimal256();
            final int scale = ColumnType.getDecimalScale(type);
            final int precision = ColumnType.getDecimalPrecision(type);
            writer = (row, secondary, sink) -> {
                decimal.load(row, scratch);
                if (scratch.isNull()) {
                    return false;
                }
                Decimal256.toSink(sink, scratch.getHh(), scratch.getHl(), scratch.getLh(), scratch.getLl(), scale, precision);
                return true;
            };
        } else {
            final FixedWidthKernel value = owner.value(arg, input);
            final NumericWriter numeric = numeric(type);
            writer = (row, secondary, sink) -> numeric.put(value.get(row), sink);
        }
        return utf8 ? new Utf8(writer) : new Utf16(writer);
    }

    private static NumericWriter numeric(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.BOOLEAN -> (bits, sink) -> {
                sink.put(bits != 0);
                return true;
            };
            case ColumnType.BYTE, ColumnType.SHORT -> (bits, sink) -> {
                sink.put((int) bits);
                return true;
            };
            case ColumnType.CHAR -> (bits, sink) -> {
                if (bits == 0) {
                    return false;
                }
                sink.put((char) bits);
                return true;
            };
            case ColumnType.INT -> (bits, sink) -> {
                if ((int) bits == Numbers.INT_NULL) {
                    return false;
                }
                sink.put((int) bits);
                return true;
            };
            case ColumnType.LONG -> (bits, sink) -> {
                if (bits == Numbers.LONG_NULL) {
                    return false;
                }
                sink.put(bits);
                return true;
            };
            case ColumnType.FLOAT -> (bits, sink) -> {
                final float value = Float.intBitsToFloat((int) bits);
                if (Numbers.isNull(value)) {
                    return false;
                }
                sink.put(value);
                return true;
            };
            case ColumnType.DOUBLE -> (bits, sink) -> {
                final double value = Double.longBitsToDouble(bits);
                if (Numbers.isNull(value)) {
                    return false;
                }
                sink.put(value);
                return true;
            };
            case ColumnType.DATE -> (bits, sink) -> {
                if (bits == Numbers.LONG_NULL) {
                    return false;
                }
                sink.putISODateMillis(bits);
                return true;
            };
            case ColumnType.TIMESTAMP -> {
                final TimestampDriver driver = ColumnType.getTimestampDriver(type);
                yield (bits, sink) -> {
                    if (bits == Numbers.LONG_NULL) {
                        return false;
                    }
                    driver.append(sink, bits);
                    return true;
                };
            }
            case ColumnType.IPv4 -> (bits, sink) -> {
                if ((int) bits == Numbers.IPv4_NULL) {
                    return false;
                }
                Numbers.intToIPv4Sink(sink, (int) bits);
                return true;
            };
            // a text cast of any other type casts through the reader of its value class
            default -> throw new AssertionError("no text cast of " + ColumnType.nameOf(type));
        };
    }

    private static boolean putInterval(Interval value, int type, CharSink<?> sink) {
        if (Interval.NULL.equals(value)) {
            return false;
        }
        value.toSink(sink, type);
        return true;
    }

    @FunctionalInterface
    private interface NumericWriter {
        boolean put(long value, CharSink<?> sink);
    }

    @FunctionalInterface
    private interface Writer {
        boolean put(int row, boolean secondary, CharSink<?> sink);
    }

    private static final class Utf16 extends Utf16Result {
        private final Writer writer;

        Utf16(Writer writer) {
            this.writer = writer;
        }

        @Override
        public CharSequence string(int row, boolean secondary) {
            final StringSink sink = sink(secondary);
            sink.clear();
            return writer.put(row, secondary, sink) ? sink : null;
        }
    }

    private static final class Utf8 extends Utf8Result {
        private final Writer writer;

        Utf8(Writer writer) {
            this.writer = writer;
        }

        @Override
        public Utf8Sequence varchar(int row, boolean secondary) {
            final Utf8StringSink sink = sink(secondary);
            sink.clear();
            return writer.put(row, secondary, sink) ? sink : null;
        }
    }
}
