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
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.cast.CastStrToGeoHashFunctionFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Long256;
import io.questdb.std.Long256Impl;
import io.questdb.std.Long256Util;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.Uuid;
import io.questdb.std.str.Utf8Sequence;

/**
 * The casts to UUID, LONG256 and GEOHASH, the LONG256 casts to numbers, and the operations that build UUID, LONG128,
 * LONG256 and GEOHASH values.
 */
final class BatchWideCast {
    private BatchWideCast() {
    }

    static BatchKernel compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final BoundExpression arg = call.argumentAt(0);
        final int type = call.getDataType();
        final int from = arg.getDataType();
        if (type == ColumnType.UUID) {
            final TextKernel text = owner.text(arg, input);
            return new Pair(row -> uuidHalf(text, row, false), row -> uuidHalf(text, row, true));
        }
        if (type == ColumnType.LONG256) {
            final LongValue reader;
            if (ColumnType.isVarcharOrString(from) || from == ColumnType.SYMBOL) {
                final TextKernel text = owner.text(arg, input);
                reader = from == ColumnType.VARCHAR ? (row, sink) -> {
                    final Utf8Sequence value = text.varchar(row, false);
                    return value == null ? Long256Impl.NULL_LONG256 : Numbers.parseLong256(value, sink);
                } : (row, sink) -> {
                    final CharSequence value = text.string(row, false);
                    return value == null ? Long256Impl.NULL_LONG256 : Numbers.parseLong256(value, sink);
                };
            } else {
                // a CHAR reads as the digit it holds, as every cast of a CHAR to a number does. Legacy reads the digit too,
                // except that it prints the cast of a column as the code of its character
                final FixedWidthKernel val = owner.argument(arg, from == ColumnType.CHAR ? ColumnType.LONG : from, input);
                reader = (row, sink) -> {
                    final long bits = val.get(row);
                    final long low;
                    switch (ColumnType.tagOf(from)) {
                        case ColumnType.FLOAT -> {
                            final float f = Float.intBitsToFloat((int) bits);
                            if (!Numbers.isFinite(f)) {
                                return Long256Impl.NULL_LONG256;
                            }
                            low = (long) f;
                        }
                        case ColumnType.DOUBLE -> {
                            final double d = Double.longBitsToDouble(bits);
                            if (!Numbers.isFinite(d)) {
                                return Long256Impl.NULL_LONG256;
                            }
                            low = (long) d;
                        }
                        case ColumnType.LONG, ColumnType.TIMESTAMP, ColumnType.DATE -> {
                            if (bits == Numbers.LONG_NULL) {
                                return Long256Impl.NULL_LONG256;
                            }
                            low = bits;
                        }
                        case ColumnType.INT -> {
                            if (bits == Numbers.INT_NULL) {
                                return Long256Impl.NULL_LONG256;
                            }
                            low = bits;
                        }
                        default -> low = bits;
                    }
                    sink.setLow(low);
                    return sink;
                };
            }
            return new LongCast(reader);
        }
        if (ColumnType.isGeoHash(type)) {
            final FixedWidthKernel value;
            final int bits = ColumnType.getGeoHashBits(type);
            if (ColumnType.isGeoHash(from)) {
                final int fromBits = ColumnType.getGeoHashBits(from);
                final int shift = fromBits - bits;
                if (shift < 0) {
                    if (arg instanceof ConstantExpression literal && literal.getLongValue() == GeoHashes.NULL) {
                        return new BatchOperands.Constant(GeoHashes.NULL);
                    }
                    throw SqlException.position(call.getPosition()).put("CAST cannot narrow values from GEOHASH(")
                            .put(fromBits).put("b) to GEOHASH(").put(bits).put("b)");
                }
                final FixedWidthKernel source = owner.value(arg, input);
                value = row -> source.get(row) >> shift;
            } else if (ColumnType.isVarcharOrString(from) || from == ColumnType.SYMBOL || from == ColumnType.CHAR) {
                final TextKernel text = owner.text(arg, input);
                final int position = call.getArgumentPosition(0);
                value = row -> {
                    final CharSequence s = text.ascii(row);
                    try {
                        return CastStrToGeoHashFunctionFactory.parseGeoHash(s, position, bits);
                    } catch (SqlException e) {
                        return GeoHashes.NULL;
                    }
                };
            } else {
                final FixedWidthKernel number = owner.argument(arg, ColumnType.LONG, input);
                value = row -> {
                    final long n = number.get(row);
                    return n == Numbers.LONG_NULL ? GeoHashes.NULL : n;
                };
            }
            return value;
        }
        // a cast to BINARY, LONG128 or INTERVAL casts NULL alone, which binding folds
        throw new AssertionError("no batch cast to " + ColumnType.nameOf(type));
    }

    static BatchKernel operation(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final int type = call.getDataType();
        final ScalarLowering.Operation operation = call.getOverload().getScalarLowering();
        return switch (operation) {
            case TO_UUID, TO_LONG128 -> new Pair(owner.argument(call.argumentAt(0), ColumnType.LONG, input),
                    owner.argument(call.argumentAt(1), ColumnType.LONG, input));
            case TO_LONG256 -> {
                final FixedWidthKernel l0 = owner.argument(call.argumentAt(0), ColumnType.LONG, input);
                final FixedWidthKernel l1 = owner.argument(call.argumentAt(1), ColumnType.LONG, input);
                final FixedWidthKernel l2 = owner.argument(call.argumentAt(2), ColumnType.LONG, input);
                final FixedWidthKernel l3 = owner.argument(call.argumentAt(3), ColumnType.LONG, input);
                yield new LongCast((row, sink) -> {
                    sink.setAll(l0.get(row), l1.get(row), l2.get(row), l3.get(row));
                    return sink;
                });
            }
            case ADD_LONG256 -> {
                final Long256Kernel left = owner.long256(call.argumentAt(0), input);
                final Long256Kernel right = owner.long256(call.argumentAt(1), input);
                yield new LongCast((row, sink) -> Long256Impl.add(sink, left.long256(row, false), right.long256(row, true)));
            }
            case MAKE_GEOHASH -> {
                final FixedWidthKernel lon = owner.argument(call.argumentAt(0), ColumnType.DOUBLE, input);
                final FixedWidthKernel lat = owner.argument(call.argumentAt(1), ColumnType.DOUBLE, input);
                final int bits = ColumnType.getGeoHashBits(type);
                yield (FixedWidthKernel) row -> {
                    final double x = Double.longBitsToDouble(lon.get(row));
                    final double y = Double.longBitsToDouble(lat.get(row));
                    try {
                        return GeoHashes.fromCoordinatesDeg(y, x, bits);
                    } catch (NumericException e) {
                        return GeoHashes.NULL;
                    }
                };
            }
            default -> throw new AssertionError(operation);
        };
    }

    static FixedWidthKernel number(BoundExpression arg, int type, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final Long256Kernel wide = owner.long256(arg, input);
        if (type == ColumnType.DOUBLE) {
            return row -> {
                final Long256 v = wide.long256(row, false);
                return Double.doubleToRawLongBits(Long256Impl.isNull(v) ? Double.NaN : Long256Util.toDouble(v));
            };
        }
        if (type == ColumnType.FLOAT) {
            return row -> {
                final Long256 v = wide.long256(row, false);
                return Float.floatToRawIntBits(Long256Impl.isNull(v) ? Float.NaN : Long256Util.toFloat(v));
            };
        }
        final FixedWidthKernel low = row -> wide.long256(row, false).getLong0();
        return type == ColumnType.LONG ? low : BatchPrimitiveCast.compile(low, ColumnType.LONG, type, owner);
    }

    private static final class LongCast implements Long256Kernel {
        private final Long256Impl a = new Long256Impl();
        private final Long256Impl b = new Long256Impl();
        private final LongValue value;

        private LongCast(LongValue value) {
            this.value = value;
        }

        @Override
        public Long256 long256(int row, boolean secondary) {
            return value.get(row, secondary ? b : a);
        }
    }

    @FunctionalInterface
    private interface LongValue {
        Long256 get(int row, Long256Impl sink);
    }

    private static long uuidHalf(TextKernel text, int row, boolean high) {
        final CharSequence value = text.ascii(row);
        if (value != null) {
            try {
                Uuid.checkDashesAndLength(value);
                return high ? Uuid.parseHi(value) : Uuid.parseLo(value);
            } catch (NumericException ignored) {
            }
        }
        return Numbers.LONG_NULL;
    }

    private static final class Pair implements Value128Kernel {
        private final FixedWidthKernel hi;
        private final FixedWidthKernel lo;

        private Pair(FixedWidthKernel lo, FixedWidthKernel hi) {
            this.lo = lo;
            this.hi = hi;
        }

        @Override
        public long hi(int row) {
            return hi.get(row);
        }

        @Override
        public long lo(int row) {
            return lo.get(row);
        }
    }
}
