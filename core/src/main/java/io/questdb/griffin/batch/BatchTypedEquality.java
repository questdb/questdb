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
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.TimestampDriver;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.cast.CastStrToGeoHashFunctionFactory;
import io.questdb.griffin.model.ComparedInstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Chars;
import io.questdb.std.Long256FromCharSequenceDecoder;
import io.questdb.std.Long256Impl;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.Uuid;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;

final class BatchTypedEquality {
    static FixedWidthKernel compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final BatchExpressionCompiler.Operands operands = owner.operands(call);
        final boolean negated = operands.isNegated();
        final BoundExpression a = operands.at(0);
        final BoundExpression b = operands.at(1);
        final ScalarLowering.Operation operation = call.getOverload().getScalarLowering();
        return switch (operation) {
            case EQ_GEOHASH, EQ_GEOHASH_STR -> geo(a, b, operation == ScalarLowering.Operation.EQ_GEOHASH_STR, negated, input, owner);
            case EQ_LONG256_STR -> long256(call, operands.index(1), negated, input, owner);
            case EQ_SYMBOL_LONG, EQ_SYMBOL_TIMESTAMP -> symbol(call, a, b, operation == ScalarLowering.Operation.EQ_SYMBOL_TIMESTAMP, negated, input, owner);
            case EQ_UUID_STR -> uuid(call, operands.index(1), negated, input, owner);
            case EQ_INTERVAL -> {
                if (a.getDataType() != b.getDataType()) {
                    yield row -> negated ? 1 : 0;
                }
                final IntervalKernel left = owner.interval(a, input);
                final IntervalKernel right = owner.interval(b, input);
                yield row -> negated != left.interval(row).equals(right.interval(row)) ? 1 : 0;
            }
            default -> throw new AssertionError(operation);
        };
    }

    private static FixedWidthKernel geo(BoundExpression a, BoundExpression b, boolean text, boolean negated, OutputSchema input,
                                        BatchExpressionCompiler owner) throws SqlException {
        final int type = ColumnType.isGeoHash(a.getDataType()) ? a.getDataType() : b.getDataType();
        if (text) {
            final TextKernel string = owner.text(b, input);
            final FixedWidthKernel left = geohash(a, input, owner);
            final int bits = ColumnType.getGeoHashBits(type);
            final int pos = b.getPosition();
            if (b instanceof ConstantExpression) {
                final long hash = CastStrToGeoHashFunctionFactory.parseGeoHash(string.string(0, false), pos, bits);
                return row -> negated != (left.get(row) == hash) ? 1 : 0;
            }
            return row -> {
                final long expected = left.get(row);
                final CharSequence value = string.string(row, false);
                try {
                    return negated != (expected == CastStrToGeoHashFunctionFactory.parseGeoHash(value, pos, bits)) ? 1 : 0;
                } catch (SqlException ignored) {
                    return negated != (expected == GeoHashes.NULL) ? 1 : 0;
                }
            };
        }
        final int rightType = ColumnType.isGeoHash(b.getDataType()) ? b.getDataType() : type;
        // hashes of different precisions differ, except that NULL of any precision equals NULL
        if (type != rightType && !isNullConstant(a) && !isNullConstant(b)) {
            return row -> negated ? 1 : 0;
        }
        final FixedWidthKernel left = geohash(a, input, owner);
        final FixedWidthKernel right = geohash(b, input, owner);
        return row -> negated != (left.get(row) == right.get(row)) ? 1 : 0;
    }

    /** Reads a GEOHASH operand, NULL as the NULL hash. */
    private static FixedWidthKernel geohash(BoundExpression arg, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        return arg.getDataType() == ColumnType.NULL ? new BatchOperands.Constant(GeoHashes.NULL) : owner.value(arg, input);
    }

    private static boolean isNullConstant(BoundExpression arg) {
        return arg instanceof ConstantExpression constant && (constant.getDataType() == ColumnType.NULL || constant.getLongValue() == GeoHashes.NULL);
    }

    /** A LONG256 compared with the number a row-independent hexadecimal text, the argument {@code hex} of the call, holds. */
    private static FixedWidthKernel long256(FunctionExpression call, int hex, boolean negated, OutputSchema input,
                                            BatchExpressionCompiler owner) throws SqlException {
        final Long256Kernel numbers = owner.long256(call.argumentAt(1 - hex), input);
        final Long256Impl expected = new Long256Impl();
        owner.prepare(call, hex, hex + 1, (values, positions) -> parseLong256(values.getQuick(hex).getStrA(null), expected));
        return row -> negated != expected.equals(numbers.long256(row, false)) ? 1 : 0;
    }

    private static void parseLong256(CharSequence value, Long256Impl target) {
        if (value == null) {
            target.copyFrom(Long256Impl.NULL_LONG256);
        } else {
            Long256FromCharSequenceDecoder.decode(value, 2, value.length(), target);
        }
    }

    private static FixedWidthKernel symbol(FunctionExpression call, BoundExpression a, BoundExpression b, boolean timestamp, boolean negated, OutputSchema input,
                                BatchExpressionCompiler owner) throws SqlException {
        final TextKernel text = owner.text(a, input);
        if (timestamp) {
            final int operandType = b.getDataType();
            final boolean isDate = operandType == ColumnType.DATE;
            final FixedWidthKernel value = isDate ? owner.argument(b, ColumnType.DATE, input) : owner.timestamp(b, input);
            final TimestampDriver driver = ComparedInstant.getDriver(operandType);
            final FunctionFactory factory = call.getOverload().getImplementation();
            final boolean isLenient = factory.getPolicyVariant() == factory;
            final ComparedInstant instant = new ComparedInstant();
            return row -> {
                final CharSequence sym = text.string(row, false);
                final long ceil;
                final long floor;
                try {
                    instant.ofText(driver, sym);
                    ceil = instant.getCeil(driver);
                    floor = instant.getFloor(driver);
                } catch (NumericException | ImplicitCastException e) {
                    if (!isLenient) {
                        throw ImplicitCastException.inconvertibleValue(sym, ColumnType.SYMBOL, operandType);
                    }
                    final long v = value.get(row);
                    return negated != (v == Numbers.LONG_NULL) ? 1 : 0;
                }
                final long v = value.get(row);
                return negated != (ceil <= v && v <= floor) ? 1 : 0;
            };
        }
        final FixedWidthKernel value = owner.argument(b, ColumnType.LONG, input);
        final StringSink sink = new StringSink();
        if (b instanceof ConstantExpression) {
            final long n = value.get(0);
            final String expected = n == Numbers.LONG_NULL ? null : Long.toString(n);
            return row -> negated != Chars.equalsNullable(text.string(row, false), expected) ? 1 : 0;
        }
        return row -> {
            final long n = value.get(row);
            sink.clear();
            if (n != Numbers.LONG_NULL) {
                sink.put(n);
            }
            return negated != Chars.equalsNullable(text.string(row, false), n == Numbers.LONG_NULL ? null : sink) ? 1 : 0;
        };
    }

    /** A UUID compared with the text {@code text}, an argument of the call, which parses once when it is row-independent. */
    private static FixedWidthKernel uuid(FunctionExpression call, int text, boolean negated, OutputSchema input,
                                         BatchExpressionCompiler owner) throws SqlException {
        final BoundExpression b = call.argumentAt(text);
        if (b instanceof ConstantExpression || (b.getFunctionFlags() & BoundExpression.RUNTIME_CONSTANT) != 0) {
            final Value128Kernel id = owner.value128(call.argumentAt(1 - text), input);
            final class FixedUuid implements FixedWidthKernel {
                final Uuid expected = new Uuid();
                // a text that is not a UUID equals no value
                boolean valid;

                @Override
                public long get(int row) {
                    return negated != (valid && expected.getHi() == id.hi(row) && expected.getLo() == id.lo(row)) ? 1 : 0;
                }

                void parse(@Nullable CharSequence value) {
                    valid = true;
                    if (value == null) {
                        expected.ofNull();
                    } else {
                        try {
                            expected.of(value);
                        } catch (NumericException ignored) {
                            valid = false;
                        }
                    }
                }
            }
            final FixedUuid fixed = new FixedUuid();
            owner.prepare(call, text, text + 1, (values, positions) -> fixed.parse(values.getQuick(text).getStrA(null)));
            return fixed;
        }
        final TextKernel string = owner.text(b, input);
        final Value128Kernel id = owner.value128(call.argumentAt(1 - text), input);
        return row -> {
            final CharSequence value = string.string(row, false);
            final long lo = id.lo(row);
            final long hi = id.hi(row);
            if (value == null) {
                return negated != Uuid.isNull(lo, hi) ? 1 : 0;
            }
            try {
                Uuid.checkDashesAndLength(value);
                return negated != (hi == Uuid.parseHi(value) && lo == Uuid.parseLo(value)) ? 1 : 0;
            } catch (NumericException ignored) {
                return negated ? 1 : 0;
            }
        };
    }
}
