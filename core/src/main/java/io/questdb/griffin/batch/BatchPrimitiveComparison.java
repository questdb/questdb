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
import io.questdb.cairo.MillisTimestampDriver;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.batch.kernel.ColumnKernels;
import io.questdb.griffin.engine.functions.TemporalTextFunctionFactory;
import io.questdb.griffin.model.ComparedInstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.str.Utf8Sequence;

final class BatchPrimitiveComparison {
    static FixedWidthKernel compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final BatchExpressionCompiler.Operands operands = owner.operands(call);
        final boolean negated = operands.isNegated();
        final BoundExpression left = operands.at(0);
        final BoundExpression right = operands.at(1);
        final ScalarLowering.Operation operation = call.getOverload().getScalarLowering();
        return switch (operation) {
            case EQ_TIMESTAMP, LT_TIMESTAMP -> timestamp(call, operands, operation == ScalarLowering.Operation.EQ_TIMESTAMP, input, owner);
            case EQ_DOUBLE_KEY -> {
                if (ColumnType.tagOf(left.getDataType()) == ColumnType.FLOAT && ColumnType.tagOf(right.getDataType()) == ColumnType.FLOAT) {
                    final FixedWidthKernel a = owner.value(left, input);
                    final FixedWidthKernel b = owner.value(right, input);
                    yield row -> negated != ((int) a.get(row) == (int) b.get(row)) ? 1 : 0;
                }
                final FixedWidthKernel a = owner.argument(left, ColumnType.DOUBLE, input);
                final FixedWidthKernel b = owner.argument(right, ColumnType.DOUBLE, input);
                yield row -> negated != (a.get(row) == b.get(row)) ? 1 : 0;
            }
            case EQ_TIMESTAMP_KEY -> {
                final FixedWidthKernel a = owner.timestamp(left, input);
                final FixedWidthKernel b = owner.timestamp(right, input);
                final int leftType = ColumnType.getTimestampType(left.getDataType());
                final int rightType = ColumnType.getTimestampType(right.getDataType());
                if (ColumnType.isTimestampMicro(leftType) && ColumnType.isTimestampNano(rightType)) {
                    yield row -> negated != RecordSinkFactory.microsEqualsNanos(a.get(row), b.get(row)) ? 1 : 0;
                }
                if (ColumnType.isTimestampNano(leftType) && ColumnType.isTimestampMicro(rightType)) {
                    yield row -> {
                        final long l = a.get(row);
                        final long r = b.get(row);
                        return negated != RecordSinkFactory.microsEqualsNanos(r, l) ? 1 : 0;
                    };
                }
                yield row -> negated != (a.get(row) == b.get(row)) ? 1 : 0;
            }
            case EQ_DATE -> dateEqual(left, right, negated, input, owner);
            case LT_DATE -> compare(left, right, ColumnType.DATE, operation, negated, input, owner);
            case EQ_IPV4, LT_IPV4 -> compare(left, right, ColumnType.IPv4, operation, negated, input, owner);
            case EQ_CHAR, LT_CHAR -> compare(left, right, ColumnType.CHAR, operation, negated, input, owner);
            case EQ_BOOLEAN, EQ_BYTE, EQ_SHORT -> {
                if (left.getDataType() == ColumnType.NULL || right.getDataType() == ColumnType.NULL) {
                    yield new BatchOperands.Constant(negated ? 1 : 0);
                }
                final int type = switch (operation) {
                    case EQ_BOOLEAN -> ColumnType.BOOLEAN;
                    case EQ_SHORT -> ColumnType.SHORT;
                    default -> ColumnType.BYTE;
                };
                yield compare(left, right, type, operation, negated, input, owner);
            }
            case EQ_LONG_CHAR -> {
                final FixedWidthKernel a = operand(left, ColumnType.LONG, input, owner);
                final FixedWidthKernel c = operand(right, ColumnType.CHAR, input, owner);
                // a CHAR compares as the digit it holds
                yield compare(a, row -> Math.min(9, Math.max(0, c.get(row) - '0')), ScalarLowering.Operation.EQ_LONG, negated, owner);
            }
            case EQ_BOOLEAN_CHAR -> {
                final ConstantExpression c = BatchExpressionCompiler.constantArgument(call, operands.index(1));
                final FixedWidthKernel a = operand(left, ColumnType.BOOLEAN, input, owner);
                yield compare(a, new BatchOperands.Constant((c.getLongValue() | 32) == 't' ? 1 : 0), ScalarLowering.Operation.EQ_BOOLEAN, negated, owner);
            }
            case EQ_INT_STR -> {
                final ConstantExpression c = BatchExpressionCompiler.constantArgument(call, operands.index(1));
                final CharSequence text = FunctionInstantiator.constantFunction(c).getStrA(null);
                final int value;
                try {
                    value = text == null ? Numbers.INT_NULL : Numbers.parseInt(text);
                } catch (NumericException ignored) {
                    yield new BatchOperands.Constant(negated ? 1 : 0);
                }
                final FixedWidthKernel a = operand(left, ColumnType.INT, input, owner);
                yield compare(a, new BatchOperands.Constant(value), ScalarLowering.Operation.EQ_INT, negated, owner);
            }
            default -> throw new AssertionError(operation);
        };
    }

    static FixedWidthKernel policyText(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final BoundExpression arg = call.argumentAt(0);
        final TextKernel text = owner.text(arg, input);
        final boolean isVarchar = ColumnType.isVarchar(arg.getDataType());
        final int targetType = call.getDataType();
        return switch (ColumnType.tagOf(targetType)) {
            case ColumnType.TIMESTAMP -> row -> {
                try {
                    return isVarchar ? NanosTimestampDriver.INSTANCE.parseImplicitCast(text.varchar(row, false))
                            : NanosTimestampDriver.INSTANCE.parseImplicitCast(text.string(row, false));
                } catch (NumericException e) {
                    return Numbers.LONG_NULL;
                }
            };
            case ColumnType.DATE -> row -> {
                try {
                    return isVarchar ? MillisTimestampDriver.INSTANCE.parseImplicitCast(text.varchar(row, false))
                            : MillisTimestampDriver.INSTANCE.parseImplicitCast(text.string(row, false));
                } catch (NumericException e) {
                    return Numbers.LONG_NULL;
                }
            };
            case ColumnType.LONG -> row -> {
                try {
                    return isVarchar ? SqlUtil.parseVarcharAsLong(text.varchar(row, false))
                            : SqlUtil.parseStrAsLong(text.string(row, false));
                } catch (NumericException e) {
                    return Numbers.LONG_NULL;
                }
            };
            case ColumnType.INT -> row -> {
                try {
                    return isVarchar ? SqlUtil.parseVarcharAsInt(text.varchar(row, false))
                            : SqlUtil.parseStrAsInt(text.string(row, false));
                } catch (NumericException e) {
                    return Numbers.INT_NULL;
                }
            };
            case ColumnType.SHORT -> row -> {
                try {
                    return isVarchar ? SqlUtil.parseVarcharAsShort(text.varchar(row, false))
                            : SqlUtil.parseStrAsShort(text.string(row, false));
                } catch (NumericException e) {
                    return 0;
                }
            };
            case ColumnType.BYTE -> row -> {
                try {
                    return isVarchar ? SqlUtil.parseVarcharAsByte(text.varchar(row, false))
                            : SqlUtil.parseStrAsByte(text.string(row, false));
                } catch (NumericException e) {
                    return 0;
                }
            };
            case ColumnType.CHAR -> row -> {
                try {
                    return isVarchar ? SqlUtil.parseVarcharAsChar(text.varchar(row, false))
                            : SqlUtil.parseStrAsChar(text.string(row, false));
                } catch (NumericException e) {
                    return 0;
                }
            };
            case ColumnType.DOUBLE -> row -> {
                try {
                    return Double.doubleToRawLongBits(isVarchar ? SqlUtil.parseVarcharAsDouble(text.varchar(row, false))
                            : SqlUtil.parseStrAsDouble(text.string(row, false)));
                } catch (NumericException e) {
                    return Double.doubleToRawLongBits(Double.NaN);
                }
            };
            case ColumnType.FLOAT -> row -> {
                try {
                    return Float.floatToRawIntBits(isVarchar ? SqlUtil.parseVarcharAsFloat(text.varchar(row, false))
                            : SqlUtil.parseStrAsFloat(text.string(row, false)));
                } catch (NumericException e) {
                    return Float.floatToRawIntBits(Float.NaN);
                }
            };
            default -> throw new AssertionError("text does not convert to " + ColumnType.nameOf(targetType));
        };
    }

    static FixedWidthKernel temporalText(
            FunctionExpression call,
            TemporalTextFunctionFactory factory,
            OutputSchema input,
            BatchExpressionCompiler owner
    ) throws SqlException {
        final String sig = factory.getSignature();
        final boolean isLenient = isLenient(factory);
        final BoundExpression arg = call.argumentAt(0);
        final int argType = arg.getDataType();
        final int targetType = call.getDataType();
        final int position = call.getArgumentPosition(0);
        final boolean isCeil = sig.contains("_ceil(");
        final boolean isReading = isCeil || hasTemporalCeil(sig);
        final boolean isVarchar = ColumnType.isVarchar(argType);
        final TimestampDriver driver = ComparedInstant.getDriver(targetType);
        if (!isReading) {
            if (isLenient) {
                return policyText(call, input, owner);
            }
            final TextKernel text = owner.text(arg, input);
            final FixedWidthKernel parse = row -> {
                try {
                    return isVarchar ? driver.implicitCastVarchar(text.varchar(row, false)) : driver.implicitCast(text.string(row, false));
                } catch (ImplicitCastException e) {
                    throw e.position(position);
                }
            };
            return owner.isRowIndependent(arg) ? owner.cacheDeferred(parse) : owner.fallible(parse);
        }
        final ComparedInstant instant = new ComparedInstant();
        if (arg instanceof ConstantExpression constant) {
            final long value = readConstantTemporal(constant, isVarchar, driver, position, isCeil, isLenient, instant);
            return new BatchOperands.Constant(value);
        }
        final TextKernel text = owner.text(arg, input);
        if ((arg.getFunctionFlags() & (BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT)) != 0 && owner.isRowIndependent(arg)) {
            final BatchOperands.Constant cached = new BatchOperands.Constant(0);
            owner.onOpen((symbols, context) -> cached.value = readTemporalValue(
                    text, 0, isVarchar, argType, targetType, driver, position, isCeil, isLenient, instant));
            return cached;
        }
        final FixedWidthKernel parse = row -> readTemporalValue(text, row, isVarchar, argType, targetType, driver, position, isCeil, isLenient, instant);
        return isLenient ? parse : owner.fallible(parse);
    }

    private static FixedWidthKernel compare(BoundExpression left, BoundExpression right, int type, ScalarLowering.Operation comparison,
                                            boolean negated, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final FixedWidthKernel a = operand(left, type, input, owner);
        final FixedWidthKernel b = operand(right, type, input, owner);
        return compare(a, b, comparison, negated, owner);
    }

    private static FixedWidthKernel compare(FixedWidthKernel a, FixedWidthKernel b, ScalarLowering.Operation comparison, boolean negated,
                                            BatchExpressionCompiler owner) {
        return BatchArithmetic.of(ColumnKernels.of(comparison, negated), ColumnType.BOOLEAN, a, b, owner);
    }

    private static FixedWidthKernel dateEqual(BoundExpression left, BoundExpression right, boolean negated, OutputSchema input,
                                              BatchExpressionCompiler owner) throws SqlException {
        if (hasTemporalCeil(left) || hasTemporalCeil(right)) {
            return temporalEqual(left, right, ColumnType.DATE, MillisTimestampDriver.INSTANCE, negated, input, owner);
        }
        return compare(left, right, ColumnType.DATE, ScalarLowering.Operation.EQ_DATE, negated, input, owner);
    }

    static boolean hasTemporalCeil(BoundExpression e) {
        return e instanceof FunctionExpression fn
                && fn.getOverload().getImplementation() instanceof TemporalTextFunctionFactory
                && hasTemporalCeil(fn.getOverload().getFactory().getSignature());
    }

    private static boolean hasTemporalCeil(String signature) {
        return signature.contains("_exact(") || signature.contains("_floor(") || signature.contains("_symmetric(");
    }

    private static boolean isLenient(TemporalTextFunctionFactory factory) {
        return factory.getPolicyVariant() == factory;
    }

    private static boolean isRuntimeConstant(BoundExpression e, BatchExpressionCompiler owner) {
        return (e.getFunctionFlags() & BoundExpression.RUNTIME_CONSTANT) != 0 && owner.isRowIndependent(e);
    }

    private static FixedWidthKernel operand(BoundExpression e, int type, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        return BatchConversions.of(e, type, BatchConversions.Mode.COMPARE, input, owner);
    }

    private static long readConstantTemporal(
            ConstantExpression constant,
            boolean isVarchar,
            TimestampDriver driver,
            int position,
            boolean isCeil,
            boolean isLenient,
            ComparedInstant instant
    ) throws SqlException {
        final Function fn = FunctionInstantiator.constantFunction(constant);
        try {
            if (isVarchar) {
                instant.ofText(driver, fn.getVarcharA(null));
            } else {
                instant.ofText(driver, fn.getStrA(null));
            }
            return isCeil ? instant.getCeil(driver) : instant.getFloor(driver);
        } catch (NumericException e) {
            if (!isLenient) {
                throw SqlException.invalidDate(fn.getStrA(null), position);
            }
            return Numbers.LONG_NULL;
        } catch (ImplicitCastException e) {
            if (!isLenient) {
                throw SqlException.$(position, e.getFlyweightMessage());
            }
            return Numbers.LONG_NULL;
        }
    }

    private static long readTemporalValue(
            TextKernel text,
            int row,
            boolean isVarchar,
            int argType,
            int operandType,
            TimestampDriver driver,
            int position,
            boolean isCeil,
            boolean isLenient,
            ComparedInstant instant
    ) {
        if (isVarchar) {
            final Utf8Sequence value = text.varchar(row, false);
            try {
                instant.ofText(driver, value);
                return isCeil ? instant.getCeil(driver) : instant.getFloor(driver);
            } catch (NumericException | ImplicitCastException e) {
                if (!isLenient) {
                    throw ImplicitCastException.inconvertibleValue(value, ColumnType.VARCHAR, operandType).position(position);
                }
                return Numbers.LONG_NULL;
            }
        }
        final CharSequence value = text.string(row, false);
        try {
            instant.ofText(driver, value);
            return isCeil ? instant.getCeil(driver) : instant.getFloor(driver);
        } catch (NumericException | ImplicitCastException e) {
            if (!isLenient) {
                throw ImplicitCastException.inconvertibleValue(value, argType, operandType).position(position);
            }
            return Numbers.LONG_NULL;
        }
    }

    private static long scaleToTarget(long value, int sourceType, int targetType, TimestampDriver targetDriver) {
        if (sourceType == targetType) {
            return value;
        }
        return sourceType == ColumnType.DATE ? targetDriver.fromDate(value) : targetDriver.from(value, sourceType);
    }

    private static FixedWidthKernel temporalEqual(
            BoundExpression left,
            BoundExpression right,
            int target,
            TimestampDriver targetDriver,
            boolean negated,
            OutputSchema input,
            BatchExpressionCompiler owner
    ) throws SqlException {
        final TemporalSide a = temporalSide(left, target, targetDriver, input, owner);
        final TemporalSide b = temporalSide(right, target, targetDriver, input, owner);
        final FixedWidthKernel result = row -> {
            final long lv = a.floor(row);
            final long lc = a.ceil();
            final long rv = b.floor(row);
            final long rc = b.ceil();
            return negated != (Math.max(lc, rc) <= Math.min(lv, rv)) ? 1 : 0;
        };
        return a.isFallible() || b.isFallible() ? owner.fallible(result) : result;
    }

    static TemporalSide temporalSide(
            BoundExpression e,
            int target,
            TimestampDriver targetDriver,
            OutputSchema input,
            BatchExpressionCompiler owner
    ) throws SqlException {
        if (!hasTemporalCeil(e)) {
            final FixedWidthKernel value = target == ColumnType.DATE
                    ? operand(e, ColumnType.DATE, input, owner)
                    : timestampOperand(e, target, true, input, owner);
            return new PlainTemporalSide(value);
        }
        final FunctionExpression fn = (FunctionExpression) e;
        final TemporalTextFunctionFactory factory = (TemporalTextFunctionFactory) fn.getOverload().getImplementation();
        final boolean isLenient = isLenient(factory);
        final int operandType = fn.getDataType();
        final TimestampDriver operandDriver = ComparedInstant.getDriver(operandType);
        final BoundExpression arg = fn.argumentAt(0);
        final int argType = arg.getDataType();
        final boolean isVarchar = ColumnType.isVarchar(argType);
        final int position = fn.getArgumentPosition(0);
        if (arg instanceof ConstantExpression constant) {
            final ComparedInstant instant = new ComparedInstant();
            final Function textFn = FunctionInstantiator.constantFunction(constant);
            final long rawFloor;
            final long rawCeil;
            try {
                if (isVarchar) {
                    instant.ofText(operandDriver, textFn.getVarcharA(null));
                } else {
                    instant.ofText(operandDriver, textFn.getStrA(null));
                }
                rawFloor = instant.getFloor(operandDriver);
                rawCeil = instant.getCeil(operandDriver);
            } catch (NumericException err) {
                if (!isLenient) {
                    throw SqlException.invalidDate(textFn.getStrA(null), position);
                }
                return new ConstantTemporalSide(Numbers.LONG_NULL, Numbers.LONG_NULL);
            } catch (ImplicitCastException err) {
                if (!isLenient) {
                    throw SqlException.$(position, err.getFlyweightMessage());
                }
                return new ConstantTemporalSide(Numbers.LONG_NULL, Numbers.LONG_NULL);
            }
            return new ConstantTemporalSide(
                    scaleToTarget(rawFloor, operandType, target, targetDriver),
                    scaleToTarget(rawCeil, operandType, target, targetDriver)
            );
        }
        final TextKernel text = owner.text(arg, input);
        final boolean isFixed = (arg.getFunctionFlags() & (BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT)) != 0
                && owner.isRowIndependent(arg);
        final TextTemporalSide side = new TextTemporalSide(
                text, isVarchar, argType, operandType, operandDriver, target, targetDriver, position, isLenient, isFixed);
        if (isFixed) {
            owner.onOpen((symbols, context) -> side.read(0));
        }
        return side;
    }

    private static FixedWidthKernel timestamp(FunctionExpression call, BatchExpressionCompiler.Operands operands, boolean equal,
                                              OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final boolean negated = operands.isNegated();
        final BoundExpression left = operands.at(0);
        final BoundExpression right = operands.at(1);
        final int l = left.getDataType();
        final int r = right.getDataType();
        final boolean textLeft = ColumnType.isTimestamp(r) && ColumnType.isVarcharOrString(l) && isRuntimeConstant(left, owner);
        if (textLeft || (ColumnType.isTimestamp(l) && ColumnType.isVarcharOrString(r) && isRuntimeConstant(right, owner))) {
            final int text = operands.index(textLeft ? 0 : 1);
            final FixedWidthKernel t = owner.value(textLeft ? right : left, input);
            final Bounds bounds = Bounds.of(call, text, ColumnType.getTimestampDriver(textLeft ? r : l), owner);
            if (equal) {
                return row -> {
                    final long v = t.get(row);
                    return negated != (bounds.ceil <= v && v <= bounds.floor) ? 1 : 0;
                };
            }
            // a text bound left of < compares as the last timestamp it spells, one right of it as the first
            final FixedWidthKernel bound = textLeft ? row -> bounds.floor : row -> bounds.ceil;
            return textLeft ? compare(bound, t, ScalarLowering.Operation.LT_TIMESTAMP, negated, owner) : compare(t, bound, ScalarLowering.Operation.LT_TIMESTAMP, negated, owner);
        }
        final int lt = ColumnType.getTimestampType(l);
        final int rt = ColumnType.getTimestampType(r);
        final int target = ColumnType.getHigherPrecisionTimestampType(lt, rt);
        if (equal && (hasTemporalCeil(left) || hasTemporalCeil(right))) {
            return temporalEqual(left, right, target, ColumnType.getTimestampDriver(target), negated, input, owner);
        }
        final FixedWidthKernel a = timestampOperand(left, target, equal, input, owner);
        final FixedWidthKernel b = timestampOperand(right, target, equal, input, owner);
        final ScalarLowering.Operation comparison = equal ? ScalarLowering.Operation.EQ_TIMESTAMP : ScalarLowering.Operation.LT_TIMESTAMP;
        return equal && lt == target && rt != target && r != ColumnType.DATE ? compare(b, a, comparison, negated, owner) : compare(a, b, comparison, negated, owner);
    }

    /**
     * An operand of a timestamp comparison in the comparison's precision. An equality converts a runtime-constant
     * operand once, when the expression opens, as legacy's does, so a value that does not convert fails the open.
     */
    private static FixedWidthKernel timestampOperand(BoundExpression e, int target, boolean equal, OutputSchema input,
                                                     BatchExpressionCompiler owner) throws SqlException {
        final FixedWidthKernel value = operand(e, target, input, owner);
        final int type = e.getDataType();
        return equal && (type == ColumnType.DATE || ColumnType.isTimestamp(type) && type != target)
                && isRuntimeConstant(e, owner) ? owner.cache(value) : value;
    }

    /** The bounds of a runtime-constant timestamp text: the first and the last timestamp of the precision it spells. */
    static final class Bounds implements BatchBetween.Endpoint {
        private final TimestampDriver driver;
        private final ComparedInstant instant = new ComparedInstant();
        private final boolean isConstant;
        private final int position;
        private final int type;
        private long ceil;
        private long floor;

        private Bounds(TimestampDriver driver, int type, int position, boolean isConstant) {
            this.driver = driver;
            this.type = type;
            this.position = position;
            this.isConstant = isConstant;
        }

        /** The bounds of argument {@code index} of {@code call}, which parse when the expression prepares them. */
        static Bounds of(FunctionExpression call, int index, TimestampDriver driver, BatchExpressionCompiler owner) throws SqlException {
            final BoundExpression text = call.argumentAt(index);
            final Bounds bounds = new Bounds(driver, text.getDataType(), text.getPosition(), text instanceof ConstantExpression);
            owner.prepare(call, index, index + 1, (values, positions) -> bounds.parse(values.getQuick(index).getStrA(null)));
            return bounds;
        }

        @Override
        public long ceil(int row) {
            return ceil;
        }

        @Override
        public long floor() {
            return floor;
        }

        private void parse(CharSequence text) throws SqlException {
            try {
                instant.ofText(driver, text);
                ceil = instant.getCeil(driver);
                floor = instant.getFloor(driver);
            } catch (NumericException e) {
                if (isConstant) {
                    throw SqlException.invalidDate(text, position);
                }
                throw ImplicitCastException.inconvertibleValue(text, type, driver.getTimestampType()).position(position);
            } catch (ImplicitCastException e) {
                if (isConstant) {
                    throw SqlException.$(position, e.getFlyweightMessage());
                }
                throw ImplicitCastException.inconvertibleValue(text, type, driver.getTimestampType()).position(position);
            }
        }
    }

    interface TemporalSide {
        long ceil();

        long floor(int row);

        default boolean isFallible() {
            return false;
        }
    }

    private static final class ConstantTemporalSide implements TemporalSide {
        private final long ceil;
        private final long floor;

        private ConstantTemporalSide(long floor, long ceil) {
            this.floor = floor;
            this.ceil = ceil;
        }

        @Override
        public long ceil() {
            return ceil;
        }

        @Override
        public long floor(int row) {
            return floor;
        }
    }

    private static final class PlainTemporalSide implements TemporalSide {
        private final FixedWidthKernel value;
        private long current;

        private PlainTemporalSide(FixedWidthKernel value) {
            this.value = value;
        }

        @Override
        public long ceil() {
            return current;
        }

        @Override
        public long floor(int row) {
            current = value.get(row);
            return current;
        }
    }

    private static final class TextTemporalSide implements TemporalSide {
        private final int argType;
        private final ComparedInstant instant = new ComparedInstant();
        private final boolean isFixed;
        private final boolean isLenient;
        private final boolean isVarchar;
        private final TimestampDriver operandDriver;
        private final int operandType;
        private final int position;
        private final TimestampDriver targetDriver;
        private final int targetType;
        private final TextKernel text;
        private long ceil;
        private long floor;

        private TextTemporalSide(
                TextKernel text,
                boolean isVarchar,
                int argType,
                int operandType,
                TimestampDriver operandDriver,
                int targetType,
                TimestampDriver targetDriver,
                int position,
                boolean isLenient,
                boolean isFixed
        ) {
            this.text = text;
            this.isVarchar = isVarchar;
            this.argType = argType;
            this.operandType = operandType;
            this.operandDriver = operandDriver;
            this.targetType = targetType;
            this.targetDriver = targetDriver;
            this.position = position;
            this.isLenient = isLenient;
            this.isFixed = isFixed;
        }

        @Override
        public long ceil() {
            return ceil;
        }

        @Override
        public long floor(int row) {
            if (!isFixed) {
                read(row);
            }
            return floor;
        }

        @Override
        public boolean isFallible() {
            return !isFixed && !isLenient;
        }

        private void read(int row) {
            final long rawFloor;
            final long rawCeil;
            if (isVarchar) {
                final Utf8Sequence value = text.varchar(row, false);
                try {
                    instant.ofText(operandDriver, value);
                    rawFloor = instant.getFloor(operandDriver);
                    rawCeil = instant.getCeil(operandDriver);
                } catch (NumericException | ImplicitCastException e) {
                    if (!isLenient) {
                        throw ImplicitCastException.inconvertibleValue(value, ColumnType.VARCHAR, operandType).position(position);
                    }
                    floor = ceil = Numbers.LONG_NULL;
                    return;
                }
            } else {
                final CharSequence value = text.string(row, false);
                try {
                    instant.ofText(operandDriver, value);
                    rawFloor = instant.getFloor(operandDriver);
                    rawCeil = instant.getCeil(operandDriver);
                } catch (NumericException | ImplicitCastException e) {
                    if (!isLenient) {
                        throw ImplicitCastException.inconvertibleValue(value, argType, operandType).position(position);
                    }
                    floor = ceil = Numbers.LONG_NULL;
                    return;
                }
            }
            floor = scaleToTarget(rawFloor, operandType, targetType, targetDriver);
            ceil = scaleToTarget(rawCeil, operandType, targetType, targetDriver);
        }
    }
}
