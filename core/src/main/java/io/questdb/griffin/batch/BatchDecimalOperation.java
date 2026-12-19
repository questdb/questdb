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
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.math.DecimalTransformer;
import io.questdb.griffin.engine.functions.math.RoundDecimalFunctionFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Decimal256;
import io.questdb.std.Decimal64;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import org.jetbrains.annotations.Nullable;

import java.math.RoundingMode;

final class BatchDecimalOperation implements DecimalKernel, BatchKernel.Preparable {
    private final @Nullable BatchOperands.FunctionInput constantScale;
    private final @Nullable FixedWidthKernel dynamicScale;
    private final int integerDigits;
    private final DecimalKernel left;
    private final int leftScale;
    private final int leftType;
    private final String name;
    private final Decimal64 narrow;
    private final Op op;
    private final int position;
    private final Decimal256 rhs;
    private final @Nullable DecimalKernel right;
    private final int targetScale;
    private final int type;
    private boolean nullScale;
    private DecimalTransformer rounding;

    private BatchDecimalOperation(Op op, FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        this.type = call.getDataType();
        this.name = call.getName();
        this.op = op;
        this.position = call.getPosition();
        this.targetScale = ColumnType.getDecimalScale(type);
        this.leftType = call.argumentAt(0).getDataType();
        this.leftScale = ColumnType.isDecimal(leftType) ? ColumnType.getDecimalScale(leftType) : 0;
        this.left = owner.decimal(call.argumentAt(0), input);
        final boolean binary = call.getArgumentCount() == 2;
        final BoundExpression scale = binary && op.mode != null ? call.argumentAt(1) : null;
        this.constantScale = scale != null && (scale.getFunctionFlags() & BoundExpression.CONSTANT) != 0 ? owner.bindInput(scale) : null;
        if (scale != null && constantScale == null) {
            final FixedWidthKernel digits = owner.argument(scale, ColumnType.INT, input);
            if (digits != null) {
                dynamicScale = digits;
            } else {
                final BatchOperands.FunctionInput adapter = owner.bindInput(scale);
                dynamicScale = row -> adapter.function.getInt(adapter.record(row));
            }
        } else {
            dynamicScale = null;
        }
        this.integerDigits = ColumnType.getDecimalPrecision(leftType) - leftScale;
        this.right = binary && op.mode == null ? owner.decimal(call.argumentAt(1), input) : null;
        this.rhs = right == null ? null : new Decimal256();
        this.narrow = right != null && ColumnType.sizeOf(type) <= Long.BYTES ? new Decimal64() : null;
    }

    static BatchDecimalOperation compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final ScalarLowering.Operation operation = call.getOverload().getScalarLowering();
        final Op op = switch (operation) {
            case ABS_DECIMAL -> Op.ABS;
            case SIGN_DECIMAL -> Op.SIGN;
            case NEG_DECIMAL -> Op.NEG;
            case ADD_DECIMAL -> Op.ADD;
            case SUB_DECIMAL -> Op.SUB;
            case MUL_DECIMAL -> Op.MUL;
            case DIV_DECIMAL -> Op.DIV;
            case REM_DECIMAL -> Op.REM;
            case CEIL_DECIMAL -> Op.CEIL;
            case FLOOR_DECIMAL -> Op.FLOOR;
            case ROUND_DECIMAL -> Op.ROUND;
            case ROUND_DOWN_DECIMAL -> Op.DOWN;
            case ROUND_HALF_EVEN_DECIMAL -> Op.HALF_EVEN;
            case ROUND_UP_DECIMAL -> Op.UP;
            default -> throw new AssertionError(operation);
        };
        return owner.register(new BatchDecimalOperation(op, call, input, owner));
    }

    @Override
    public void prepare(BatchExpressionCompiler compiler) {
        if (op.mode != null && dynamicScale == null) {
            final int digits = constantScale != null ? constantScale.function.getInt(null) : 0;
            nullScale = digits == Numbers.INT_NULL;
            if (!nullScale && digits < leftScale) {
                rounding = RoundDecimalFunctionFactory.constantTransformer(position, leftType, type, digits, op.mode);
            }
        }
    }

    @Override
    public void load(int row, Decimal256 result) {
        if (nullScale) {
            result.ofRawNull();
            return;
        }
        left.load(row, result);
        if (result.isNull()) {
            return;
        }
        if (right == null) {
            switch (op) {
                case ABS -> {
                    if (result.isNegative()) {
                        result.negate();
                    }
                }
                case NEG -> result.negate();
                case SIGN -> result.ofRaw(result.isZero() ? 0 : result.isNegative() ? -1 : 1);
                default -> {
                    if (dynamicScale != null) {
                        if (!RoundDecimalFunctionFactory.roundDynamic(result, (int) dynamicScale.get(row), leftScale, integerDigits, op.mode, position, type)) {
                            result.ofRawNull();
                        }
                    } else if (rounding != null && !rounding.transform(result, null)) {
                        result.ofRawNull();
                    }
                }
            }
            return;
        }
        right.load(row, rhs);
        if (rhs.isNull()) {
            result.ofRawNull();
            return;
        }
        try {
            if (narrow != null) {
                narrow.of(result.getLl(), result.getScale());
                switch (op) {
                    case ADD -> narrow.add(rhs.getLl(), rhs.getScale());
                    case SUB -> narrow.subtract(rhs.getLl(), rhs.getScale());
                    case REM -> narrow.modulo(rhs.getLl(), rhs.getScale());
                    default -> throw new AssertionError(op);
                }
                result.ofRaw(narrow.getValue());
            } else {
                switch (op) {
                    case ADD -> result.add(rhs);
                    case SUB -> result.subtract(rhs);
                    case MUL -> result.multiply(rhs);
                    case DIV -> result.divide(rhs, targetScale, RoundingMode.HALF_EVEN);
                    case REM -> result.modulo(rhs);
                    default -> throw new AssertionError(op);
                }
            }
        } catch (NumericException e) {
            throw CairoException.nonCritical().position(position).put('\'').put(name).put("' operation failed: ").put(e.getFlyweightMessage());
        }
    }

    private enum Op {
        ABS, SIGN, NEG, ADD, SUB, MUL, DIV, REM,
        CEIL(RoundingMode.CEILING), FLOOR(RoundingMode.FLOOR), ROUND(RoundingMode.HALF_UP), DOWN(RoundingMode.DOWN),
        HALF_EVEN(RoundingMode.HALF_EVEN), UP(RoundingMode.UP);

        private final RoundingMode mode;

        Op() {
            this(null);
        }

        Op(RoundingMode mode) {
            this.mode = mode;
        }
    }
}
