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
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.ScalarSubQueryUtils;
import io.questdb.griffin.model.ComparedInstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Chars;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.Nullable;

final class BatchCursorComparison extends BatchScalarCursor implements FixedWidthKernel {
    private final ComparedInstant instant = new ComparedInstant();
    private final FixedWidthKernel left;
    private final int leftType;
    private final boolean negated;
    private final char operation;
    private final TextKernel textLeft;
    private final StringSink textSink;
    private double doubleValue;
    private TimestampDriver driver;
    private boolean exact;
    private long longValue;
    private int mode;
    private CharSequence textValue;
    // the cursor that holds the sub-query's value: this one, or the first driver's, which it shares, see configure
    private BatchCursorComparison value;

    private BatchCursorComparison(FunctionExpression call, FixedWidthKernel left, TextKernel textLeft, int leftType, BoundExpression right, char operation, boolean negated, BatchExpressionCompiler owner) {
        super(right, owner);
        shared = owner.shareScalar(call, this);
        this.left = left;
        this.textLeft = textLeft;
        this.textSink = textLeft != null || leftType == ColumnType.NULL ? new StringSink() : null;
        this.leftType = leftType;
        this.operation = operation;
        this.negated = negated;
    }

    static FixedWidthKernel compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final BatchExpressionCompiler.Operands operands = owner.operands(call);
        final BoundExpression right = operands.at(1);
        // the operation compares with its second operand, the sub-query
        assert right.getDataType() == ColumnType.CURSOR : call.getSignature();
        final BoundExpression operand = operands.at(0);
        final int declared = operands.declaredType(0);
        final int leftType = switch (declared) {
            case ColumnType.INT, ColumnType.LONG, ColumnType.DOUBLE, ColumnType.NULL -> declared;
            case ColumnType.STRING -> operand.getDataType() == ColumnType.NULL ? ColumnType.NULL : ColumnType.STRING;
            case ColumnType.TIMESTAMP -> operand.getDataType();
            default -> throw new AssertionError(declared);
        };
        final char operation = switch (call.getOverload().getScalarLowering()) {
            case CURSOR_EQ -> '=';
            case CURSOR_GT -> '>';
            case CURSOR_LT -> '<';
            default -> throw new AssertionError(call.getOverload().getScalarLowering());
        };
        final TextKernel text = leftType == ColumnType.STRING ? owner.text(operand, input) : null;
        final FixedWidthKernel left = leftType == ColumnType.NULL ? row -> Numbers.LONG_NULL
                : leftType == ColumnType.STRING ? null : owner.argument(operand, leftType, input);
        return new BatchCursorComparison(call, left, text, leftType, right, operation, operands.isNegated(), owner);
    }

    @Override
    public long get(int row) {
        ensureLoaded();
        if (mode == ColumnType.STRING) {
            final CharSequence a = textLeft != null ? textLeft.string(row, false) : null;
            return switch (operation) {
                case '=' -> negated != Chars.equalsNullable(a, value.textValue) ? 1 : 0;
                case '<' -> Chars.lessThan(a, value.textValue, negated) ? 1 : 0;
                default -> Chars.lessThan(value.textValue, a, negated) ? 1 : 0;
            };
        }
        final long bits = left.get(row);
        if (mode == ColumnType.DOUBLE) {
            final double a = switch (leftType) {
                case ColumnType.DOUBLE -> Double.longBitsToDouble(bits);
                case ColumnType.INT -> Numbers.intToDouble((int) bits);
                case ColumnType.NULL -> Double.NaN;
                default -> bits == Numbers.LONG_NULL ? Double.NaN : (double) bits;
            };
            final double b = value.doubleValue;
            return switch (operation) {
                case '=' -> negated != Numbers.equals(a, b) ? 1 : 0;
                case '<' -> (negated ? a > b || Numbers.equals(a, b) : a < b && !Numbers.equals(a, b)) ? 1 : 0;
                default -> (negated ? a < b || Numbers.equals(a, b) : a > b && !Numbers.equals(a, b)) ? 1 : 0;
            };
        }
        final long a = mode == ColumnType.TIMESTAMP && leftType != ColumnType.NULL ? driver.from(bits, leftType)
                : leftType == ColumnType.INT ? Numbers.intToLong((int) bits) : bits;
        return switch (operation) {
            case '=' -> negated != (value.exact && a == value.longValue) ? 1 : 0;
            case '<' -> Numbers.lessThan(a, value.longValue, negated) ? 1 : 0;
            default -> Numbers.lessThan(value.longValue, a, negated) ? 1 : 0;
        };
    }

    @Override
    protected void configure() {
        value = shared == null ? this : (BatchCursorComparison) shared.source();
        if (ColumnType.isTimestamp(leftType) || leftType == ColumnType.NULL && rightTag == ColumnType.TIMESTAMP) {
            mode = ColumnType.TIMESTAMP;
            driver = ColumnType.getTimestampDriver(leftType == ColumnType.NULL ? rightType : rightTag == ColumnType.TIMESTAMP
                    ? ColumnType.getHigherPrecisionTimestampType(leftType, rightType) : leftType);
        } else if (leftType == ColumnType.STRING || leftType == ColumnType.NULL && (ColumnType.isVarcharOrString(rightType)
                || rightTag == ColumnType.SYMBOL || rightTag == ColumnType.CHAR)) {
            mode = ColumnType.STRING;
        } else {
            mode = leftType == ColumnType.DOUBLE || rightTag == ColumnType.DOUBLE || rightTag == ColumnType.FLOAT ? ColumnType.DOUBLE : ColumnType.LONG;
        }
        exact = true;
    }

    private long readTimestamp(Record record) throws SqlException {
        final Utf8Sequence utf8 = rightTag == ColumnType.VARCHAR ? record.getVarcharA(0) : null;
        final CharSequence text = rightTag == ColumnType.STRING ? record.getStrA(0) : null;
        try {
            if (rightTag == ColumnType.VARCHAR) {
                instant.ofText(driver, utf8);
            } else {
                instant.ofText(driver, text);
            }
            if (operation == '>') {
                return instant.getFloor(driver);
            }
            final long value = instant.getCeil(driver);
            exact = operation != '=' || value == instant.getFloor(driver);
            return value;
        } catch (NumericException e) {
            final SqlException error = SqlException.$(position, "the cursor selected invalid timestamp value: ");
            throw rightTag == ColumnType.VARCHAR ? error.put(utf8) : error.put(text);
        }
    }

    @Override
    protected void read(@Nullable Record record) throws SqlException {
        if (mode == ColumnType.STRING) {
            textValue = record == null ? null : ScalarSubQueryUtils.readTextValue(record, rightTag, textSink);
        } else if (mode == ColumnType.TIMESTAMP) {
            longValue = record == null || rightTag == ColumnType.NULL ? Numbers.LONG_NULL
                    : rightTag == ColumnType.TIMESTAMP ? driver.from(record.getTimestamp(0), rightType) : readTimestamp(record);
        } else if (mode == ColumnType.DOUBLE) {
            doubleValue = record == null ? Double.NaN : ScalarSubQueryUtils.readDoubleValue(record, rightTag);
        } else {
            longValue = record == null ? Numbers.LONG_NULL : ScalarSubQueryUtils.readLongValue(record, rightTag);
        }
    }
}
