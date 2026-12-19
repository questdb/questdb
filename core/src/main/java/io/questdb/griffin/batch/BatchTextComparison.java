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
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.BinarySequence;
import io.questdb.std.Chars;
import io.questdb.std.str.Utf8s;

/**
 * The comparisons of text operands: equality, of a CHAR too, a NULL test, and order. A SYMBOL column compares by key
 * with a constant or a bind variable, and with another SYMBOL column of the same dictionary.
 */
final class BatchTextComparison {
    private BatchTextComparison() {
    }

    static FixedWidthKernel compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final ScalarLowering.Operation operation = call.getOverload().getScalarLowering();
        final BatchExpressionCompiler.Operands operands = owner.operands(call);
        final boolean negated = operands.isNegated();
        final BoundExpression a = operands.at(0);
        final BoundExpression b = operands.at(1);
        switch (operation) {
            case LT_STR, LT_VARCHAR, LT_STR_VARCHAR, LT_VARCHAR_STR -> {
                return lessThan(operation, a, b, negated, input, owner);
            }
            case EQ_STR_CHAR, EQ_SYMBOL_CHAR -> {
                return equalsChar(operation, a, b, negated, input, owner);
            }
            case EQ_SYMBOL, EQ_SYMBOL_STR -> {
                return equals(operation, a, b, negated, input, owner);
            }
            default -> {
                // a text column compared with NULL reads its length
                final BoundExpression value = isNullLiteral(b) ? a : isNullLiteral(a) ? b : null;
                if (value instanceof ColumnExpression) {
                    switch (value.getDataType()) {
                        case ColumnType.STRING -> {
                            final TextKernel column = owner.text(value, input);
                            return row -> negated != (column.length(row) == TableUtils.NULL_LEN) ? 1 : 0;
                        }
                        case ColumnType.BINARY, ColumnType.VARCHAR -> {
                            final TextKernel column = owner.text(value, input);
                            return row -> negated != (column.byteLength(row) == TableUtils.NULL_LEN) ? 1 : 0;
                        }
                        default -> {
                        }
                    }
                }
                return equals(operation, a, b, negated, input, owner);
            }
        }
    }

    private static FixedWidthKernel equals(ScalarLowering.Operation operation, BoundExpression a, BoundExpression b, boolean negated,
                                           OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final TextKernel left = owner.text(a, input);
        final TextKernel right = owner.text(b, input);
        switch (operation) {
            case EQ_BINARY -> {
                return row -> negated != BinarySequence.contentEquals(left.binary(row), right.binary(row)) ? 1 : 0;
            }
            case EQ_VARCHAR_STR -> {
                return row -> negated != Utf8s.equalsUtf16Nc(right.string(row, false), left.varchar(row, true)) ? 1 : 0;
            }
            case EQ_VARCHAR -> {
                return row -> negated != Utf8s.equals(left.varchar(row, false), right.varchar(row, true)) ? 1 : 0;
            }
            default -> {
                if (left instanceof TextOperands.SymbolColumn symbol && isSymbolKey(b, right)) {
                    return owner.register(new SymbolConstant(symbol, right, negated, false));
                }
                if (right instanceof TextOperands.SymbolColumn symbol && isSymbolKey(a, left)) {
                    return owner.register(new SymbolConstant(symbol, left, negated, false));
                }
                if (left instanceof TextOperands.SymbolColumn l && right instanceof TextOperands.SymbolColumn r) {
                    return owner.register(new SymbolPair(l, r, negated));
                }
                return row -> negated != Chars.equalsNullable(left.string(row, false), right.string(row, true)) ? 1 : 0;
            }
        }
    }

    private static FixedWidthKernel equalsChar(ScalarLowering.Operation operation, BoundExpression a, BoundExpression b, boolean negated,
                                               OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final TextKernel left = owner.text(a, input);
        if (operation == ScalarLowering.Operation.EQ_STR_CHAR && a instanceof ConstantExpression && a.getDataType() != ColumnType.NULL) {
            final CharSequence fixed = left.string(0, false);
            if (fixed != null && fixed.length() != 1) {
                return row -> negated ? 1 : 0;
            }
        }
        final FixedWidthKernel c = owner.argument(b, ColumnType.CHAR, input);
        if (operation == ScalarLowering.Operation.EQ_SYMBOL_CHAR && left instanceof TextOperands.SymbolColumn symbol && b instanceof ConstantExpression) {
            final char value = (char) c.get(0);
            return owner.register(new SymbolConstant(symbol, TextOperands.string(String.valueOf(value)), negated, value == 0));
        }
        return row -> negated != Chars.equalsNc(left.string(row, false), (char) c.get(row)) ? 1 : 0;
    }

    private static boolean isNullLiteral(BoundExpression expression) {
        return expression instanceof ConstantExpression && expression.getDataType() == ColumnType.NULL;
    }

    /** Whether a SYMBOL column compares with {@code expression}, which {@code text} reads, by its key: a row-independent text. */
    private static boolean isSymbolKey(BoundExpression expression, TextKernel text) {
        return expression.getDataType() != ColumnType.VARCHAR && text instanceof TextOperands.Value;
    }

    private static FixedWidthKernel lessThan(ScalarLowering.Operation operation, BoundExpression a, BoundExpression b, boolean negated,
                                             OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final TextKernel left = owner.text(a, input);
        final TextKernel right = owner.text(b, input);
        final boolean fixedLeft = a instanceof ConstantExpression;
        final boolean fixedRight = b instanceof ConstantExpression;
        if (fixedLeft != fixedRight && (fixedLeft ? left : right).string(0, false) == null) {
            final TextKernel other = fixedLeft ? right : left;
            return row -> negated && other.string(row, false) == null ? 1 : 0;
        }
        if (operation == ScalarLowering.Operation.LT_VARCHAR
                || operation == ScalarLowering.Operation.LT_STR_VARCHAR && fixedLeft && !fixedRight
                || operation == ScalarLowering.Operation.LT_VARCHAR_STR && fixedRight && !fixedLeft) {
            return row -> Utf8s.lessThan(left.varchar(row, false), right.varchar(row, true), negated) ? 1 : 0;
        }
        return row -> Chars.lessThan(left.string(row, false), right.string(row, true), negated) ? 1 : 0;
    }

    /**
     * A SYMBOL column equal to a constant or a bind variable: by the value's key in the batch's dictionary, which it
     * translates once per dictionary, or by the text of a batch without a static dictionary.
     */
    private static final class SymbolConstant implements FixedWidthKernel, BatchKernel.Bound {
        private final TextKernel constant;
        private final DictionaryKeys keys = new DictionaryKeys(this::translate);
        private final boolean negated;
        private final TextOperands.SymbolColumn symbol;
        private final boolean zeroChar;
        private boolean isKeyed;
        private int key;

        private SymbolConstant(TextOperands.SymbolColumn symbol, TextKernel constant, boolean negated, boolean zeroChar) {
            this.symbol = symbol;
            this.constant = constant;
            this.negated = negated;
            this.zeroChar = zeroChar;
        }

        @Override
        public void bind(BatchView input) {
            isKeyed = keys.bind(symbol.dictionary());
        }

        @Override
        public long get(int row) {
            final boolean equal = isKeyed ? key == symbol.key(row)
                    : zeroChar ? Chars.equalsNc(symbol.string(row, false), (char) 0) : Chars.equalsNullable(symbol.string(row, false), constant.string(0, false));
            return negated != equal ? 1 : 0;
        }

        @Override
        public void release() {
            isKeyed = false;
            keys.forget();
        }

        private void translate(StaticSymbolTable dictionary) {
            key = dictionary.keyOf(constant.string(0, false));
        }
    }

    /** Two SYMBOL columns equal: by key while a batch brings both under one static dictionary, otherwise by text. */
    private static final class SymbolPair implements FixedWidthKernel, BatchKernel.Bound {
        private final TextOperands.SymbolColumn left;
        private final boolean negated;
        private final TextOperands.SymbolColumn right;
        private boolean isSameDictionary;

        private SymbolPair(TextOperands.SymbolColumn left, TextOperands.SymbolColumn right, boolean negated) {
            this.left = left;
            this.right = right;
            this.negated = negated;
        }

        @Override
        public void bind(BatchView input) {
            isSameDictionary = left.dictionary() != null && left.dictionary() == right.dictionary();
        }

        @Override
        public long get(int row) {
            final boolean equal = isSameDictionary ? left.key(row) == right.key(row)
                    : Chars.equalsNullable(left.string(row, false), right.string(row, true));
            return negated != equal ? 1 : 0;
        }

        @Override
        public void release() {
            isSameDictionary = false;
        }
    }
}
