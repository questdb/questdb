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
import io.questdb.cairo.DecimalColumnTypeConverter;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.DecimalUtil;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;

/**
 * The decimal comparisons, and the readers of a decimal operand, see {@link BatchExpressionCompiler#decimal}: each
 * loads a value as {@link DecimalUtil#load} loads the value of a function of the operand's type.
 */
final class BatchDecimalInput {
    private BatchDecimalInput() {
    }

    /** The bits of a DECIMAL8 to DECIMAL64 value, which a fixed-width kernel carries: its unscaled value, or NULL's. */
    static long bits(Decimal256 value, int type) {
        if (value.isNull()) {
            return FixedBits.nullOf(type);
        }
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.DECIMAL8 -> (byte) value.getLl();
            case ColumnType.DECIMAL16 -> (short) value.getLl();
            case ColumnType.DECIMAL32 -> (int) value.getLl();
            default -> value.getLl();
        };
    }

    /** The bits of the values of a decimal kernel of type DECIMAL8 to DECIMAL64. */
    static FixedWidthKernel bits(DecimalKernel decimal, int type) {
        final Decimal256 value = new Decimal256();
        return row -> {
            decimal.load(row, value);
            return bits(value, type);
        };
    }

    /**
     * {@code x BETWEEN a AND b} over decimals, as {@code BetweenDecimalFunctionFactory} reads it: the bounds in either
     * order, both included, and no match when any of the three is NULL.
     */
    static FixedWidthKernel between(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final DecimalKernel value = owner.decimal(call.argumentAt(0), input);
        final DecimalKernel from = owner.decimal(call.argumentAt(1), input);
        final DecimalKernel to = owner.decimal(call.argumentAt(2), input);
        final Decimal256 v = new Decimal256();
        final Decimal256 a = new Decimal256();
        final Decimal256 b = new Decimal256();
        return row -> {
            value.load(row, v);
            if (v.isNull()) {
                return 0;
            }
            from.load(row, a);
            to.load(row, b);
            if (a.isNull() || b.isNull()) {
                return 0;
            }
            final boolean isAscending = a.compareTo(b) <= 0;
            final Decimal256 lo = isAscending ? a : b;
            final Decimal256 hi = isAscending ? b : a;
            return lo.compareTo(v) <= 0 && v.compareTo(hi) <= 0 ? 1 : 0;
        };
    }

    static FixedWidthKernel compare(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final BatchExpressionCompiler.Operands operands = owner.operands(call);
        final boolean ordering = call.getOverload().getScalarLowering() == ScalarLowering.Operation.LT_DECIMAL;
        final boolean negated = operands.isNegated();
        final DecimalKernel left = owner.decimal(operands.at(0), input);
        final DecimalKernel right = owner.decimal(operands.at(1), input);
        final Decimal256 a = new Decimal256();
        final Decimal256 b = new Decimal256();
        return row -> {
            left.load(row, a);
            right.load(row, b);
            if (ordering && (a.isNull() || b.isNull())) {
                return negated && a.isNull() == b.isNull() ? 1 : 0;
            }
            final int comparison = a.compareTo(b);
            return negated != (ordering ? comparison < 0 : comparison == 0) ? 1 : 0;
        };
    }

    /**
     * Loads the bits of a value of a DECIMAL8 to DECIMAL64 or of an integer {@code type}, as {@link DecimalUtil#load}
     * loads the value of a function of that type.
     */
    static void load(long bits, int type, Decimal256 sink) {
        final boolean isNull = switch (ColumnType.tagOf(type)) {
            case ColumnType.BYTE, ColumnType.SHORT -> false;
            default -> bits == FixedBits.nullOf(type);
        };
        if (isNull) {
            sink.ofNull();
        } else {
            sink.ofLong(bits, ColumnType.isDecimal(type) ? ColumnType.getDecimalScale(type) : 0);
        }
    }

    /** The decimal value of a function, read for each row. */
    static final class CallDecimal implements DecimalKernel {
        private final BatchOperands.FunctionInput input;
        private final Decimal128 scratch = new Decimal128();

        CallDecimal(BatchOperands.FunctionInput input) {
            this.input = input;
        }

        @Override
        public void load(int row, Decimal256 sink) {
            if (input.function.getType() == ColumnType.NULL) {
                sink.ofRawNull();
            } else {
                DecimalUtil.load(sink, scratch, input.function, input.record(row));
            }
        }
    }

    /** A decimal column of the input. */
    static final class ColumnDecimal extends BatchWideInput.Column implements DecimalKernel {
        private final DecimalColumnTypeConverter.Loader loader;
        private final int scale;

        ColumnDecimal(int index, int type) {
            super(index, ColumnType.pow2SizeOf(type));
            this.loader = DecimalColumnTypeConverter.getLoader(type);
            this.scale = ColumnType.getDecimalScale(type);
        }

        @Override
        public void load(int row, Decimal256 sink) {
            final long address = address(row);
            if (address != 0) {
                loader.load(sink, address);
                sink.setScale(scale);
            } else {
                sink.ofRawNull();
            }
        }
    }

    /**
     * The value of a decimal kernel, read as {@link DecimalUtil#load} reads a function of the kernel's type: a narrow
     * value in its width, NULL with no scale.
     */
    static final class KernelDecimal implements DecimalKernel {
        private final DecimalKernel kernel;
        private final int scale;
        private final int type;

        KernelDecimal(DecimalKernel kernel, int type) {
            this.kernel = kernel;
            this.type = type;
            this.scale = ColumnType.getDecimalScale(type);
        }

        @Override
        public void load(int row, Decimal256 sink) {
            kernel.load(row, sink);
            switch (ColumnType.tagOf(type)) {
                case ColumnType.DECIMAL128 -> {
                    if (sink.isNull()) {
                        sink.ofNull();
                    } else {
                        sink.ofRaw(sink.getLh(), sink.getLl());
                        sink.setScale(scale);
                    }
                }
                case ColumnType.DECIMAL256 -> sink.setScale(scale);
                default -> BatchDecimalInput.load(bits(sink, type), type, sink);
            }
        }
    }

    /** A row-independent decimal value. */
    static final class ValueDecimal implements DecimalKernel, RowIndependentValue {
        private final Decimal128 scratch = new Decimal128();
        private final Decimal256 value = new Decimal256();

        @Override
        public void load(int row, Decimal256 sink) {
            sink.copyFrom(value);
        }

        @Override
        public void read(Function value) {
            DecimalUtil.load(this.value, scratch, value, null);
        }
    }
}
