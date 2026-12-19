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
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.BorrowedArray;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.array.ArrayDimLengthFunctionFactory;
import io.questdb.griffin.engine.functions.array.DoubleArrayAndScalarDotProductFunctionFactory;
import io.questdb.griffin.engine.functions.array.DoubleArrayDotProductFunctionFactory;
import io.questdb.griffin.engine.functions.array.DoubleArrayPositionFunctionFactory;
import io.questdb.griffin.engine.functions.array.DoubleArrayReduction.Operation;
import io.questdb.griffin.engine.functions.array.DoubleArrayReduction;
import io.questdb.griffin.engine.functions.constants.ArrayConstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Numbers;

/**
 * The scalar operations over arrays, and the readers of an array operand, see {@link BatchExpressionCompiler#array}.
 */
final class BatchArrayOperand {
    private BatchArrayOperand() {
    }

    static FixedWidthKernel compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final ScalarLowering.Operation lowering = call.getOverload().getScalarLowering();
        if (lowering == ScalarLowering.Operation.ARRAY_SUBSCRIPT) {
            return BatchArraySubscript.compile(call, input, owner)::element;
        }
        final BatchExpressionCompiler.Operands operands = owner.operands(call);
        final BoundExpression left = operands.at(0);
        final Operation operation = switch (lowering) {
            case ARRAY_AVG -> Operation.AVG;
            case ARRAY_COUNT -> Operation.COUNT;
            case ARRAY_MAX -> Operation.MAX;
            case ARRAY_MIN -> Operation.MIN;
            case ARRAY_STDDEV_POP -> Operation.STDDEV_POP;
            case ARRAY_STDDEV_SAMP -> Operation.STDDEV_SAMP;
            case ARRAY_SUM -> Operation.SUM;
            default -> null;
        };
        if (operation != null) {
            final ArrayKernel source = owner.array(left, input);
            final DoubleArrayReduction reduction = new DoubleArrayReduction(operation);
            return operation == Operation.COUNT
                    ? row -> (int) reduction.apply(source.array(row))
                    : row -> Double.doubleToRawLongBits(reduction.apply(source.array(row)));
        }
        if (lowering == ScalarLowering.Operation.ARRAY_EQ) {
            final boolean negated = operands.isNegated();
            final BoundExpression right = operands.at(1);
            final int lt = left.getDataType();
            final int rt = right.getDataType();
            final int ld = ColumnType.decodeKnownArrayDimensionality(lt);
            final int rd = ColumnType.decodeKnownArrayDimensionality(rt);
            if (ld > 0 && rd > 0 && ld != rd) {
                return row -> negated ? 1 : 0;
            }
            final ArrayKernel a = owner.array(left, input);
            final ArrayKernel b = owner.array(right, input);
            return row -> negated != a.array(row).arrayEquals(b.array(row)) ? 1 : 0;
        }
        if (lowering == ScalarLowering.Operation.ARRAY_POSITION || lowering == ScalarLowering.Operation.ARRAY_INSERTION_POINT) {
            final FixedWidthKernel value = owner.argument(call.argumentAt(1), ColumnType.DOUBLE, input);
            final FixedWidthKernel before = call.getArgumentCount() == 3 ? owner.argument(call.argumentAt(2), ColumnType.BOOLEAN, input) : row -> 0;
            final ArrayKernel array = owner.array(left, input);
            final int position = left.getPosition();
            requireOneDimension(dimensions(array), position);
            owner.onOpen((symbols, context) -> requireOneDimension(dimensions(array), position));
            final boolean linear = lowering == ScalarLowering.Operation.ARRAY_POSITION;
            final FixedWidthKernel result = row -> {
                final ArrayView view = array.array(row);
                if (view.isNull()) {
                    return Numbers.INT_NULL;
                }
                if (view.getDimCount() != 1) {
                    throw CairoException.nonCritical().position(position).put("array is not one-dimensional");
                }
                final boolean ahead = before.get(row) != 0;
                final double target = Double.longBitsToDouble(value.get(row));
                if (linear) {
                    return DoubleArrayPositionFunctionFactory.position(view, target);
                }
                final int index = view.binarySearchDoubleValue1DArray(target, ahead);
                return index < 0 ? -index : ahead ? index + 1 : index + 2;
            };
            return dimensions(array) <= 0 ? owner.fallible(result) : result;
        }
        if (lowering == ScalarLowering.Operation.ARRAY_DIM_LENGTH) {
            final BoundExpression dimension = call.argumentAt(1);
            final int position = dimension.getPosition();
            final FixedWidthKernel dimensionValue = owner.argument(dimension, ColumnType.INT, input);
            final boolean constant = dimension instanceof ConstantExpression;
            final int fixedDim = constant ? (int) dimensionValue.get(0) : 0;
            if (constant && fixedDim == Numbers.INT_NULL) {
                return row -> Numbers.INT_NULL;
            }
            final ArrayKernel array = owner.array(left, input);
            if (constant) {
                if (fixedDim < 1 || fixedDim > ColumnType.ARRAY_NDIMS_LIMIT) {
                    throw SqlException.position(position).put("array dimension out of bounds [dim=").put(fixedDim).put(']');
                }
                owner.onOpen((symbols, context) -> ArrayDimLengthFunctionFactory.requireConstantDimension(fixedDim, dimensions(array), position));
            }
            return row -> {
                final int dim = (int) dimensionValue.get(row);
                if (dim == Numbers.INT_NULL) {
                    return Numbers.INT_NULL;
                }
                ArrayDimLengthFunctionFactory.requireDimension(dim, dimensions(array), position);
                final ArrayView value = array.array(row);
                if (value.isNull()) {
                    return Numbers.INT_NULL;
                }
                ArrayDimLengthFunctionFactory.requireDimension(dim, value.getDimCount(), position);
                return value.getDimLen(dim - 1);
            };
        }
        if (lowering == ScalarLowering.Operation.ARRAY_DOT_PRODUCT) {
            final ArrayKernel a = owner.array(left, input);
            final ArrayKernel b = owner.array(operands.at(1), input);
            final int position = left.getPosition();
            DoubleArrayDotProductFunctionFactory.requireDimensions(dimensions(a), dimensions(b), position);
            owner.onOpen((symbols, context) -> DoubleArrayDotProductFunctionFactory.requireDimensions(dimensions(a), dimensions(b), position));
            return row -> Double.doubleToRawLongBits(DoubleArrayDotProductFunctionFactory.dot(a.array(row), b.array(row), position));
        }
        if (lowering == ScalarLowering.Operation.ARRAY_SCALAR_DOT_PRODUCT) {
            final FixedWidthKernel scalar = owner.argument(operands.at(1), ColumnType.DOUBLE, input);
            final ArrayKernel array = owner.array(left, input);
            return row -> {
                final ArrayView value = array.array(row);
                return Double.doubleToRawLongBits(value.isNull() ? Double.NaN
                        : DoubleArrayAndScalarDotProductFunctionFactory.dot(value, Double.longBitsToDouble(scalar.get(row))));
            };
        }
        throw new AssertionError(lowering);
    }

    /** The dimensions of the values of {@code array}, 0 for a value that is not an array, or -1 for weak dimensionality. */
    static int dimensions(ArrayKernel array) {
        final int type = array.type();
        return ColumnType.isArray(type) ? ColumnType.decodeKnownArrayDimensionality(type) : 0;
    }

    /** Whether {@code arg} is NULL, or a cast of NULL to an array. */
    static boolean isNull(BoundExpression arg) {
        return arg.getDataType() == ColumnType.NULL || arg instanceof FunctionExpression cast && cast.getOverload().getScalarLowering() == ScalarLowering.Operation.CAST
                && cast.getOverload().getArgType(0) == ColumnType.NULL;
    }

    private static void requireOneDimension(int dims, int position) throws SqlException {
        if (dims > 1) {
            throw SqlException.position(position).put("array is not one-dimensional");
        }
    }

    /** The array value of a function, read for each row. */
    static final class CallArray implements ArrayKernel {
        private final BatchOperands.FunctionInput input;
        private final int type;

        CallArray(BatchOperands.FunctionInput input, int type) {
            this.input = input;
            this.type = type;
        }

        @Override
        public ArrayView array(int row) {
            return input.function.getArray(input.record(row));
        }

        @Override
        public int type() {
            return input.function != null ? input.function.getType() : type;
        }
    }

    /** An array column of the input. */
    static final class ColumnArray extends BatchWideInput.Column implements ArrayKernel {
        private final BorrowedArray array = new BorrowedArray();
        private final int type;

        ColumnArray(int index, int type) {
            super(index, -1);
            this.type = type;
        }

        @Override
        public ArrayView array(int row) {
            return view().arrayAt(row, type, array);
        }

        @Override
        public void release() {
            super.release();
            array.clear();
        }

        @Override
        public int type() {
            return type;
        }
    }

    /** The NULL array of {@code type}. */
    static final class NullArray implements ArrayKernel {
        private final int type;

        NullArray(int type) {
            this.type = type;
        }

        @Override
        public ArrayView array(int row) {
            return ArrayConstant.NULL;
        }

        @Override
        public int type() {
            return type;
        }
    }

    /** The array a bind variable holds, which the expression reads as it opens. */
    static final class ValueArray implements ArrayKernel, RowIndependentValue {
        private final int type;
        private Function value;

        ValueArray(int type) {
            this.type = type;
        }

        @Override
        public ArrayView array(int row) {
            return value.getArray(null);
        }

        @Override
        public void read(Function value) {
            this.value = value;
        }

        @Override
        public int type() {
            return value != null ? value.getType() : type;
        }
    }
}
