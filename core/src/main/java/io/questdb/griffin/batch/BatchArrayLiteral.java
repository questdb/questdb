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
import io.questdb.cairo.arr.DirectArray;
import io.questdb.cairo.arr.FlatArrayView;
import io.questdb.cairo.arr.MutableArray;
import io.questdb.cairo.vm.api.MemoryA;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.engine.functions.array.ArrayCreateFunctionFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;

import java.util.function.IntFunction;
import java.util.function.Supplier;

final class BatchArrayLiteral extends MutableArray implements FlatArrayView {
    private final ObjList<FixedWidthKernel> elements = new ObjList<>();
    private int row;

    static IntFunction<ArrayView> compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner, Supplier<DirectArray> out) throws SqlException {
        if (isLiteral(call)) {
            final BatchArrayLiteral literal = new BatchArrayLiteral();
            literal.setType(call.getDataType());
            literal.flatView = literal;
            final IntList shape = new IntList();
            literal.collect(call, shape, 0, input, owner);
            for (int i = 0; i < shape.size(); i++) {
                literal.setDimLen(i, shape.getQuick(i));
            }
            literal.resetToDefaultStrides(owner.getConfiguration().maxArrayElementCount(), call.getPosition());
            return row -> {
                literal.row = row;
                return literal;
            };
        }
        final int n = call.getArgumentCount();
        final int type = call.getDataType();
        final int dims = ColumnType.decodeArrayDimensionality(type) - 1;
        final ObjList<ArrayKernel> arrays = new ObjList<>(n);
        final IntList positions = new IntList(n);
        for (int i = 0; i < n; i++) {
            final BoundExpression argument = call.argumentAt(i);
            final int argType = argument.getDataType();
            final int position = argument.getPosition();
            if (!ColumnType.isArray(argType)) {
                throw SqlException.$(position, "mixed array and non-array elements");
            }
            SqlUtil.checkArrayDimensionsKnown(argType, position);
            if (ColumnType.decodeArrayDimensionality(argType) != dims) {
                throw SqlException.$(position, "sub-arrays don't match in number of dimensions");
            }
            arrays.add(owner.array(argument, input));
            positions.add(position);
        }
        return row -> {
            final ArrayView first = arrays.getQuick(0).array(row);
            final DirectArray result = out.get();
            result.setType(type);
            final short from = first.getElemType();
            if (from != ColumnType.UNDEFINED && from != result.getElemType()) {
                throw CairoException.nonCritical().position(positions.getQuick(0)).put("sub-array has different type [subArrayType=")
                        .put(from).put(", thisArrayType=").put(result.getElemType());
            }
            final int dimensions = first.getDimCount();
            result.setDimLen(0, n);
            for (int i = 0; i < dimensions; i++) {
                result.setDimLen(i + 1, first.getDimLen(i));
            }
            result.applyShape(positions.getQuick(0));
            final MemoryA memory = result.startMemoryA();
            first.appendDataToMem(memory);
            for (int i = 1; i < n; i++) {
                final ArrayView next = arrays.getQuick(i).array(row);
                for (int j = 0; j < dimensions; j++) {
                    if (next.getDimLen(j) != result.getDimLen(j + 1)) {
                        throw CairoException.nonCritical().position(positions.getQuick(i)).put("array shapes don't match");
                    }
                }
                next.appendDataToMem(memory);
            }
            return result;
        };
    }

    @Override
    public void appendToMemFlat(MemoryA memory, int offset, int length) {
        for (int i = offset, end = offset + length; i < end; i++) {
            memory.putDouble(getDoubleAtAbsIndex(i));
        }
    }

    @Override
    public double getDoubleAtAbsIndex(int index) {
        return Double.longBitsToDouble(elements.getQuick(index).get(row));
    }

    @Override
    public long getLongAtAbsIndex(int index) {
        throw new UnsupportedOperationException();
    }

    @Override
    public int length() {
        return elements.size();
    }

    private static boolean isLiteral(FunctionExpression call) {
        for (int i = 0; i < call.getArgumentCount(); i++) {
            final BoundExpression arg = call.argumentAt(i);
            if (ColumnType.isArray(arg.getDataType()) && (!(arg instanceof FunctionExpression child)
                    || child.getOverload().getScalarLowering() != ScalarLowering.Operation.ARRAY_LITERAL || !isLiteral(child))) {
                return false;
            }
        }
        return true;
    }

    private void collect(FunctionExpression call, IntList dims, int depth, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final int n = call.getArgumentCount();
        if (dims.size() == depth) {
            dims.add(n);
        }
        int nestedLength = -1;
        for (int i = 0; i < n; i++) {
            final BoundExpression arg = call.argumentAt(i);
            if (arg instanceof FunctionExpression child && ColumnType.isArray(arg.getDataType())) {
                final int start = elements.size();
                collect(child, dims, depth + 1, input, owner);
                final int length = elements.size() - start;
                if (nestedLength != -1 && nestedLength != length) {
                    throw SqlException.$(child.getPosition(), "element counts in sub-arrays don't match");
                }
                nestedLength = length;
            } else {
                ArrayCreateFunctionFactory.validateElemType(arg.getDataType(), arg.getPosition());
                final FixedWidthKernel value;
                if (arg.getDataType() == ColumnType.BOOLEAN) {
                    final FixedWidthKernel bool = owner.argument(arg, ColumnType.BOOLEAN, input);
                    value = row -> Double.doubleToRawLongBits(bool.get(row));
                } else {
                    value = owner.argument(arg, ColumnType.DOUBLE, input);
                }
                elements.add(value);
            }
        }
    }
}
