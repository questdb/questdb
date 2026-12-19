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
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.DerivedArrayView;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.array.DoubleArrayAccessFunctionFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;


final class BatchArraySubscript implements DoubleArrayAccessFunctionFactory.Indexes {
    private final ArrayKernel array;
    private final IntList positions;
    private final ObjList<FixedWidthKernel> indices;
    private final ObjList<IntervalKernel> ranges;
    private boolean constantNull;
    private int row;

    private BatchArraySubscript(ArrayKernel array, int size) {
        this.array = array;
        this.indices = new ObjList<>(size);
        this.ranges = new ObjList<>(size);
        this.positions = new IntList(size);
        indices.setPos(size);
        ranges.setPos(size);
    }

    static BatchArraySubscript compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final ObjList<BoundExpression> args = new ObjList<>(call.getArgumentCount());
        collect(call, args);
        final BoundExpression arg = args.getQuick(0);
        final ArrayKernel array = owner.array(arg, input);
        final int dims = BatchArrayOperand.dimensions(array);
        if (dims < 0) {
            throw SqlException.$(arg.getPosition(), "array bind variable access is not supported");
        }
        final int n = args.size();
        final BatchArraySubscript result = new BatchArraySubscript(array, n);
        result.positions.add(arg.getPosition());
        boolean allConstants = true;
        for (int i = 1; i < n; i++) {
            final BoundExpression index = args.getQuick(i);
            final int type = index.getDataType();
            final int pos = index.getPosition();
            result.positions.add(pos);
            final boolean constant = (index.getFunctionFlags() & BoundExpression.CONSTANT) != 0;
            allConstants &= constant;
            if (type == ColumnType.INTERVAL_RAW) {
                final IntervalKernel range = owner.interval(index, input);
                result.ranges.setQuick(i, range);
                if (constant && (index instanceof ConstantExpression || index instanceof FunctionExpression fn && fn.argumentAt(0) instanceof ConstantExpression
                        && (fn.getArgumentCount() == 1 || fn.argumentAt(1) instanceof ConstantExpression))) {
                    final Interval value = range.interval(0);
                    if (value.getLo() == 0 || value.getHi() == 0) {
                        throw SqlException.position(pos).put("array slice bounds must be non-zero [dim=").put(i)
                                .put(", lowerBound=").put(value.getLo()).put(", upperBound=").put(value.getHi()).put(']');
                    }
                }
            } else {
                if (!ColumnType.isSameOrBuiltInWideningCast(type, ColumnType.LONG)) {
                    throw SqlException.position(pos).put("invalid type for array access [type=").put(ColumnType.nameOf(type)).put(']');
                }
                final FixedWidthKernel scalar = owner.argument(index, ColumnType.LONG, input);
                result.indices.setQuick(i, scalar);
                if (index instanceof ConstantExpression) {
                    final long value = scalar.get(0);
                    if (value == Numbers.LONG_NULL) {
                        result.constantNull = true;
                    } else if ((int) value != value) {
                        throw SqlException.position(pos).put("int overflow on array index [dim=").put(i).put(", index=").put(value).put(']');
                    }
                }
            }
        }
        if (n - 1 > dims) {
            throw SqlException.position(args.getQuick(dims).getPosition()).put("too many array access arguments [nDims=").put(dims)
                    .put(", nArgs=").put(n - 1).put(']');
        }
        result.constantNull &= allConstants;
        return result;
    }

    @Override
    public boolean isRange(int index) {
        return ranges.getQuick(index) != null;
    }

    @Override
    public Interval range(int index, Record record) {
        return ranges.getQuick(index).interval(row);
    }

    @Override
    public long value(int index, Record record) {
        return indices.getQuick(index).get(row);
    }

    int indexPrefix() {
        for (int i = 1; i < positions.size(); i++) {
            if (isRange(i)) {
                return 0;
            }
        }
        return positions.size() - 1;
    }

    long element(int row) {
        this.row = row;
        return Double.doubleToRawLongBits(constantNull ? Double.NaN : DoubleArrayAccessFunctionFactory.element(array.array(row), this, positions, null));
    }

    ArrayView slice(int row, DerivedArrayView view) {
        this.row = row;
        return DoubleArrayAccessFunctionFactory.slice(array.array(row), view, this, positions, null);
    }

    private static void collect(FunctionExpression call, ObjList<BoundExpression> args) {
        final BoundExpression first = call.argumentAt(0);
        if (first instanceof FunctionExpression nested && nested.getOverload().getScalarLowering() == ScalarLowering.Operation.ARRAY_SUBSCRIPT
                && onlyIndices(nested)) {
            collect(nested, args);
        } else {
            args.add(first);
        }
        for (int i = 1; i < call.getArgumentCount(); i++) {
            args.add(call.argumentAt(i));
        }
    }

    private static boolean onlyIndices(FunctionExpression call) {
        for (int i = 1; i < call.getArgumentCount(); i++) {
            if (ColumnType.isInterval(call.argumentAt(i).getDataType())) {
                return false;
            }
        }
        return true;
    }
}
