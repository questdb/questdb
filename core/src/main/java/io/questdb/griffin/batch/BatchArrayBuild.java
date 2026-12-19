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
import io.questdb.cairo.arr.DirectArray;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.array.BuildArrayFunctionFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;

import java.util.function.IntFunction;
import java.util.function.Supplier;

final class BatchArrayBuild implements BuildArrayFunctionFactory.Inputs {
    private final ObjList<ArrayKernel> arrays;
    private final ObjList<FixedWidthKernel> numbers;
    private int row;

    private BatchArrayBuild(int n) {
        arrays = new ObjList<>(n);
        numbers = new ObjList<>(n);
        arrays.setPos(n);
        numbers.setPos(n);
    }

    static IntFunction<ArrayView> compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner, Supplier<DirectArray> out) throws SqlException {
        final int n = call.getArgumentCount();
        final IntList types = new IntList(n);
        final IntList positions = new IntList(n);
        for (int i = 0; i < n; i++) {
            types.add(call.argumentAt(i).getDataType());
            positions.add(call.argumentAt(i).getPosition());
        }
        final FixedWidthKernel count = n == 0 || (call.argumentAt(0).getFunctionFlags() & BoundExpression.CONSTANT) == 0 ? null
                : owner.argument(call.argumentAt(0), ColumnType.LONG, input);
        final int position = call.getPosition();
        final BuildArrayFunctionFactory.Shape shape = BuildArrayFunctionFactory.resolve(position, types, positions,
                count == null ? null : () -> count.get(0));
        final int sizePos = positions.getQuick(1);
        final BatchArrayBuild args = new BatchArrayBuild(n);
        for (int i = 1; i < n; i++) {
            if (ColumnType.isArray(types.getQuick(i))) {
                args.arrays.setQuick(i, owner.array(call.argumentAt(i), input));
            } else {
                args.numbers.setQuick(i, owner.argument(call.argumentAt(i), i == 1 ? ColumnType.LONG : ColumnType.DOUBLE, input));
            }
        }
        return row -> {
            args.row = row;
            return shape.build(out.get(), args, null, sizePos, position);
        };
    }

    @Override
    public ArrayView array(int index, Record record) {
        return arrays.getQuick(index).array(row);
    }

    @Override
    public long size(Record record) {
        return numbers.getQuick(1).get(row);
    }

    @Override
    public double value(int index, Record record) {
        return Double.longBitsToDouble(numbers.getQuick(index).get(row));
    }
}
