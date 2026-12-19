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
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Decimal256;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;

/**
 * GREATEST and LEAST: of numbers by {@link #number}, and of decimals as the kernel itself, which loads its operands as
 * decimals of the result's scale.
 */
final class BatchNumericExtreme implements DecimalKernel {
    private final IntList argumentTypes;
    private final ObjList<DecimalKernel> arguments;
    private final Decimal256 candidate = new Decimal256();
    private final boolean greatest;
    private final IntList positions;
    private final int scale;
    private final int type;

    BatchNumericExtreme(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        type = call.getDataType();
        greatest = call.getOverload().getScalarLowering() == ScalarLowering.Operation.GREATEST;
        scale = ColumnType.getDecimalScale(type);
        final int count = call.getArgumentCount();
        arguments = new ObjList<>(count);
        argumentTypes = new IntList(count);
        positions = new IntList(count);
        for (int i = 0; i < count; i++) {
            final BoundExpression argument = call.argumentAt(i);
            arguments.add(owner.decimal(argument, input));
            argumentTypes.add(argument.getDataType());
            positions.add(call.getArgumentPosition(i));
        }
    }

    static FixedWidthKernel number(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final boolean greatest = call.getOverload().getScalarLowering() == ScalarLowering.Operation.GREATEST;
        final int type = call.getDataType();
        final boolean floating = type == ColumnType.FLOAT || type == ColumnType.DOUBLE;
        final int count = call.getArgumentCount();
        final ObjList<FixedWidthKernel> arguments = new ObjList<>(count);
        for (int i = 0; i < count; i++) {
            final BoundExpression arg = call.argumentAt(i);
            final int from = arg.getDataType();
            if (floating) {
                arguments.add(ColumnType.isDecimal(from) ? BatchDecimalCast.toNumber(arg, ColumnType.DOUBLE, call.getArgumentPosition(i), input, owner)
                        : owner.argument(arg, ColumnType.DOUBLE, input));
            } else if (ColumnType.isTimestamp(type) && (from == ColumnType.DATE || ColumnType.isTimestamp(from))) {
                // a timestamp compares in the precision of the result
                arguments.add(BatchConversions.of(arg, type, BatchConversions.Mode.COMPARE, input, owner));
            } else {
                arguments.add(owner.argument(arg, ColumnType.LONG, input));
            }
        }
        if (floating) {
            final FixedWidthKernel value = row -> {
                double winner = greatest ? Double.NEGATIVE_INFINITY : Double.POSITIVE_INFINITY;
                for (int i = 0; i < count; i++) {
                    final double v = Double.longBitsToDouble(arguments.getQuick(i).get(row));
                    if (!Numbers.isNull(v)) {
                        winner = greatest ? Math.max(winner, v) : Math.min(winner, v);
                    }
                }
                return Double.doubleToRawLongBits(winner);
            };
            return type == ColumnType.DOUBLE ? value : BatchPrimitiveCast.compile(value, ColumnType.DOUBLE, type, owner);
        }
        final FixedWidthKernel value = row -> {
            long winner = Numbers.LONG_NULL;
            for (int i = 0; i < count; i++) {
                final long v = arguments.getQuick(i).get(row);
                if (v != Numbers.LONG_NULL && (winner == Numbers.LONG_NULL || (greatest ? v > winner : v < winner))) {
                    winner = v;
                }
            }
            return winner;
        };
        return type == ColumnType.INT || type == ColumnType.BYTE || type == ColumnType.SHORT
                ? BatchPrimitiveCast.compile(value, ColumnType.LONG, type, owner) : value;
    }

    @Override
    public void load(int row, Decimal256 result) {
        result.ofRawNull();
        for (int i = 0, n = arguments.size(); i < n; i++) {
            arguments.getQuick(i).load(row, candidate);
            if (!candidate.isNull()) {
                final int argumentType = argumentTypes.getQuick(i);
                final int argumentScale = ColumnType.getDecimalScale(argumentType);
                candidate.setScale(argumentScale);
                if (argumentScale != scale) {
                    try {
                        candidate.rescale(scale);
                    } catch (NumericException ex) {
                        throw ImplicitCastException.inconvertibleValue(candidate, argumentType, type).position(positions.getQuick(i));
                    }
                }
                if (result.isNull() || (greatest ? candidate.compareTo(result) > 0 : candidate.compareTo(result) < 0)) {
                    result.copyFrom(candidate);
                }
            }
        }
    }
}
