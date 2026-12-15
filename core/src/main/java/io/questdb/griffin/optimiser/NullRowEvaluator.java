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

package io.questdb.griffin.optimiser;

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.TypeExpression;
import io.questdb.std.IntList;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.RetainedCapacity;
import io.questdb.std.RetainedRoom;
import org.jetbrains.annotations.TestOnly;

/**
 * Evaluates a predicate on the row whose every column it reads is NULL, as the row a join NULL-extends, see
 * {@link #isNullRejecting}. It keeps, for each nesting depth of a call in the predicate, the {@link NullValue} of each
 * argument of the call, a room that {@link #clear()} trims to what the recent statements needed.
 */
final class NullRowEvaluator implements Mutable {
    private static final int REJECTED_FLAGS = BoundExpression.RUNTIME_CONSTANT | BoundExpression.NON_DETERMINISTIC | BoundExpression.RANDOM;
    private final ObjList<ArgumentValues> argumentValues = new ObjList<>();
    private final RetainedCapacity depthRoom = new RetainedCapacity(0);
    private final ExpressionVisitor gate = this::checkNode;
    private boolean isColumnRead;
    private OutputSchema nullInput;
    private int usedDepths;

    /**
     * Ends a statement: trims the room to what the recent statements needed, see {@link RetainedCapacity}, the
     * nesting depths they reached and, at each depth, the arguments of its widest call.
     */
    @Override
    public void clear() {
        final int retainedDepths = depthRoom.endUse(usedDepths);
        usedDepths = 0;
        if (argumentValues.size() > retainedDepths) {
            argumentValues.remove(retainedDepths, argumentValues.size() - 1);
        }
        for (int i = 0, n = argumentValues.size(); i < n; i++) {
            argumentValues.getQuick(i).trim();
        }
    }

    /**
     * Returns the room, in values, that the evaluator keeps across the nesting depths.
     */
    @TestOnly
    int getCapacity() {
        int capacity = 0;
        for (int i = 0, n = argumentValues.size(); i < n; i++) {
            capacity += argumentValues.getQuick(i).values.capacity();
        }
        return capacity;
    }

    /**
     * Whether the predicate is false on the row whose every column it reads is NULL, as the row a join NULL-extends:
     * it reads at least one column, every part of it that reads no column is a compile-time constant, so the answer
     * holds for every execution, and the {@link NullValue} the factories of its calls declare, see
     * {@link FunctionFactory#getNullArgumentValue}, is false on that row. A bind variable, a runtime constant, a random
     * or non-deterministic call, a sub-query and an outer column reference fail it.
     */
    boolean isNullRejecting(BoundExpression predicate) {
        return nullRowValue(predicate) == NullValue.FALSE;
    }

    /**
     * As {@link #isNullRejecting(BoundExpression)}, on a row whose columns of {@code nullInput} alone are NULL, as the
     * row an ASOF or LT step leaves without a match: whatever the other columns it reads hold.
     */
    boolean isNullRejecting(BoundExpression predicate, OutputSchema nullInput) {
        this.nullInput = nullInput;
        try {
            return isNullRejecting(predicate);
        } finally {
            this.nullInput = null;
        }
    }

    /**
     * The {@link NullValue} of the predicate on the row whose every column it reads is NULL. {@link NullValue#MAY_FAIL}
     * says that evaluating it there may fail, whatever else it reads; otherwise the value its calls declare, see
     * {@link FunctionFactory#getNullArgumentValue}, for a predicate whose value on that row holds for every execution,
     * see {@link #isNullRejecting}, and {@link NullValue#UNKNOWN} for any other predicate.
     */
    int nullRowValue(BoundExpression predicate) {
        isColumnRead = false;
        final boolean isStable = predicate.walk(gate) && isColumnRead;
        final int value = nullValueOf(predicate, 0);
        return isStable || value == NullValue.MAY_FAIL ? value : NullValue.UNKNOWN;
    }

    /**
     * The type the parameter of the overload at {@code index} reads, or the type of the argument for a parameter of
     * any type.
     */
    private static int parameterType(FunctionFactoryDescriptor overload, int index, BoundExpression argument) {
        final int count = overload.getSigArgCount();
        if (count == 0) {
            return argument.getDataType();
        }
        final int typeWithFlags = overload.getArgTypeWithFlags(Math.min(index, count - 1));
        final short tag = FunctionFactoryDescriptor.toTypeTag(typeWithFlags);
        return FunctionFactoryDescriptor.isArray(typeWithFlags) || tag == ColumnType.VAR_ARG ? argument.getDataType() : tag;
    }

    /**
     * The {@link NullValue} of the call on the row whose every column it reads is NULL: the value its factory declares
     * over the values of its arguments, unless reading an argument may fail, which the call may then too.
     */
    private int callNullValue(FunctionExpression call, int depth) {
        if (depth == argumentValues.size()) {
            argumentValues.add(new ArgumentValues());
        }
        usedDepths = Math.max(usedDepths, depth + 1);
        final IntList values = argumentValues.getQuick(depth).values;
        values.clear();
        final FunctionFactoryDescriptor overload = call.getOverload();
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            final BoundExpression argument = call.argumentAt(i);
            final int value = NullValue.ofArgument(argument, nullValueOf(argument, depth + 1), parameterType(overload, i, argument));
            if (value == NullValue.MAY_FAIL) {
                return NullValue.MAY_FAIL;
            }
            values.add(value);
        }
        return overload.getFactory().getNullArgumentValue(call.getArguments(), values);
    }

    /**
     * Records whether the predicate reads a column, and stops at a part that may take another value in another
     * execution, see {@link #isNullRejecting}.
     */
    private TreeWalk checkNode(BoundExpression expression) {
        switch (expression) {
            case ColumnExpression _ -> {
                isColumnRead = true;
                return TreeWalk.CONTINUE;
            }
            case ConstantExpression _, TypeExpression _ -> {
                return TreeWalk.SKIP_CHILDREN;
            }
            case FunctionExpression call -> {
                return (call.getFunctionFlags() & REJECTED_FLAGS) == 0 ? TreeWalk.CONTINUE : TreeWalk.STOP;
            }
            default -> {
                return TreeWalk.STOP;
            }
        }
    }

    /**
     * The {@link NullValue} of the expression on the row whose every column it reads is NULL, or every column of
     * {@link #nullInput} when it is set; {@code depth} is the nesting of the expression in the predicate, which picks
     * the list of the values of its arguments.
     */
    private int nullValueOf(BoundExpression expression, int depth) {
        return switch (expression) {
            case ColumnExpression column ->
                    nullInput == null || nullInput.getColumnIndexById(column.getColumnId()) > -1 ? NullValue.ofNullColumn(column.getDataType()) : NullValue.UNKNOWN;
            case ConstantExpression constant -> NullValue.of(constant);
            case FunctionExpression call -> callNullValue(call, depth);
            default -> NullValue.UNKNOWN;
        };
    }

    private static final class ArgumentValues {
        private final IntList values = new IntList();
        private final RetainedRoom room = new RetainedRoom(values.capacity());

        private void trim() {
            room.clearAndTrim(values);
        }
    }
}
