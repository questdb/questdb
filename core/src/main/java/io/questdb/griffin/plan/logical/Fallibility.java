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


package io.questdb.griffin.plan.logical;

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.engine.functions.OrderingFunctionFactory;

/**
 * Whether evaluating an expression may fail on a value of a column it reads: on the conversion of an argument to the
 * type its parameter reads, or on a value its factory declares fallible, see {@link FunctionFactory#isFallible}. A
 * conjunct that may fail must read no row that the conjuncts written before it drop, so the planner and the filter
 * generator move it ahead of none of them.
 */
public final class Fallibility {
    private static final ExpressionVisitor INFALLIBLE_OVER_COLUMNS = expression ->
            !(expression instanceof FunctionExpression call) || isCallInfallible(call) || !LogicalPlans.readsColumn(call)
                    ? TreeWalk.CONTINUE : TreeWalk.STOP;

    private Fallibility() {
    }

    /**
     * Whether the call reads every value of each of its arguments without failing, see {@link #isArgumentInfallible}.
     */
    public static boolean areArgumentsInfallible(FunctionExpression call) {
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            if (!isArgumentInfallible(call, i)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether the call reads every value of its argument at {@code index} without failing, as the type its parameter
     * reads it as.
     */
    public static boolean isArgumentInfallible(FunctionExpression call, int index) {
        final BoundExpression argument = call.argumentAt(index);
        final int type = argument.getDataType();
        if (NullValue.ofArgument(argument, NullValue.NOT_NULL, parameterType(call.getOverload(), index, argument)) == NullValue.MAY_FAIL
                || call.isCast() && index == 0 && NullValue.ofCast(NullValue.UNKNOWN, NullValue.NOT_NULL, type, call.getDataType()) == NullValue.MAY_FAIL) {
            return false;
        }
        if (argument instanceof ConstantExpression) {
            return true;
        }
        if (call.getOverload().getFactory() instanceof OrderingFunctionFactory factory && factory.getComparedType() != ColumnType.UNDEFINED
                && NullValue.ofArgument(argument, NullValue.NOT_NULL, factory.getComparedType()) == NullValue.MAY_FAIL) {
            return false;
        }
        if (isCoarseTime(type)) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                if (ColumnType.isTimestampNano(call.argumentAt(i).getDataType())) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * Whether the type is DATE or a TIMESTAMP coarser than nanoseconds, which a call over a TIMESTAMP_NS converts, and
     * which fails for a value out of the nanosecond range.
     */
    public static boolean isCoarseTime(int type) {
        return type == ColumnType.DATE || ColumnType.isTimestamp(type) && !ColumnType.isTimestampNano(type);
    }

    /**
     * Whether a call of the expression may fail on a value of a column it reads, see {@link #isArgumentInfallible} and
     * {@link FunctionFactory#isFallible}.
     */
    public static boolean mayFailOnColumnValue(BoundExpression expression) {
        return !expression.walk(INFALLIBLE_OVER_COLUMNS);
    }

    /**
     * The type the parameter of the overload at {@code index} reads, or the type of the argument for a parameter of
     * any type.
     */
    public static int parameterType(FunctionFactoryDescriptor overload, int index, BoundExpression argument) {
        final int count = overload.getSigArgCount();
        if (count == 0) {
            return argument.getDataType();
        }
        final int typeWithFlags = overload.getArgTypeWithFlags(Math.min(index, count - 1));
        final short tag = FunctionFactoryDescriptor.toTypeTag(typeWithFlags);
        return FunctionFactoryDescriptor.isArray(typeWithFlags) || tag == ColumnType.VAR_ARG ? argument.getDataType() : tag;
    }

    /**
     * Whether the call fails on no value of its arguments, see {@link #isArgumentInfallible} and
     * {@link FunctionFactory#isFallible}.
     */
    private static boolean isCallInfallible(FunctionExpression call) {
        return areArgumentsInfallible(call) && !call.getOverload().getFactory().isFallible(call.getArguments());
    }
}
