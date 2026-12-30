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

package io.questdb.griffin.batch.agg;

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.AggregateLowering;
import io.questdb.griffin.FilteredAggregateFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.engine.functions.NegatingFunctionFactory;
import io.questdb.griffin.engine.functions.bool.AndFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastStrToSymbolFunctionFactory;
import io.questdb.griffin.engine.functions.conditional.CaseFunctionFactory;
import io.questdb.griffin.engine.functions.eq.EqTimestampFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.CountLongGroupByFunctionFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.TypeExpression;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The FILTER of an aggregate as a condition on its argument, which the batch expression kernels evaluate.
 */
public final class AggregateFilters {
    private static final FunctionFactoryDescriptor AND;
    private static final FunctionFactoryDescriptor CASE;
    private static final FunctionFactoryDescriptor CAST_STR_TO_SYMBOL;
    private static final FunctionFactoryDescriptor COUNT_LONG;
    private static final FunctionFactoryDescriptor NE_TIMESTAMP;

    private AggregateFilters() {
    }

    public static boolean canMask(FunctionExpression call) {
        if (!(call.getOverload().getImplementation() instanceof FilteredAggregateFactory filter)
                || call.argumentAt(call.getArgumentCount() - 1).getDataType() != ColumnType.BOOLEAN
                || call.isVolatile() || SqlExecutionRequirements.requiresLiveWalProgress(call)) {
            return false;
        }
        final AggregateLowering.Family family = filter.getBase().getAggregateLowering();
        if (family == AggregateLowering.Family.COUNT_STAR) {
            return true;
        }
        if (family != AggregateLowering.Family.COUNT && family != AggregateLowering.Family.COUNT_DISTINCT && family != AggregateLowering.Family.SUM
                && family != AggregateLowering.Family.AVG && family != AggregateLowering.Family.MIN && family != AggregateLowering.Family.MAX) {
            return false;
        }
        if (call.getArgumentCount() != 2) {
            return false;
        }
        final BoundExpression value = call.argumentAt(0);
        if (!(value instanceof ColumnExpression column && !column.isCast()) && !SqlExecutionRequirements.isComputedAhead(call)) {
            return false;
        }
        // Each of these types has a distinct SQL NULL that the selected kernel skips, including in an empty group.
        return switch (value.getDataType()) {
            case ColumnType.INT, ColumnType.LONG, ColumnType.FLOAT, ColumnType.DOUBLE -> true;
            default -> false;
        };
    }

    /**
     * What the FILTERs of {@code call} ask of a row, whose own arguments are the first {@code argumentCount}, or null
     * without one.
     */
    public static @Nullable BoundExpression condition(FunctionExpression call, int argumentCount) {
        BoundExpression condition = null;
        for (int i = argumentCount, n = call.getArgumentCount(); i < n; i++) {
            final BoundExpression next = call.argumentAt(i);
            condition = condition == null ? next : and(condition, next);
        }
        return condition;
    }

    /**
     * The call whose argument is NULL where the FILTER of {@code call} rejects the row: COUNT(*) counts a non-null marker on
     * matching rows, and any other call reads the argument of {@code base}, the call without its FILTER.
     */
    public static FunctionExpression masked(FunctionExpression call, FunctionExpression base) {
        final int position = call.getPosition();
        final boolean countsRows = base.getOverload().getAggregateLowering() == AggregateLowering.Family.COUNT_STAR;
        final BoundExpression value = countsRows ? new ConstantExpression().ofLong(1, position) : base.argumentAt(0);
        final ObjList<BoundExpression> arguments = new ObjList<>(1);
        arguments.add(where(call.argumentAt(call.getArgumentCount() - 1), value, position));
        final IntList positions = new IntList(1);
        positions.add(position);
        return new FunctionExpression().of(countsRows ? COUNT_LONG : base.getOverload(), arguments, positions, call.getDataType(),
                call.getFunctionFlags(), position);
    }

    /**
     * {@code value} for a row that {@code predicate} accepts, and NULL for any other, for which nothing computes the value:
     * the text of a SYMBOL, as a choice has no symbol table, see {@link CaseFunctionFactory}.
     */
    public static FunctionExpression where(BoundExpression predicate, BoundExpression value, int position) {
        final ObjList<BoundExpression> arguments = new ObjList<>(2);
        arguments.add(predicate);
        arguments.add(value);
        final IntList positions = new IntList(2);
        positions.add(predicate.getPosition());
        positions.add(value.getPosition());
        final int type = ColumnType.isSymbol(value.getDataType()) ? ColumnType.STRING : value.getDataType();
        return new FunctionExpression().of(CASE, arguments, positions, type, flagsOf(predicate, value), position);
    }

    /**
     * Predicate {@code timestamp IS NOT NULL} for a TIMESTAMP or TIMESTAMP_NS column expression.
     */
    public static FunctionExpression isTimestampNotNull(BoundExpression timestamp, int position) {
        final ObjList<BoundExpression> arguments = new ObjList<>(2);
        arguments.add(timestamp);
        arguments.add(new ConstantExpression().ofNullOfType(timestamp.getDataType(), position));
        final IntList positions = new IntList(2);
        positions.add(position);
        positions.add(position);
        return new FunctionExpression().of(NE_TIMESTAMP, arguments, positions, ColumnType.BOOLEAN, 0, position);
    }

    /**
     * As {@link #where}, cast back to SYMBOL so the aggregate receives a SYMBOL column without evaluating {@code value}
     * on rows that {@code predicate} rejects.
     */
    public static FunctionExpression whereSymbol(BoundExpression predicate, BoundExpression value, int position) {
        final FunctionExpression guarded = where(predicate, value, position);
        final ObjList<BoundExpression> arguments = new ObjList<>(2);
        arguments.add(guarded);
        arguments.add(new TypeExpression().of(ColumnType.SYMBOL, position));
        final IntList positions = new IntList(2);
        positions.add(position);
        positions.add(position);
        return new FunctionExpression().of(CAST_STR_TO_SYMBOL, arguments, positions, ColumnType.SYMBOL, guarded.getFunctionFlags(), position);
    }

    private static FunctionExpression and(BoundExpression left, BoundExpression right) {
        final ObjList<BoundExpression> operands = new ObjList<>(2);
        operands.add(left);
        operands.add(right);
        final IntList positions = new IntList(2);
        positions.add(left.getPosition());
        positions.add(right.getPosition());
        return new FunctionExpression().of(AND, operands, positions, ColumnType.BOOLEAN, flagsOf(left, right), left.getPosition());
    }

    /**
     * The flags of a function of {@code left} and {@code right} that has none of its own.
     */
    private static int flagsOf(BoundExpression left, BoundExpression right) {
        final int either = left.getFunctionFlags() | right.getFunctionFlags();
        final int both = left.getFunctionFlags() & right.getFunctionFlags();
        return either & ~(BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT | BoundExpression.STABLE_WITHIN_EXECUTION)
                | both & BoundExpression.STABLE_WITHIN_EXECUTION;
    }

    static {
        try {
            AND = new FunctionFactoryDescriptor(new AndFunctionFactory());
            CASE = new FunctionFactoryDescriptor(new CaseFunctionFactory());
            CAST_STR_TO_SYMBOL = new FunctionFactoryDescriptor(new CastStrToSymbolFunctionFactory());
            COUNT_LONG = new FunctionFactoryDescriptor(new CountLongGroupByFunctionFactory());
            NE_TIMESTAMP = new FunctionFactoryDescriptor(new NegatingFunctionFactory("!=", new EqTimestampFunctionFactory()));
        } catch (SqlException e) {
            throw new ExceptionInInitializerError(e);
        }
    }
}
