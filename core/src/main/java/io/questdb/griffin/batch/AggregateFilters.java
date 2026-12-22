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
import io.questdb.griffin.AggregateLowering;
import io.questdb.griffin.FilteredAggregateFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.engine.functions.conditional.CaseFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.CountLongGroupByFunctionFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/** Compiles FILTER over a null-skipping numeric kernel as a conditional argument the batch expression kernels evaluate. */
final class AggregateFilters {
    private static final FunctionFactoryDescriptor CASE;
    private static final FunctionFactoryDescriptor COUNT_LONG;

    private AggregateFilters() {
    }

    static boolean canMask(FunctionExpression call, @Nullable GroupingPlan plan) {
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
        if (!(value instanceof ColumnExpression column && !column.isCast())
                && (plan == null || PlanRules.readsSubquery(call) || !BatchAggregateCompiler.isComputedAhead(call))) {
            return false;
        }
        // Each of these types has a distinct SQL NULL that the selected kernel skips, including in an empty group.
        return switch (value.getDataType()) {
            case ColumnType.INT, ColumnType.LONG, ColumnType.FLOAT, ColumnType.DOUBLE -> true;
            default -> false;
        };
    }

    /** A fixed-width, infallible kernel can send rejected rows to scratch when its inputs can be computed ahead. */
    static boolean canSelect(FunctionExpression call, GroupingPlan plan) {
        final FilteredAggregateFactory filter = (FilteredAggregateFactory) call.getOverload().getImplementation();
        final AggregateLowering.Family family = filter.getBase().getAggregateLowering();
        if (family != AggregateLowering.Family.FIRST && family != AggregateLowering.Family.FIRST_NOT_NULL
                && family != AggregateLowering.Family.LAST && family != AggregateLowering.Family.LAST_NOT_NULL && family != AggregateLowering.Family.IS_ORDERED) {
            return false;
        }
        final BoundExpression value = call.argumentAt(0);
        final int type = ColumnType.tagOf(value.getDataType());
        // SYMBOL keeps its dictionary key in the state. Text and arrays copy their values into the group heap.
        return (ColumnType.isFixedSize(type) || ColumnType.isSymbol(type)) && !BatchFallibility.canFail(plan.getChild(), value);
    }

    /**
     * The call whose argument is NULL where the FILTER of {@code call} rejects the row: COUNT(*) counts a non-null marker on
     * matching rows, and any other call reads the argument of {@code base}, the call without its FILTER.
     */
    static FunctionExpression masked(FunctionExpression call, FunctionExpression base) {
        final int position = call.getPosition();
        final boolean countsRows = base.getOverload().getAggregateLowering() == AggregateLowering.Family.COUNT_STAR;
        final BoundExpression value = countsRows ? new ConstantExpression().ofLong(1, position) : base.argumentAt(0);
        final BoundExpression predicate = call.argumentAt(call.getArgumentCount() - 1);
        final ObjList<BoundExpression> arguments = new ObjList<>(2);
        arguments.add(predicate);
        arguments.add(value);
        final IntList positions = new IntList(2);
        positions.add(predicate.getPosition());
        positions.add(value.getPosition());
        final int flags = (predicate.getFunctionFlags() | value.getFunctionFlags()) & ~(BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT);
        final FunctionExpression conditional = new FunctionExpression().of(CASE, arguments, positions, value.getDataType(), flags, position);
        arguments.clear();
        arguments.add(conditional);
        positions.setPos(1);
        positions.setQuick(0, position);
        return new FunctionExpression().of(countsRows ? COUNT_LONG : base.getOverload(), arguments, positions, call.getDataType(),
                call.getFunctionFlags(), position);
    }

    static {
        try {
            CASE = new FunctionFactoryDescriptor(new CaseFunctionFactory());
            COUNT_LONG = new FunctionFactoryDescriptor(new CountLongGroupByFunctionFactory());
        } catch (SqlException e) {
            throw new ExceptionInInitializerError(e);
        }
    }
}
