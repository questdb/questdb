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
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BottomUpPlanVisitor;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.GuardedReadPlan;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.TypeExpression;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;

/**
 * Which expressions and plans can raise an error over the rows they read, as the kernels of the batch engine evaluate
 * them: the planners let drivers evaluate in any order what cannot, and keep the order of a serial execution, which
 * decides the error to raise, where something can.
 */
final class BatchFallibility {
    private static final BottomUpPlanVisitor DERIVE_VALUE_FACTS = plan -> {
        if (plan instanceof ProjectPlan project && !project.hasValueFacts()) {
            final LogicalPlan input = project.getChild();
            final ObjList<BoundExpression> expressions = project.getExpressions();
            for (int i = 0, n = expressions.size(); i < n; i++) {
                final BoundExpression value = expressions.getQuick(i);
                project.setValueFacts(i, DecimalDigits.of(input, value), canFail(input, value));
            }
        }
        return true;
    };

    private BatchFallibility() {
    }

    /**
     * Whether a row of {@code value}, an expression over the output of {@code input} that an aggregate reads in its own
     * type, can fail, as the batch compile declares it: a call that the routing table declares fallible, see
     * {@link BatchScalarCompiler#canFail}, a computed value of a type whose conversions can fail, see
     * {@link BatchConversions#convertsWithoutFailure}, or an operand of such a type that the call converts, a column
     * that can hold a failed value, and an operand of another kind; decimal arithmetic or a choice of decimals that has
     * room for the digits of its operands' values fails only where an operand does, see {@link DecimalDigits#isExact}. A
     * column that a table scan or a table function produces holds no error, one that a projection computes holds
     * the errors of its expression, and an aggregate, a window or an UNNEST computes the values of other columns, of
     * which a value that fails is an error of its cell, which the aggregate raises when it reads it.
     */
    static boolean canFail(LogicalPlan input, BoundExpression value) {
        return switch (value) {
            case ConstantExpression _, BindVariableExpression _, TypeExpression _ -> false;
            case ColumnExpression column -> column.isCast() || canColumnFail(input, column.getColumnId());
            // the value of a scalar sub-query loads before any row, unless it waits for WAL progress
            case CursorExpression operand -> !PlanRules.isScalarValue(operand) || SqlExecutionRequirements.requiresLiveWalProgress(operand);
            // decimal arithmetic or a choice of decimals whose result has room for its operands' digits reads each operand
            // as a decimal of its own scale or rescales it without overflow, see DecimalDigits, and fails only where an
            // operand does
            case FunctionExpression call when DecimalDigits.isExact(input, call) -> {
                boolean canFail = false;
                for (int i = 0, n = call.getArgumentCount(); i < n && !canFail; i++) {
                    canFail = canFail(input, call.argumentAt(i));
                }
                yield canFail;
            }
            case FunctionExpression call -> {
                boolean canFail = BatchScalarCompiler.canFail(call) || !BatchConversions.convertsWithoutFailure(call.getDataType());
                final boolean comparesScalars = PlanRules.comparesScalars(call);
                for (int i = 0, n = call.getArgumentCount(); i < n && !canFail; i++) {
                    final BoundExpression operand = call.argumentAt(i);
                    if (comparesScalars && operand.getDataType() == ColumnType.CURSOR && operand instanceof CursorExpression) {
                        canFail = SqlExecutionRequirements.requiresLiveWalProgress(operand);
                        continue;
                    }
                    // a constant operand converts to the same value, or fails with the same error, at every row, so that no
                    // order of the rows decides its error
                    canFail = (operand.getFunctionFlags() & BoundExpression.CONSTANT) == 0 && !readsWithoutConversion(call, i)
                            && !BatchConversions.convertsWithoutFailure(operand.getDataType()) || canFail(input, operand);
                }
                yield canFail;
            }
            default -> true;
        };
    }

    /**
     * Whether evaluating {@code stage} over the rows of its input can raise an error, whose order a serial execution
     * decides, see {@link #canFail}: a scan's residual filter, a filter's predicate, an expression of a projection, a key
     * of a sort that reads a column that can hold a failed value, or a key or an argument of an aggregate, see
     * {@link BatchAggregatePlanner#computesArgumentsInAnyOrder}. A LIMIT evaluates its bounds once, before any row, and a DISTINCT compares
     * the columns of its rows; any other plan counts as one that can.
     */
    static boolean canFailOverRows(LogicalPlan stage) {
        return switch (stage) {
            case ScanPlan scan -> scan.getResidual() != null && canFail(scan, scan.getResidual());
            case FilterPlan filter -> canFail(filter.getChild(), filter.getPredicate());
            case ProjectPlan project -> {
                final ObjList<BoundExpression> expressions = project.getExpressions();
                boolean canFail = false;
                for (int i = 0, n = expressions.size(); i < n && !canFail; i++) {
                    canFail = canFail(project.getChild(), expressions.getQuick(i));
                }
                yield canFail;
            }
            case SortPlan sort -> {
                final IntList keys = sort.getColumnIds();
                boolean canFail = false;
                for (int i = 0, n = keys.size(); i < n && !canFail; i++) {
                    canFail = canColumnFail(sort.getChild(), keys.getQuick(i));
                }
                yield canFail;
            }
            case AggregatePlan aggregate -> !BatchAggregatePlanner.computesArgumentsInAnyOrder(aggregate);
            case DistinctPlan _, LimitPlan _ -> false;
            default -> true;
        };
    }

    /**
     * Derives the facts of the values each projection of {@code root} computes, see {@link ProjectPlan#setValueFacts},
     * which a read of a computed column then takes from its projection: following the column through the expressions of
     * the projections below, a nest of projections that each read a computed column more than once would cost a number of
     * visits exponential in its depth. The inputs of a plan derive theirs before it, so that the derivation visits each
     * expression once. The executions of a plan share its projections, so nothing derives a fact later.
     */
    static void deriveValueFacts(LogicalPlan root) {
        root.walkBottomUp(DERIVE_VALUE_FACTS);
    }

    /**
     * Whether column {@code id} of the output of {@code input} can hold a failed value, see {@link #canFail}, followed
     * down to the plan that computes it as {@link LogicalPlans#columnSource} follows it, except that a cast, which
     * {@code columnSource} passes on, computes the column: one that a table scan or a
     * table function produces holds none, one that a projection computes holds the errors of its expression, a key of
     * an aggregate holds none, as the aggregate raises the errors of the keys it reads, and its result holds the errors
     * of a group that fails to finish, see {@link BatchAggregateCompiler#canFinishFail}; one of any other plan can.
     */
    private static boolean canColumnFail(LogicalPlan input, int id) {
        LogicalPlan plan = input;
        while (true) {
            switch (plan) {
                case ProjectPlan project -> {
                    final int index = project.getOutput().getColumnIndexById(id);
                    if (index < 0) {
                        return true;
                    }
                    final BoundExpression expression = project.getExpressions().getQuick(index);
                    if (!(expression instanceof ColumnExpression column) || column.isCast()) {
                        return project.hasValueFacts() ? project.canValueFail(index) : canFail(project.getChild(), expression);
                    }
                    id = column.getColumnId();
                    plan = project.getChild();
                }
                case FilterPlan _, SortPlan _ -> plan = plan.inputAt(0);
                case GuardedReadPlan read -> plan = read.getOpen();
                case JoinPlan join -> {
                    final int source = LogicalPlans.findJoinColumnSource(join, id);
                    if (source < 0 || join.getInputs().getQuick(source).getUnnest() != null) {
                        return true;
                    }
                    plan = join.getInputs().getQuick(source).getInput();
                }
                case ScanPlan _, FunctionSourcePlan _ -> {
                    return false;
                }
                // the output of a GROUP BY is its keys and then its aggregates
                case AggregatePlan aggregate when !aggregate.hasGroupingSets() -> {
                    final int index = aggregate.getOutput().getColumnIndexById(id);
                    final int keyCount = aggregate.getGroupingExpressions().size();
                    assert aggregate.getOutput().getColumnCount() == keyCount + aggregate.getAggregates().size();
                    return index < 0 || index >= keyCount && BatchAggregateCompiler.canFinishFail(aggregate.getAggregates().getQuick(index - keyCount),
                            aggregate.getChild());
                }
                default -> {
                    return true;
                }
            }
        }
    }

    /**
     * Whether {@code call} reads its operand {@code index} as it is: in the type its overload declares, as a decimal of
     * its own width and scale where the overload declares any decimal, or as text, the declared type, when the operand
     * is text or a SYMBOL, whose text reads as it is. An operand of a variadic or an array argument reads in a type the
     * overload does not declare at the position, which this reads as a conversion.
     */
    private static boolean readsWithoutConversion(FunctionExpression call, int index) {
        if (index >= call.getOverload().getSigArgCount()) {
            return false;
        }
        final int declared = call.getOverload().getArgTypeWithFlags(index);
        if (FunctionFactoryDescriptor.isArray(declared)) {
            return false;
        }
        final int target = FunctionFactoryDescriptor.toTypeTag(declared);
        final int type = call.argumentAt(index).getDataType();
        return target == type || target == ColumnType.DECIMAL && ColumnType.isDecimal(type)
                || ColumnType.isVarcharOrString(target) && (ColumnType.isVarcharOrString(type) || ColumnType.isSymbol(type));
    }
}
