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

import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SetOperationCasts;
import io.questdb.griffin.plan.logical.SetOperationKind;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.std.IntList;

/**
 * Replaces the operations on whole rows by those that the batch engine runs in parallel, so that its only set operation
 * is UNION ALL:
 * <ul>
 * <li>DISTINCT by a GROUP BY on every column;</li>
 * <li>UNION by DISTINCT over UNION ALL;</li>
 * <li>INTERSECT ALL by a SEMI join and EXCEPT ALL by an ANTI join on every column, which keep the duplicates of the left
 * branch, as QuestDB defines them; NULL equals NULL in a join key as in a set operation;</li>
 * <li>INTERSECT and EXCEPT by DISTINCT over the same joins.</li>
 * </ul>
 * A DISTINCT stays over rows with a designated timestamp, whose order a GROUP BY would lose. One whose consumer removes
 * duplicates itself goes away, as that of the inner operations in a chain of UNIONs does, and so does one over rows that
 * have no duplicates, such as groups with their keys.
 */
final class SetOperationLowering implements OptimiserPass {
    // the alias of the right branch in the join of the branches, whose columns may have the names of the left one's
    private static final String RIGHT_ALIAS = "right";
    private final OptimiserContext context;
    private final PlanNodePools planNodes;
    // the columns of an input that a row of it passes on, see #hasDuplicates
    private final IntList rowColumnIds = new IntList();
    private boolean hasMutated;

    SetOperationLowering(OptimiserContext context, PlanNodePools planNodes) {
        this.context = context;
        this.planNodes = planNodes;
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan) throws SqlException {
        hasMutated = false;
        return context.isBatch() ? lower(plan, false) : plan;
    }

    boolean hasMutated() {
        return hasMutated;
    }

    @Override
    public String getName() {
        return "set operation lowering";
    }

    private static boolean hasTypes(OutputSchema output, IntList types) {
        for (int i = 0, n = types.size(); i < n; i++) {
            if (output.getColumnType(i) != types.getQuick(i)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether equal rows of the input of {@code plan} make equal rows of its output, so that a consumer that removes the
     * duplicates of the output needs no input without duplicates.
     */
    private static boolean isDuplicateKeeping(LogicalPlan plan) {
        return switch (plan) {
            case ProjectPlan project -> LogicalPlans.isStableWithinExecution(project.getExpressions());
            case FilterPlan filter ->
                    filter.getLimitCount() == null && LogicalPlans.isStableWithinExecution(filter.getPredicate());
            default -> false;
        };
    }

    /**
     * The columns of {@code branch}, the left input of {@code join}, as the columns of {@code output}.
     */
    private ProjectPlan branchColumns(JoinPlan join, OutputSchema branch, OutputSchema output) {
        final int position = join.getPosition();
        final ProjectPlan project = planNodes.projects.next().of(join, position);
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            project.getExpressions().add(context.columnAt(branch, i, position));
            project.getOutput().addColumnAs(output, i, output.getColumnId(i), output.getColumnName(i), output.isVisible(i),
                    output.getColumnQualifier(i));
        }
        if (output.getTimestampIndex() < 0) {
            project.markTimestampSuppressed();
        }
        LogicalPlans.deriveTimestamps(project);
        return project;
    }

    /**
     * The rows of {@code branch} with their columns of the types the set operation compares and returns.
     */
    private LogicalPlan cast(LogicalPlan branch, SetOperationPlan operation, int position) throws SqlException {
        final OutputSchema input = branch.getOutput();
        final IntList types = operation.getCastTypes();
        if (!operation.isCastRequired() || hasTypes(input, types)) {
            return branch;
        }
        final ProjectPlan project = planNodes.projects.next().of(branch, position);
        project.markTimestampSuppressed();
        final OutputSchema output = project.getOutput();
        for (int i = 0, n = types.size(); i < n; i++) {
            final int type = types.getQuick(i);
            final BoundExpression column = context.columnAt(input, i, position);
            final CharSequence name = input.getColumnName(i);
            if (input.getColumnType(i) == type) {
                project.getExpressions().add(column);
                output.addColumnAs(input, i, context.newColumnId(), name, input.isVisible(i));
            } else {
                project.getExpressions().add(context.bindCast(column, type, position, input));
                output.add(context.newColumnId(), name, type, input.isVisible(i));
            }
        }
        return project;
    }

    /**
     * The distinct rows of {@code plan}, whose columns keep their ids for the consumer: the groups of a GROUP BY of all
     * columns, or, where the rows have a designated timestamp, whose order the consumer reads, a DISTINCT.
     */
    private LogicalPlan distinct(LogicalPlan plan, int position) {
        if (!hasDuplicates(plan)) {
            return plan;
        }
        if (plan.getOutput().getTimestampIndex() >= 0) {
            final DistinctPlan distinct = planNodes.distincts.next().of(plan, position);
            distinct.deriveOutput();
            return distinct;
        }
        final AggregatePlan grouping = planNodes.aggregates.next().of(plan, position);
        grouping.setExplicitGrouping(true);
        final OutputSchema input = plan.getOutput();
        for (int i = 0, n = input.getColumnCount(); i < n; i++) {
            grouping.getGroupingExpressions().add(context.columnAt(input, i, position));
            grouping.getOutput().addColumnAs(input, i, input.getColumnId(i), input.getColumnName(i), input.isVisible(i), input.getColumnQualifier(i));
        }
        return grouping;
    }

    /**
     * Whether two rows of the plan may be equal: not those of a GROUP BY that keep its keys, however the steps above it
     * select and project them.
     */
    private boolean hasDuplicates(LogicalPlan plan) {
        rowColumnIds.clear();
        for (int i = 0, n = plan.getOutput().getColumnCount(); i < n; i++) {
            rowColumnIds.add(plan.getOutput().getColumnId(i));
        }
        while (true) {
            switch (plan) {
                case FilterPlan filter -> plan = filter.getChild();
                case LimitPlan limit -> plan = limit.getChild();
                case ProjectPlan project -> {
                    final OutputSchema output = project.getOutput();
                    final OutputSchema childOutput = project.getChild().getOutput();
                    final int outputCount = output.getColumnCount();
                    for (int i = rowColumnIds.size() - 1; i >= 0; i--) {
                        int columnId = rowColumnIds.getQuick(i);
                        int resolvedId = -1;
                        for (int steps = 0; steps < outputCount; steps++) {
                            final int index = output.getColumnIndexById(columnId);
                            if (index < 0 || !(project.getExpressions().getQuick(index) instanceof ColumnExpression column) || column.isCast()) {
                                break;
                            }
                            columnId = column.getColumnId();
                            final int nextIndex = output.getColumnIndexById(columnId);
                            if (nextIndex < 0 || nextIndex == index) {
                                if (childOutput.getColumnIndexById(columnId) >= 0) {
                                    resolvedId = columnId;
                                }
                                break;
                            }
                        }
                        if (resolvedId >= 0) {
                            rowColumnIds.setQuick(i, resolvedId);
                        } else {
                            rowColumnIds.removeIndex(i);
                        }
                    }
                    plan = project.getChild();
                }
                case JoinPlan join when join.getOrderedInputs().size() == 2 && join.getOrderedInputs().getQuick(1).getJoinType().isFiltering() ->
                        plan = join.getOrderedInputs().getQuick(0).getInput();
                case AggregatePlan grouping when !grouping.hasGroupingSets() -> {
                    // the keys come first in the output
                    for (int i = 0, n = grouping.getGroupingExpressions().size(); i < n; i++) {
                        if (!rowColumnIds.contains(grouping.getOutput().getColumnId(i))) {
                            return true;
                        }
                    }
                    return false;
                }
                default -> {
                    return true;
                }
            }
        }
    }

    /**
     * The rows of the left branch that have an equal row in the right one, or have none, see {@link JoinKind#SEMI} and
     * {@link JoinKind#ANTI}, as columns of the set operation.
     */
    private LogicalPlan join(SetOperationPlan operation, JoinKind kind) throws SqlException {
        final int position = operation.getPosition();
        final LogicalPlan left = cast(operation.getLeft(), operation, position);
        final LogicalPlan right = cast(operation.getRight(), operation, operation.getRightPosition());
        final JoinPlan join = context.joinOf(left, position);
        join.setRuntimeFilterHint(operation.getRuntimeFilterHint());
        final CharSequence alias = context.uniqueInputAlias(join, RIGHT_ALIAS);
        final JoinInput step = planNodes.joinInputs.next().of(right, kind, alias, operation.getRightPosition());
        final OutputSchema leftOutput = left.getOutput();
        final OutputSchema rightOutput = right.getOutput();
        for (int i = 0, n = leftOutput.getColumnCount(); i < n; i++) {
            step.addKey(leftOutput.getColumnId(i), rightOutput.getColumnId(i), leftOutput.getColumnName(i),
                    context.qualifiedName(alias, rightOutput.getColumnName(i)), position);
        }
        join.addInput(step);
        join.addMissingInputColumns();
        return branchColumns(join, leftOutput, operation.getOutput());
    }

    /**
     * Replaces the operations of {@code plan}. {@code isDeduplicated}: the consumer removes the duplicates of the rows
     * itself.
     */
    private LogicalPlan lower(LogicalPlan plan, boolean isDeduplicated) throws SqlException {
        final boolean effectiveDeduplicated = isDeduplicated && !plan.isMaterialized();
        if (plan instanceof SetOperationPlan operation) {
            return lowerSetOperation(operation, effectiveDeduplicated);
        }
        if (plan instanceof DistinctPlan distinct) {
            final LogicalPlan input = lower(distinct.getChild(), true);
            final LogicalPlan lowered = effectiveDeduplicated ? input : distinct(input, distinct.getPosition());
            if (lowered != distinct) {
                hasMutated = true;
                lowered.copyMaterializationFrom(distinct);
                context.getPlanHints().copyTarget(distinct, lowered);
            }
            return lowered;
        }
        final boolean isInputDeduplicated = effectiveDeduplicated && isDuplicateKeeping(plan);
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            final LogicalPlan input = plan.inputAt(i);
            final LogicalPlan lowered = lower(input, isInputDeduplicated);
            if (lowered != input) {
                hasMutated = true;
                plan.replaceInput(i, lowered);
            }
        }
        return plan;
    }

    private LogicalPlan lowerBranch(LogicalPlan branch, boolean isDeduplicated) throws SqlException {
        if (!isDeduplicated && branch instanceof SetOperationPlan operation && operation.getOperation() == SetOperationKind.UNION) {
            // the GROUP BY of the branch compares the keys of its SYMBOLs instead of their texts
            operation.restoreSymbols();
            hasMutated = true;
        }
        return lower(branch, isDeduplicated);
    }

    private LogicalPlan lowerSetOperation(SetOperationPlan operation, boolean isDeduplicated) throws SqlException {
        final SetOperationKind kind = operation.getOperation();
        final boolean isDistinct = kind.isDistinct();
        final LogicalPlan left = operation.getLeft();
        final LogicalPlan loweredLeft = lowerBranch(left, isDistinct || isDeduplicated);
        if (loweredLeft != left) {
            hasMutated = true;
            operation.replaceInput(0, loweredLeft);
        }
        // a join on every column matches a row of the left branch once, however often the right branch holds its tuple
        final LogicalPlan right = operation.getRight();
        final LogicalPlan loweredRight = lowerBranch(right, !kind.isUnion() || isDistinct || isDeduplicated);
        if (loweredRight != right) {
            hasMutated = true;
            operation.replaceInput(1, loweredRight);
        }
        SetOperationCasts.recordCasts(operation);
        final LogicalPlan rows = switch (kind) {
            case UNION, UNION_ALL -> {
                if (kind == SetOperationKind.UNION) {
                    hasMutated = true;
                }
                operation.keepDuplicates();
                yield operation;
            }
            case INTERSECT, INTERSECT_ALL -> {
                hasMutated = true;
                yield join(operation, JoinKind.SEMI);
            }
            case EXCEPT, EXCEPT_ALL -> {
                hasMutated = true;
                yield join(operation, JoinKind.ANTI);
            }
        };
        final LogicalPlan lowered = isDistinct && !isDeduplicated ? distinct(rows, operation.getPosition()) : rows;
        if (lowered != operation) {
            hasMutated = true;
            lowered.copyMaterializationFrom(operation);
            if (rows == operation && operation.isMaterialized()) {
                operation.clearMaterialized();
            }
            context.getPlanHints().copyTarget(operation, lowered);
        }
        return lowered;
    }
}
