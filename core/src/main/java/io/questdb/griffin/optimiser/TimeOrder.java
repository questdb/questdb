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

import io.questdb.griffin.plan.logical.BottomUpPlanVisitor;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.HorizonJoinSlave;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LatestByPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.PlanToFactoryRules;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ReadPlan;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.std.ObjList;

/**
 * Sorts the inputs that a join by time or a grouping of the BATCH engine reads in time order, where they may have another
 * order. A TIMESTAMP clause names the timestamp of an input, but says nothing of its order.
 * <p>
 * Most joins by time take the rows of a sub-query in any order: they collect a right side, by key and in time order, and
 * look each left row up in it. Two read an input as time goes on: a SPLICE JOIN both of its sides, and an ASOF, LT or
 * HORIZON JOIN with a table, which stays where it is, the left one.
 * <p>
 * A grouping finds its groups by hash in rows of any order. It reads them in time order for an aggregate over time, such as
 * twap(), for the first or last row of a SAMPLE BY, and for a SAMPLE BY that only its cursor computes, see
 * {@link SampleByLowering}.
 * <p>
 * A sort costs nothing where it is not needed: operator planning drops it when its input proves the order.
 */
final class TimeOrder implements OptimiserPass {
    private final OptimiserContext context;
    private final BottomUpPlanVisitor timeInputs = this::orderInputs;
    private boolean hasMutated;

    TimeOrder(OptimiserContext context) {
        this.context = context;
    }

    /**
     * Whether nothing but a TIMESTAMP clause says that the rows of the plan have the order of its timestamp: the plans
     * below the clause designate no column, or another one.
     */
    static boolean isDeclared(LogicalPlan plan) {
        return isDeclared(plan, false);
    }

    private static boolean isDeclared(LogicalPlan plan, boolean isAscendingRequired) {
        int timestampId = plan.getOutput().getTimestampColumnId();
        boolean isDeclared = false;
        while (plan.getOutput().getColumnIndexById(timestampId) >= 0) {
            switch (plan) {
                case ProjectPlan project -> {
                    isDeclared |= project.hasTimestampDeclaration();
                    timestampId = LogicalPlans.orderSourceColumnId(project, timestampId);
                    plan = project.getChild();
                }
                case ScanPlan scan -> {
                    return timestampId != scan.getNativeTimestampColumnId()
                            || isDeclared && scan.getScanDirection() == SortDirection.DESCENDING;
                }
                case FunctionSourcePlan source -> {
                    final int index = source.getOutput().getColumnIndexById(timestampId);
                    return isDeclared && (source.getRecordName() != null
                            || source.getOrderedColumnIndex() < 0
                            || source.getSourceColumnIndexes().getQuick(index) != source.getOrderedColumnIndex()
                            || source.getScanDirection() == PhysicalProperties.ScanDirection.BACKWARD);
                }
                case JoinPlan join -> {
                    final ObjList<JoinInput> steps = LogicalPlans.orderedSteps(join);
                    for (int i = 1, n = steps.size(); i < n; i++) {
                        final JoinInput step = steps.getQuick(i);
                        if (step.getJoinType().isMasterNulling() || step.isMasterOrderLost()) {
                            return isDeclared;
                        }
                    }
                    plan = steps.getQuick(0).getInput();
                }
                case LatestByPlan latest -> {
                    if (!latest.isTimestampOrderInherited()) {
                        return isDeclared;
                    }
                    plan = latest.getChild();
                }
                case SetOperationPlan operation -> {
                    if (operation.getOperation().isUnion() || operation.isCastRequired()) {
                        return isDeclared;
                    }
                    final int index = operation.getOutput().getColumnIndexById(timestampId);
                    plan = operation.getLeft();
                    timestampId = plan.getOutput().getColumnId(index);
                }
                case ReadPlan read -> {
                    final int index = read.getOutput().getColumnIndexById(timestampId);
                    timestampId = read.getTargetColumnIds().getQuick(index);
                    plan = read.getTarget();
                }
                case SortPlan sort -> {
                    // Ascending sort proves time order; explicit descending sort on the timestamp stays
                    // non-declared when isAscendingRequired is false so SAMPLE BY cursor queries still reject DESC just like LEGACY.
                    if (!sort.hasNullPlacement() && sort.getColumnIds().size() > 0 && sort.getColumnIds().getQuick(0) == timestampId
                            && (!isAscendingRequired || sort.getDirections().getQuick(0) == SortDirection.ASCENDING)) {
                        return false;
                    }
                    return isDeclared;
                }
                case DistinctPlan _, FilterPlan _, HorizonJoinPlan _, LimitPlan _,
                     WindowJoinPlan _, WindowPlan _ -> plan = plan.inputAt(0);
                default -> {
                    return isDeclared && timestampId != plan.getOutput().getTimestampColumnId();
                }
            }
        }
        return isDeclared;
    }

    /**
     * Whether {@code plan} genuinely produces its designated timestamp in {@code direction} without relying solely on
     * a {@code TIMESTAMP()} clause or an opposite-direction sort. Used before physical planning decides algorithms.
     */
    static boolean isInTimestampOrder(LogicalPlan plan, SortDirection direction) {
        int timestampId = plan.getOutput().getTimestampColumnId();
        while (timestampId >= 0 && plan.getOutput().getColumnIndexById(timestampId) >= 0) {
            switch (plan) {
                case ScanPlan scan -> {
                    return timestampId == scan.getNativeTimestampColumnId()
                            && scan.getScanDirection() == direction;
                }
                case FunctionSourcePlan source -> {
                    final int index = source.getOutput().getColumnIndexById(timestampId);
                    return source.getRecordName() == null
                            && source.getOrderedColumnIndex() >= 0
                            && source.getSourceColumnIndexes().getQuick(index) == source.getOrderedColumnIndex()
                            && source.getScanDirection() == PhysicalProperties.ScanDirection.of(direction);
                }
                case SortPlan sort -> {
                    return !sort.hasNullPlacement()
                            && sort.getColumnIds().size() > 0
                            && sort.getColumnIds().getQuick(0) == timestampId
                            && sort.getDirections().getQuick(0) == direction;
                }
                case ProjectPlan project -> {
                    if (project.hasUpdateConversions()) {
                        return false;
                    }
                    final int index = project.getOutput().getColumnIndexById(timestampId);
                    if (index >= 0 && project.getExpressions().getQuick(index) instanceof ColumnExpression column
                            && (column.isCast() || column.getDataType() != project.getOutput().getColumnType(index))) {
                        return false;
                    }
                    timestampId = LogicalPlans.orderSourceColumnId(project, timestampId);
                    plan = project.getChild();
                }
                case FilterPlan _, LimitPlan _, DistinctPlan _, WindowPlan _ -> plan = plan.inputAt(0);
                case HorizonJoinPlan horizon -> plan = horizon.getMaster();
                case WindowJoinPlan join -> plan = join.getMaster();
                case SampleByPlan sample -> {
                    return direction == SortDirection.ASCENDING && timestampId == sample.getOutput().getTimestampColumnId();
                }
                case FillPlan fill -> {
                    return direction == SortDirection.ASCENDING && timestampId == fill.getTimestampColumnId();
                }
                case JoinPlan join -> {
                    final ObjList<JoinInput> steps = LogicalPlans.orderedSteps(join);
                    for (int i = 1, n = steps.size(); i < n; i++) {
                        final JoinInput step = steps.getQuick(i);
                        if (step.getJoinType().isMasterNulling() || step.isMasterOrderLost()
                                || step.isMasterBuildHinted() || step.getMarkoutTimestampColumnId() >= 0
                                || step.getJoinType() == JoinKind.INNER && PlanToFactoryRules.copyRejectedColumn(step.getInput()) >= 0) {
                            return false;
                        }
                    }
                    plan = steps.getQuick(0).getInput();
                }
                case SetOperationPlan operation -> {
                    if (operation.getOperation().isUnion() || operation.isCastRequired()) {
                        return false;
                    }
                    final int index = operation.getOutput().getColumnIndexById(timestampId);
                    plan = operation.getLeft();
                    timestampId = plan.getOutput().getColumnId(index);
                }
                default -> {
                    return false;
                }
            }
        }
        return false;
    }

    /**
     * Whether the rows of the plan have the order of its timestamp whatever the plans of its scans will be. Operator
     * planning proves more, see {@link io.questdb.griffin.plan.logical.PhysicalProperties#orderOf}.
     */
    static boolean isInTimeOrder(LogicalPlan plan) {
        while (true) {
            final int timestampId = plan.getOutput().getTimestampColumnId();
            if (timestampId < 0) {
                return false;
            }
            switch (plan) {
                case ScanPlan scan -> {
                    return timestampId == scan.getNativeTimestampColumnId() && scan.getScanDirection() != SortDirection.DESCENDING;
                }
                case SortPlan sort -> {
                    return !sort.hasNullPlacement()
                            && sort.getColumnIds().size() > 0
                            && sort.getColumnIds().getQuick(0) == timestampId
                            && sort.getDirections().getQuick(0) == SortDirection.ASCENDING;
                }
                case ProjectPlan project -> {
                    final int sourceId = unchangedSourceColumnId(project, timestampId);
                    if (sourceId < 0 || sourceId != project.getChild().getOutput().getTimestampColumnId()) {
                        return false;
                    }
                    plan = project.getChild();
                }
                case FilterPlan _, LimitPlan _ -> plan = plan.inputAt(0);
                case HorizonJoinPlan horizon -> plan = horizon.getMaster();
                case WindowJoinPlan join -> plan = join.getMaster();
                default -> {
                    return false;
                }
            }
        }
    }

    private static int unchangedSourceColumnId(ProjectPlan project, int columnId) {
        final OutputSchema output = project.getOutput();
        final OutputSchema input = project.getChild().getOutput();
        final int count = output.getColumnCount();
        for (int steps = 0; steps < count; steps++) {
            final int index = output.getColumnIndexById(columnId);
            if (index < 0 || !(project.getExpressions().getQuick(index) instanceof ColumnExpression column)
                    || column.isCast()
                    || column.getDataType() != output.getColumnType(index)) {
                return -1;
            }
            columnId = column.getColumnId();
            final int nextIndex = output.getColumnIndexById(columnId);
            if (nextIndex < 0 || nextIndex == index) {
                final int inputIndex = input.getColumnIndexById(columnId);
                return inputIndex >= 0 && input.getColumnType(inputIndex) == column.getDataType() ? columnId : -1;
            }
        }
        return -1;
    }

    /**
     * Whether a join by time may search the rows of the plan in the table that they are of.
     */
    static boolean isTable(LogicalPlan plan) {
        return LogicalPlans.skipProjectsAndFilters(plan) instanceof ScanPlan && isInTimeOrder(plan);
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan) {
        hasMutated = false;
        if (context.isBatch()) {
            plan.walkBottomUp(timeInputs);
        }
        return plan;
    }

    boolean hasMutated() {
        return hasMutated;
    }

    @Override
    public String getName() {
        return "time order";
    }

    private void orderGrouping(GroupingPlan grouping) {
        final ObjList<FunctionExpression> aggregates = grouping.getAggregates();
        final LogicalPlan input = grouping.getChild();
        final boolean isOrderNeeded = grouping instanceof SampleByPlan
                ? isDeclared(input, false)
                : LogicalPlans.hasTimestampAggregate(aggregates) && isDeclared(input, true)
                  || grouping.isSampleBy() && LogicalPlans.hasTableOrderAggregate(aggregates) && isDeclared(input, false);
        if (isOrderNeeded) {
            grouping.replaceInput(0, sorted(input, input.getOutput().getTimestampColumnId()));
        }
    }

    private void orderHorizon(HorizonJoinPlan horizon) {
        final ObjList<HorizonJoinSlave> slaves = horizon.getSlaves();
        for (int i = 0, n = slaves.size(); i < n; i++) {
            if (isTable(slaves.getQuick(i).getInput())) {
                horizon.replaceInput(0, ordered(horizon.getMaster()));
                return;
            }
        }
    }

    private boolean orderInputs(LogicalPlan plan) {
        switch (plan) {
            case GroupingPlan grouping -> orderGrouping(grouping);
            case HorizonJoinPlan horizon -> orderHorizon(horizon);
            case JoinPlan join -> orderJoin(join);
            default -> {
            }
        }
        return true;
    }

    private void orderJoin(JoinPlan join) {
        final ObjList<JoinInput> steps = LogicalPlans.orderedSteps(join);
        for (int i = 1, n = steps.size(); i < n; i++) {
            final JoinInput step = steps.getQuick(i);
            final boolean isSplice = step.getJoinType() == JoinKind.SPLICE;
            if (isSplice) {
                step.setInput(ordered(step.getInput()));
            }
            // the steps between keep the order of the first input, or operator planning tells
            if (isSplice || step.getJoinType().isTemporal() && isTable(step.getInput())) {
                final JoinInput first = steps.getQuick(0);
                first.setInput(ordered(first.getInput()));
            }
        }
    }

    private LogicalPlan ordered(LogicalPlan input) {
        final int timestampId = input.getOutput().getTimestampColumnId();
        return timestampId < 0 || isInTimeOrder(input) ? input : sorted(input, timestampId);
    }

    private LogicalPlan sorted(LogicalPlan input, int timestampId) {
        hasMutated = true;
        return context.sorted(input, timestampId, SortDirection.ASCENDING, input.getPosition());
    }
}
