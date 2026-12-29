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

import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.PlanVisitor;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.std.ObjList;

/**
 * Drops the ordering operators beneath an aggregate whose result does not depend on its input order.
 */
final class AggregateInputOrder {
    private static final PlanVisitor ORDERED_BRANCHES = AggregateInputOrder::markOrderedBranchAggregate;

    private static boolean hasTemporalStep(JoinPlan join) {
        final ObjList<JoinInput> ordered = LogicalPlans.orderedSteps(join);
        for (int i = 1, n = ordered.size(); i < n; i++) {
            if (ordered.getQuick(i).getJoinType().isTemporal()) {
                return true;
            }
        }
        return false;
    }

    private static boolean isUnorderedAggregate(AggregatePlan aggregate, boolean isBatch) {
        if (!LogicalPlans.isAggregateOrderIndependent(aggregate)) {
            return false;
        }
        if (isBatch) {
            return aggregate.getAggregates().size() > 0 || aggregate.hasExplicitGrouping();
        }
        // Key-only grouping and an explicit GROUP BY clause keep their input order on LEGACY,
        // including beneath an outer ORDER BY that leaves ties among their rows (see OrderPlanning).
        return aggregate.getAggregates().size() > 0 && !aggregate.hasExplicitGrouping();
    }

    private static TreeWalk markOrderedBranchAggregate(LogicalPlan plan) {
        if (plan instanceof SetOperationPlan operation) {
            LogicalPlan first = operation;
            while (first instanceof SetOperationPlan left) {
                first = left.getLeft();
            }
            first = LogicalPlans.skipProjects(first);
            if (LogicalPlans.skipProjects(operation.getRight()) instanceof AggregatePlan branch
                    && !(first instanceof AggregatePlan) && !(first instanceof SortPlan)) {
                branch.setInputOrderKept(true);
            }
        }
        return TreeWalk.CONTINUE;
    }

    private LogicalPlan removeAggregateInputOrder(LogicalPlan plan, boolean isBatch, int requiredTimestampId) {
        switch (plan) {
            case SortPlan sort -> {
                if (LogicalPlans.skipProjects(sort.getChild()) instanceof WindowPlan) {
                    return plan;
                }
                if (requiredTimestampId >= 0
                        && sort.getOutput().getTimestampColumnId() == requiredTimestampId
                        && sort.getChild().getOutput().getTimestampColumnId() != requiredTimestampId) {
                    return plan;
                }
                return removeAggregateInputOrder(sort.getChild(), isBatch, requiredTimestampId);
            }
            case WindowPlan window -> {
                if (!LogicalPlans.isInputOrderIgnored(window)) {
                    return plan;
                }
                final LogicalPlan input = window.getChild();
                final LogicalPlan replacement = removeAggregateInputOrder(input, isBatch, requiredTimestampId);
                if (replacement.getOutput().getTimestampColumnId() == input.getOutput().getTimestampColumnId()) {
                    window.replaceInput(0, replacement);
                }
                return plan;
            }
            case FilterPlan filter when LogicalPlans.isOrderTransparent(filter) -> {
                filter.replaceInput(0, removeAggregateInputOrder(filter.getChild(), isBatch, requiredTimestampId));
                return plan;
            }
            case ProjectPlan project when LogicalPlans.isOrderTransparent(project) -> {
                final int childTsId = requiredTimestampId >= 0
                        ? LogicalPlans.projectedSourceColumnId(project, requiredTimestampId)
                        : -1;
                if (hasReplacedWithUnorderedInput(project, isBatch, childTsId)) {
                    LogicalPlans.deriveTimestamps(project);
                }
                return plan;
            }
            case JoinPlan join -> {
                OrderPlanning.removeUnreadTemporalOrder(join);
                if (isBatch && !hasTemporalStep(join)) {
                    final ObjList<JoinInput> ordered = LogicalPlans.orderedSteps(join);
                    boolean isChanged = false;
                    for (int i = 0, n = ordered.size(); i < n; i++) {
                        final JoinInput step = ordered.getQuick(i);
                        final LogicalPlan input = step.getInput();
                        if (input != null) {
                            final int inputTsId = i == 0 ? requiredTimestampId : -1;
                            final LogicalPlan replacement = removeAggregateInputOrder(input, true, inputTsId);
                            if (replacement != input) {
                                step.setInput(replacement);
                                isChanged = true;
                            }
                        }
                    }
                    if (isChanged) {
                        LogicalPlans.deriveJoinTimestamps(join);
                    }
                }
                return plan;
            }
            case HorizonJoinPlan horizon -> {
                OrderPlanning.removeUnreadTemporalOrder(horizon);
                return plan;
            }
            case SetOperationPlan union when union.getOperation().isUnion() -> {
                for (int i = 0, n = union.inputCount(); i < n; i++) {
                    final LogicalPlan input = union.inputAt(i);
                    union.replaceInput(input, removeAggregateInputOrder(input, isBatch, -1));
                }
                return plan;
            }
            default -> {
                // LIMIT observes order, DISTINCT selects an implementation from it,
                // and EXCEPT and INTERSECT designate their first branch's timestamp.
                return plan;
            }
        }
    }

    /**
     * Returns whether the input or its designated timestamp changed.
     */
    private boolean hasReplacedWithUnorderedInput(ProjectPlan project, boolean isBatch, int requiredTimestampId) {
        final LogicalPlan input = project.getChild();
        final int timestampId = input.getOutput().getTimestampColumnId();
        final LogicalPlan replacement = removeAggregateInputOrder(input, isBatch, requiredTimestampId);
        project.replaceInput(0, replacement);
        return input != replacement || timestampId != replacement.getOutput().getTimestampColumnId();
    }

    /**
     * When the first branch of a set operation is neither an aggregate nor a sort, it emits rows in
     * its input order; an aggregate in a later branch then keeps the ORDER BY below it as well, see
     * {@link AggregatePlan#isInputOrderKept()}.
     */
    void markOrderedBranchAggregates(LogicalPlan plan) {
        plan.walkTopDown(ORDERED_BRANCHES);
    }

    void removeInputOrder(AggregatePlan aggregate, boolean isBatch) {
        if (isUnorderedAggregate(aggregate, isBatch) && !aggregate.isInputOrderKept()) {
            final int requiredTs = LogicalPlans.isChildTimestampRequired(aggregate, aggregate.getChild(), false)
                    ? aggregate.getChild().getOutput().getTimestampColumnId()
                    : -1;
            aggregate.replaceInput(0, removeAggregateInputOrder(aggregate.getChild(), isBatch, requiredTs));
        }
    }
}
