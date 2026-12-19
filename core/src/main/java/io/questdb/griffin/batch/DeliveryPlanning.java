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

import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.GuardedReadPlan;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.RowOrder;
import io.questdb.griffin.plan.logical.SetOperationKind;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.UnaryPlan;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.ObjObjHashMap;

import static io.questdb.griffin.batch.BatchAggregatePlanner.canReorderAggregateInput;
import static io.questdb.griffin.batch.BatchOperatorLowering.isSortLimit;
import static io.questdb.griffin.batch.JoinStepRules.buildsEverySlave;

/**
 * The requirement pass: propagates what each consumer reads of its input's order back through the logical plan, and
 * records for every plan the {@link BatchDelivery} of its output, which a driver segment that produces that output
 * instantiates. A filter, a projection, a non-sorting LIMIT, a DISTINCT and a set operation pass their consumer's
 * requirement on; a sort, an aggregate, a join and every operation that reads its input in order start their own.
 * A keyed hash aggregate keeps the first-occurrence layout of its groups only where its rows reach a consumer that
 * reads them in order as they are: the result, a LIMIT, an order-reading operation such as a window, or an aggregate
 * whose own layout or result depends on that order. A sort establishes an order of its own and a join emits other rows,
 * so under them the groups have no order, and an order a consumer requires above a join that probes with them has
 * nothing to restore.
 */
final class DeliveryPlanning implements Mutable {
    private static final String GROUP_BY = "Group By";
    private static final String HASH_BUILD = "Hash Build";
    private final ObjObjHashMap<LogicalPlan, BatchDelivery> deliveries = new ObjObjHashMap<>();
    // the sort that the LIMIT the pass passed last bounds, a Top K
    private LogicalPlan boundedSort;

    @Override
    public void clear() {
        deliveries.clear();
        boundedSort = null;
    }

    /**
     * The delivery of the output of {@code plan}, read in order where the pass did not reach the plan.
     */
    BatchDelivery of(LogicalPlan plan) {
        final BatchDelivery delivery = deliveries.get(plan);
        return delivery != null ? delivery : BatchDelivery.RESULT;
    }

    void plan(LogicalPlan root) {
        clear();
        require(root, BatchDelivery.RESULT, true);
    }

    private static String consumerName(LogicalPlan plan) {
        return switch (plan) {
            case HorizonJoinPlan _ -> "Horizon Join";
            case WindowJoinPlan _ -> "Window Join";
            default -> "the consumer";
        };
    }

    private static BatchDelivery unordered(String consumer, String reason) {
        return new BatchDelivery(BatchDelivery.Mode.UNORDERED, consumer, reason, false);
    }

    /**
     * What the consumer of a keyed or global aggregate's input requires: the input order where the aggregate's layout
     * of first occurrences reaches a consumer that reads it, or where its result depends on the input order; order
     * tokens where its first and last values compare them; nothing otherwise. A keyed aggregate that reads no order
     * takes the first failure to arrive, as legacy's parallel GROUP BY raises the first error to arrive; every other
     * aggregate raises a serial execution's error.
     */
    private static BatchDelivery aggregateInput(AggregatePlan aggregate, boolean isLayoutObserved) {
        if (isLayoutObserved) {
            return BatchDelivery.ordered(GROUP_BY);
        }
        if (canReorderAggregateInput(aggregate)) {
            return new BatchDelivery(BatchDelivery.Mode.UNORDERED, GROUP_BY, "which reads no order", !aggregate.isSingleGroup());
        }
        if (!aggregate.hasGroupingSets() && BatchAggregateCompiler.comparesRowOrder(aggregate.getAggregates())) {
            return new BatchDelivery(BatchDelivery.Mode.SEQUENCED, GROUP_BY, "which compares the row ids of first and last values", false);
        }
        return BatchDelivery.ordered(GROUP_BY);
    }

    /**
     * Records the delivery of the output of {@code plan} to a consumer that requires {@code delivery}, which reads the
     * rows as they are when {@code isDirect}, and returns whether the output has an order the batch engine reproduces.
     */
    private boolean require(LogicalPlan plan, BatchDelivery delivery, boolean isDirect) {
        final boolean isOrdered = switch (plan) {
            case UnaryPlan stage -> BatchStageRule.of(stage).require(this, stage, delivery, isDirect);
            case GuardedReadPlan read -> require(read.getFiltered(), delivery, isDirect) & require(read.getOpen(), delivery, isDirect);
            case JoinPlan join -> requireJoin(join, delivery);
            case SetOperationPlan operation -> requireSetOperation(operation, delivery, isDirect);
            default -> {
                // an operation that reads its inputs in order: a window, SAMPLE BY, a fill, LATEST ON, a time series
                // DISTINCT, and the time series joins
                for (int i = 0, n = plan.inputCount(); i < n; i++) {
                    final LogicalPlan input = plan.inputAt(i);
                    if (input != null) {
                        require(input, BatchDelivery.ordered(consumerName(plan)), true);
                    }
                }
                yield true;
            }
        };
        deliveries.put(plan, isOrdered || delivery.mode() == BatchDelivery.Mode.UNORDERED ? delivery
                : unordered(delivery.consumer(), "as its input has no order"));
        return isOrdered;
    }

    boolean requireInput(UnaryPlan stage, BatchDelivery delivery, boolean isDirect) {
        return require(stage.getChild(), delivery, isDirect);
    }

    boolean requireLimit(LimitPlan limit, BatchDelivery delivery, boolean isDirect) {
        if (isSortLimit(limit)) {
            boundedSort = LogicalPlans.skipProjects(limit.getChild());
            return require(limit.getChild(), delivery, false);
        }
        return require(limit.getChild(), BatchDelivery.ordered("Limit"), true);
    }

    boolean requireOrdered(UnaryPlan stage, String consumer) {
        require(stage.getChild(), BatchDelivery.ordered(consumer), true);
        return true;
    }

    boolean requireSort(SortPlan sort, BatchDelivery delivery, boolean isDirect) {
        if (!sort.requiresSort()) {
            return require(sort.getChild(), delivery, isDirect);
        }
        // Rows with equal keys keep the order of their input.
        require(sort.getChild(), BatchDelivery.ordered(sort == boundedSort ? "Top K" : "Sort"), false);
        return true;
    }

    boolean requireAggregate(AggregatePlan aggregate, BatchDelivery delivery, boolean isDirect) {
        final boolean isKeyed = aggregate.getGroupingExpressions().size() > 0;
        final boolean isLayoutObserved = isKeyed && delivery.mode() == BatchDelivery.Mode.ORDERED
                && (aggregate.getStreamKeyIndex() >= 0 || isDirect && aggregate.getRowOrder() == RowOrder.REQUIRED);
        final BatchDelivery input = aggregateInput(aggregate, isLayoutObserved);
        // an aggregate that reads its input in order registers its groups, or folds its values, in that order
        final boolean isInputOrdered = require(aggregate.getChild(), input, input.mode() == BatchDelivery.Mode.ORDERED);
        // a keyed aggregate's groups have an order only when they register in the order of an ordered input
        return !isKeyed || input.mode() == BatchDelivery.Mode.ORDERED && isInputOrdered;
    }

    /**
     * A join emits its rows in the order of the input it probes with, and a hash build chains the rows of a key in the
     * order of their tokens; a time series join reads its inputs in timestamp order.
     */
    private boolean requireJoin(JoinPlan join, BatchDelivery delivery) {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        final boolean isTemporal = LogicalPlans.consumesInputTimestamp(join, 0);
        final BatchDelivery probe = isTemporal ? BatchDelivery.ordered("Join") : delivery;
        final boolean isProbedInOrder = buildsEverySlave(join);
        boolean isOrdered = require(steps.getQuick(0).getInput(), probe, isTemporal);
        for (int i = 1, n = steps.size(); i < n; i++) {
            final JoinInput step = steps.getQuick(i);
            if (step.getJoinType() == JoinKind.UNNEST) {
                continue;
            }
            final BatchDelivery input;
            final boolean isTemporalStep = step.getJoinType().isTemporal() || step.getJoinType().isMasterNullExtensionRead();
            if (isTemporalStep) {
                input = BatchDelivery.ordered("Join");
            } else if (isProbedInOrder) {
                input = new BatchDelivery(BatchDelivery.Mode.SEQUENCED, HASH_BUILD, "which chains the rows of a key by their position", false);
            } else {
                input = probe;
            }
            final boolean isInputOrdered = require(step.getInput(), input, isTemporalStep);
            isOrdered &= isProbedInOrder || isInputOrdered;
        }
        return isOrdered;
    }

    private boolean requireSetOperation(SetOperationPlan operation, BatchDelivery delivery, boolean isDirect) {
        final SetOperationKind kind = operation.getOperation();
        if (operation.isMerged()) {
            final BatchDelivery merge = BatchDelivery.ordered("Merge");
            require(operation.getLeft(), merge, true);
            require(operation.getRight(), merge, true);
            return true;
        }
        final boolean isLeftOrdered = require(operation.getLeft(), delivery, isDirect);
        if (kind.isUnion()) {
            return require(operation.getRight(), delivery, isDirect) && isLeftOrdered;
        }
        // INTERSECT and EXCEPT read the right input as a set
        require(operation.getRight(), unordered("Set Filter", "which reads no order"), false);
        return isLeftOrdered;
    }
}
