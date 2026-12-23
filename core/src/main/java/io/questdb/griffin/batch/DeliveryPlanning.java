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
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BuildSide;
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

import static io.questdb.griffin.batch.BatchFallibility.canFail;
import static io.questdb.griffin.batch.BatchFallibility.canFailOverRows;
import static io.questdb.griffin.batch.BatchAggregatePlanner.canReorderAggregateInput;
import static io.questdb.griffin.batch.BatchAggregatePlanner.computesArgumentsInAnyOrder;
import static io.questdb.griffin.batch.BatchOperatorLowering.isSortLimit;
import static io.questdb.griffin.batch.JoinStepRules.buildsEverySlave;

/**
 * The requirement pass: propagates what each consumer reads of its input's order back through the logical plan, and
 * records for every plan the {@link BatchDelivery} of its output, which a driver segment that produces that output
 * instantiates. A filter, a projection, a non-sorting LIMIT, a DISTINCT and a set operation pass their consumer's
 * requirement on, with what they evaluate over the rows that can fail; a sort, an aggregate, a join and every operation
 * that reads its input in order start their own. A SEMI or ANTI join step reads the keys of its slave as a set.
 * The groups of a GROUP BY with keys have no order, as those of legacy's parallel GROUP BY have none, whatever reads
 * them, a client or a LIMIT too: an order a consumer requires above them has nothing to restore, except the order of the
 * rows of a join that match one group, which only a consumer that reads the order within keys can tell, see
 * {@link OutputOrder}. Two aggregations keep the order of the first rows of their groups: one that streams its groups in
 * the order of a key, and one a SAMPLE BY lowered to, where its rows reach a fill or another consumer that reads them in
 * order as they are. The section on the order of rows of physical-plan.md, next to this class, describes the rules as a
 * whole.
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

    /**
     * What a keyed or global aggregate requires of its input: the input order where {@code isLayoutObserved}, as the
     * layout of first occurrences it keeps reaches the consumer that requires {@code delivery}, or where its result
     * depends on the input order; order tokens where its first and last values compare them; nothing otherwise. A keyed
     * aggregate that reads no order takes the first failure to arrive, as legacy's parallel GROUP BY raises the first
     * error to arrive; every other aggregate raises a serial execution's error.
     */
    private static BatchDelivery aggregateInput(AggregatePlan aggregate, BatchDelivery delivery, boolean isLayoutObserved) {
        final boolean isFallible = !computesArgumentsInAnyOrder(aggregate);
        final boolean isOrderFree = canReorderAggregateInput(aggregate);
        if (isOrderFree && !isLayoutObserved) {
            return new BatchDelivery(BatchDelivery.Mode.UNORDERED, GROUP_BY, "which reads no order", !aggregate.isSingleGroup(), isFallible, false);
        }
        if (!isLayoutObserved && !aggregate.hasGroupingSets() && BatchAggregateCompiler.comparesRowOrder(aggregate.getAggregates())) {
            return new BatchDelivery(BatchDelivery.Mode.SEQUENCED, GROUP_BY, "which compares the row ids of first and last values", false,
                    isFallible, aggregate.isSingleGroup());
        }
        // the values of a single group, and a layout that nothing but its consumer reads, depend on the place of the rows
        return aggregate.isSingleGroup() || isOrderFree && delivery.isPositional()
                ? BatchDelivery.positional(GROUP_BY, isFallible) : BatchDelivery.ordered(GROUP_BY, isFallible);
    }

    /**
     * Whether a join evaluates over the rows it reads what can fail, see {@link BatchFallibility#canFail}: the
     * filter of a step's matches or of its joined rows, or the expressions of an UNNEST.
     */
    private static boolean canJoinFail(JoinPlan join) {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        for (int i = 1, n = steps.size(); i < n; i++) {
            final JoinInput step = steps.getQuick(i);
            if (step.getJoinType() == JoinKind.UNNEST) {
                return true;
            }
            final BoundExpression stepFilter = JoinStepRules.stepFilter(step);
            final BoundExpression joinedRowFilter = step.getJoinedRowFilter();
            if (stepFilter != null && canFail(join, stepFilter) || joinedRowFilter != null && canFail(join, joinedRowFilter)) {
                return true;
            }
        }
        return false;
    }

    /**
     * The order of the rows a join step emits over rows of order {@code master} and {@code slave}: those of the input it
     * probes with, or loops over, and among the rows that match one of them those of the other input. A step that
     * chooses the side it builds as the execution opens emits the rows in either order.
     */
    private static OutputOrder joinedOrder(JoinInput step, OutputOrder master, OutputOrder slave) {
        if (JoinStepRules.isBuildSideChosen(step)) {
            return master.or(slave);
        }
        return JoinStepRules.isMasterBuildable(step) ? slave.over(master) : master.over(slave);
    }

    /**
     * Whether a step reads its input as a set of keys: a SEMI or ANTI step, which builds its slave and emits no row of
     * it, decides each master row by whether a slave row matches, whatever the order of the slave rows, where its match
     * filter, which it evaluates over the slave rows of a key until one matches, cannot fail.
     */
    private static boolean readsKeySet(JoinPlan join, JoinInput step) {
        if (!step.getJoinType().isFiltering()) {
            return false;
        }
        assert JoinStepRules.buildSide(step) == BuildSide.SLAVE;
        final BoundExpression stepFilter = JoinStepRules.stepFilter(step);
        return stepFilter == null || !canFail(join, stepFilter);
    }

    /**
     * Records the delivery of the output of {@code plan} to a consumer that requires {@code delivery}, which reads the
     * rows as they are when {@code isDirect}, and returns the order of the output that the batch engine reproduces.
     */
    private OutputOrder require(LogicalPlan plan, BatchDelivery delivery, boolean isDirect) {
        final OutputOrder order = switch (plan) {
            case UnaryPlan stage -> BatchStageRule.of(stage).require(this, stage, delivery, isDirect);
            case GuardedReadPlan read -> require(read.getFiltered(), delivery, isDirect).or(require(read.getOpen(), delivery, isDirect));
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
                yield OutputOrder.TOTAL;
            }
        };
        deliveries.put(plan, delivery.mode() == BatchDelivery.Mode.UNORDERED || order.isObservedBy(delivery) ? delivery
                : delivery.unordered("as its input has no order"));
        return order;
    }

    /**
     * Passes the requirement of the consumer of {@code stage}, which passes the rows on to it, to the stage's input.
     */
    OutputOrder requireInput(UnaryPlan stage, BatchDelivery delivery, boolean isDirect) {
        return require(stage.getChild(), delivery.through(canFailOverRows(stage)), isDirect);
    }

    OutputOrder requireLimit(LimitPlan limit, BatchDelivery delivery, boolean isDirect) {
        if (isSortLimit(limit)) {
            boundedSort = LogicalPlans.skipProjects(limit.getChild());
            return require(limit.getChild(), delivery, false);
        }
        return require(limit.getChild(), BatchDelivery.positional("Limit", false), true);
    }

    OutputOrder requireOrdered(UnaryPlan stage, String consumer) {
        require(stage.getChild(), BatchDelivery.ordered(consumer), true);
        return OutputOrder.TOTAL;
    }

    OutputOrder requireSort(SortPlan sort, BatchDelivery delivery, boolean isDirect) {
        if (!sort.requiresSort()) {
            return require(sort.getChild(), delivery, isDirect);
        }
        // Rows with equal keys keep the order of their input.
        require(sort.getChild(), BatchDelivery.positional(sort == boundedSort ? "Top K" : "Sort", canFailOverRows(sort)), false);
        return OutputOrder.TOTAL;
    }

    OutputOrder requireAggregate(AggregatePlan aggregate, BatchDelivery delivery, boolean isDirect) {
        final boolean isKeyed = aggregate.getGroupingExpressions().size() > 0;
        // a GROUP BY promises no order of its groups but that of the key it streams by
        final boolean isLayoutObserved = isKeyed && delivery.mode() != BatchDelivery.Mode.UNORDERED
                && (aggregate.getStreamKeyIndex() >= 0 || aggregate.isSampleBy() && isDirect && aggregate.getRowOrder() == RowOrder.REQUIRED);
        final BatchDelivery input = aggregateInput(aggregate, delivery, isLayoutObserved);
        final OutputOrder inputOrder = require(aggregate.getChild(), input, input.mode() != BatchDelivery.Mode.UNORDERED);
        if (!isKeyed) {
            return OutputOrder.TOTAL;
        }
        // the groups of a SAMPLE BY have an order whenever they register in the order of an ordered input
        return isLayoutObserved || aggregate.isSampleBy() && input.mode() == BatchDelivery.Mode.ORDERED ? inputOrder : OutputOrder.NONE;
    }

    /**
     * A join emits its rows in the order of the input it probes with, see {@link #joinedOrder}, and a hash build chains
     * the rows of a key in the order of their tokens; a time series join reads its inputs in timestamp order. The rows
     * the join probes with reach its consumer through what it evaluates over them. A SEMI or ANTI step reads the keys of
     * its slave as a set, see {@link #readsKeySet}.
     */
    private OutputOrder requireJoin(JoinPlan join, BatchDelivery delivery) {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        final boolean isTemporal = LogicalPlans.consumesInputTimestamp(join, 0);
        final BatchDelivery probe = isTemporal ? BatchDelivery.ordered("Join") : delivery.through(canJoinFail(join));
        final boolean isProbedInOrder = buildsEverySlave(join);
        OutputOrder order = require(steps.getQuick(0).getInput(), probe, isTemporal);
        for (int i = 1, n = steps.size(); i < n; i++) {
            final JoinInput step = steps.getQuick(i);
            if (step.getJoinType() == JoinKind.UNNEST) {
                continue;
            }
            if (step.getJoinType().isTemporal() || step.getJoinType().isMasterNullExtensionRead()) {
                order = order.or(require(step.getInput(), BatchDelivery.ordered("Join"), true));
            } else if (readsKeySet(join, step)) {
                require(step.getInput(), new BatchDelivery(BatchDelivery.Mode.UNORDERED, HASH_BUILD, "which reads the keys of its rows",
                        false, false, false), false);
            } else if (isProbedInOrder) {
                order = joinedOrder(step, order, require(step.getInput(), new BatchDelivery(BatchDelivery.Mode.SEQUENCED, HASH_BUILD,
                        "which chains the rows of a key by their position", false, false, false), false));
            } else {
                final boolean isOrderRead = joinedOrder(step, order, OutputOrder.TOTAL).isObservedBy(probe);
                order = joinedOrder(step, order, require(step.getInput(),
                        isOrderRead || probe.mode() == BatchDelivery.Mode.UNORDERED ? probe : probe.unordered("as the join's rows keep no order"), false));
            }
        }
        return order;
    }

    private OutputOrder requireSetOperation(SetOperationPlan operation, BatchDelivery delivery, boolean isDirect) {
        final SetOperationKind kind = operation.getOperation();
        if (operation.isMerged()) {
            final BatchDelivery merge = BatchDelivery.ordered("Merge");
            require(operation.getLeft(), merge, true);
            require(operation.getRight(), merge, true);
            return OutputOrder.TOTAL;
        }
        final OutputOrder left = require(operation.getLeft(), delivery, isDirect);
        if (kind.isUnion()) {
            return left.or(require(operation.getRight(), delivery, isDirect));
        }
        // INTERSECT and EXCEPT read the right input as a set
        require(operation.getRight(), new BatchDelivery(BatchDelivery.Mode.UNORDERED, "Set Filter", "which reads no order", false, false, false), false);
        return left;
    }

    /**
     * How much of the order of a serial execution the rows of a plan have.
     */
    enum OutputOrder {
        /**
         * None: the groups of a GROUP BY, or of a SAMPLE BY whose layout nobody reads, and what passes them on.
         */
        NONE,
        /**
         * The rows that match one row of an input without an order keep an order among themselves, which a consumer that
         * reads the order within keys can tell, such as the first value of a group per row of that input.
         */
        PARTIAL,
        /**
         * Every row has a place among all the rows.
         */
        TOTAL;

        /**
         * Whether a consumer that requires {@code delivery}, which reads an order, can tell this one from none.
         */
        boolean isObservedBy(BatchDelivery delivery) {
            return this == TOTAL || this == PARTIAL && !delivery.isPositional();
        }

        /**
         * The order of rows that have this order or {@code other}, as an execution chooses, or each for a part of them.
         */
        OutputOrder or(OutputOrder other) {
            return compareTo(other) >= 0 ? this : other;
        }

        /**
         * The order of rows that follow this order, and {@code minor} among the rows that share a place in it.
         */
        OutputOrder over(OutputOrder minor) {
            return this == NONE && minor != NONE ? PARTIAL : this;
        }
    }
}
