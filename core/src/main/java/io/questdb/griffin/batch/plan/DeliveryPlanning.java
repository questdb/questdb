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

package io.questdb.griffin.batch.plan;

import io.questdb.griffin.batch.BatchDelivery;
import io.questdb.griffin.batch.agg.BatchAggregateCompiler;
import io.questdb.griffin.batch.agg.GroupSpec;
import io.questdb.griffin.batch.join.JoinStepRules;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.GuardedReadPlan;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ReadPlan;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.UnaryPlan;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.std.Mutable;
import io.questdb.std.ObjIntHashMap;
import io.questdb.std.ObjList;
import io.questdb.std.ObjObjHashMap;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.batch.plan.BatchOperatorLowering.isSortLimit;

/**
 * The requirement pass: propagates what each consumer reads of its input's order back through the logical plan, and
 * records for every plan the {@link BatchDelivery} of its output, which a driver segment that produces that output
 * instantiates. A filter, a projection, a non-sorting LIMIT, a DISTINCT and a set operation pass their consumer's
 * requirement on; a sort, an aggregate, a join and every operation that reads its input in order start their own.
 * The groups of a GROUP BY with keys have no order, as those of legacy's parallel GROUP BY have none, whatever reads
 * them, a client or a LIMIT too: an order a consumer requires above them has nothing to restore. Two aggregations keep the order of the first rows of their groups: one that streams its groups in
 * the order of a key, and one a SAMPLE BY lowered to, where its rows reach a fill or another consumer that reads them in
 * order as they are. The section on the order of rows of physical-plan.md, next to this class, describes the rules as a
 * whole.
 */
final class DeliveryPlanning implements Mutable {
    private static final String GROUP_BY = "Group By";
    private static final String HASH_BUILD = "Hash Build";
    private final ObjObjHashMap<LogicalPlan, BatchDelivery> deliveries = new ObjObjHashMap<>();
    // memoized true OutputOrder of each plan, used by ReadPlan readers to reflect their target's real order
    private final ObjObjHashMap<LogicalPlan, OutputOrder> orders = new ObjObjHashMap<>();
    // raw incoming delivery last propagated into each plan's subtree
    private final ObjObjHashMap<LogicalPlan, BatchDelivery> propagated = new ObjObjHashMap<>();
    // strictest delivery demanded by any ReadPlan targeting each shared producer
    private final ObjObjHashMap<LogicalPlan, BatchDelivery> readerDeliveries = new ObjObjHashMap<>();
    // memoized conjunctive total-order results for shared CTE DAGs (0 = false, 1 = true)
    private final ObjIntHashMap<LogicalPlan> totalOrders = new ObjIntHashMap<>();
    // shared producers whose merged delivery became strictly stronger after their initial visit
    private final ObjList<LogicalPlan> upgradedTargets = new ObjList<>();
    // the sort that the LIMIT the pass passed last bounds, a Top K
    private LogicalPlan boundedSort;
    private ObjIntHashMap<LogicalPlan> observedCache;

    @Override
    public void clear() {
        deliveries.clear();
        orders.clear();
        propagated.clear();
        readerDeliveries.clear();
        totalOrders.clear();
        upgradedTargets.clear();
        boundedSort = null;
        observedCache = null;
    }

    /**
     * The delivery of the output of {@code plan}, read in order where the pass did not reach the plan.
     */
    BatchDelivery of(LogicalPlan plan) {
        final BatchDelivery delivery = deliveries.get(plan);
        return delivery != null ? delivery : BatchDelivery.RESULT;
    }

    /**
     * Whether every input branch of {@code plan} has a reproducible total row order. Unlike {@link #outputOrder},
     * which uses disjunction ({@link OutputOrder#or}) for delivery eligibility, this check is strictly conjunctive
     * across {@code UNION ALL}, {@link GuardedReadPlan}, and multi-side joins. Memoized in {@link #totalOrders}
     * so shared CTE DAGs traverse in O(V + E).
     */
    boolean hasTotalOrder(LogicalPlan plan) {
        final int cached = totalOrders.get(plan);
        if (cached >= 0) {
            return cached != 0;
        }
        final boolean ordered = switch (plan) {
            case ReadPlan read -> hasTotalOrder(read.getTarget());
            case GuardedReadPlan read -> hasTotalOrder(read.getFiltered()) && hasTotalOrder(read.getOpen());
            case AggregatePlan aggregate -> aggregate.getGroupingExpressions().size() == 0
                    || aggregate.getStreamKeyIndex() >= 0 && hasTotalOrder(aggregate.getChild());
            case DistinctPlan distinct -> distinct.getAlgorithm() != DistinctPlan.Algorithm.HASH
                    || hasTotalOrder(distinct.getChild());
            case FilterPlan filter -> hasTotalOrder(filter.getChild());
            case LimitPlan limit -> hasTotalOrder(limit.getChild());
            case ProjectPlan project -> hasTotalOrder(project.getChild());
            case SortPlan sort -> sort.requiresSort() || hasTotalOrder(sort.getChild());
            case SetOperationPlan operation -> operation.isMerged()
                    || hasTotalOrder(operation.getLeft()) && hasTotalOrder(operation.getRight());
            case JoinPlan join -> joinHasTotalOrder(join);
            default -> true;
        };
        totalOrders.put(plan, ordered ? 1 : 0);
        return ordered;
    }

    void plan(LogicalPlan root, ObjIntHashMap<LogicalPlan> observedCache) {
        clear();
        this.observedCache = observedCache;
        require(root, BatchDelivery.RESULT);
        // Re-propagate into any shared producer whose ReadPlan readers demand a stricter delivery than its direct consumer.
        while (upgradedTargets.size() > 0) {
            final LogicalPlan target = upgradedTargets.popLast();
            final BatchDelivery prev = propagated.get(target);
            final BatchDelivery readerReq = readerDeliveries.get(target);
            if (prev != null && readerReq != null) {
                final BatchDelivery merged = mergeDelivery(prev, readerReq);
                if (isStricter(merged, prev)) {
                    final LogicalPlan savedBoundedSort = boundedSort;
                    boundedSort = null;
                    try {
                        require(target, merged);
                    } finally {
                        boundedSort = savedBoundedSort;
                    }
                }
            }
        }
    }

    private static String consumerName(LogicalPlan plan) {
        return switch (plan) {
            case HorizonJoinPlan _ -> "Horizon Join";
            case WindowJoinPlan _ -> "Window Join";
            default -> "the consumer";
        };
    }

    private static boolean isStricter(BatchDelivery candidate, BatchDelivery current) {
        return rank(candidate) > rank(current)
                || current.limit() != null && candidate.limit() == null
                || current.isLimited() && !candidate.isLimited();
    }

    private static BatchDelivery mergeDelivery(BatchDelivery a, BatchDelivery b) {
        final BatchDelivery stricter = rank(b) > rank(a) ? b : a;
        // A shared producer is brief only if every consumer is bounded by the same limit, and limited only if every consumer is limited.
        final LimitPlan limit = a.limit() == b.limit() ? a.limit() : null;
        return stricter.under(limit, a.isLimited() && b.isLimited());
    }

    private static int rank(BatchDelivery delivery) {
        return switch (delivery.mode()) {
            case UNORDERED -> 0;
            case SEQUENCED -> 1;
            case ORDERED -> delivery.isSortConsumer() ? 2 : (delivery.isPositional() ? 3 : 4);
        };
    }

    /**
     * What an aggregate requires of its input: the order of the rows for groups that complete in the order of a key, for
     * calls whose states merge in that order alone, and where one driver computes a value that needs it; the order tokens
     * for calls that compare them; the same rows in the same places for the digits of a single group, see
     * {@link GroupSpec#isMorselOrdered}; nothing otherwise.
     */
    private static BatchDelivery aggregateInput(AggregatePlan aggregate) {
        if (aggregate.getStreamKeyIndex() >= 0) {
            return BatchDelivery.ordered(GROUP_BY);
        }
        final boolean isSingleGroup = aggregate.isSingleGroup();
        if (!BatchAggregatePlanner.canGroup(aggregate) || GroupSpec.isMorselOrdered(aggregate)) {
            // the values of a single group depend on the place of the rows alone
            return isSingleGroup ? BatchDelivery.positional(GROUP_BY) : BatchDelivery.ordered(GROUP_BY);
        }
        return BatchAggregateCompiler.readsTokens(aggregate.getAggregates())
                ? BatchDelivery.sequenced(GROUP_BY, "which compares the row ids of first and last values", isSingleGroup)
                : BatchDelivery.unordered(GROUP_BY, "which reads no order");
    }

    private boolean joinHasTotalOrder(JoinPlan join) {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        boolean ordered = hasTotalOrder(steps.getQuick(0).getInput());
        for (int i = 1, n = steps.size(); i < n; i++) {
            final JoinInput step = steps.getQuick(i);
            if (step.getJoinType() == JoinKind.UNNEST) {
                continue;
            }
            if (step.getJoinType().isTemporal() || step.isMarkout()) {
                ordered = ordered && hasTotalOrder(step.getInput());
                continue;
            }
            switch (JoinStepRules.buildSide(steps, i, observedCache)) {
                case MASTER -> ordered = hasTotalOrder(step.getInput());
                case SMALLER -> ordered = ordered && hasTotalOrder(step.getInput());
                case FIXED_MASTER, SLAVE -> {
                }
            }
        }
        return ordered;
    }

    private OutputOrder joinOutputOrder(JoinPlan join) {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        OutputOrder order = outputOrder(steps.getQuick(0).getInput());
        for (int i = 1, n = steps.size(); i < n; i++) {
            final JoinInput step = steps.getQuick(i);
            if (step.getJoinType() == JoinKind.UNNEST) {
                continue;
            }
            if (step.getJoinType().isTemporal() || step.isMarkout()) {
                order = order.or(outputOrder(step.getInput()));
                continue;
            }
            switch (JoinStepRules.buildSide(steps, i, observedCache)) {
                case MASTER -> order = outputOrder(step.getInput());
                case SMALLER -> order = order.or(outputOrder(step.getInput()));
                case FIXED_MASTER, SLAVE -> {
                }
            }
        }
        return order;
    }

    /**
     * Computes and memoizes the true bottom-up {@link OutputOrder} of {@code plan}, following {@link ReadPlan#getTarget()}.
     */
    private OutputOrder outputOrder(LogicalPlan plan) {
        final OutputOrder cached = orders.get(plan);
        if (cached != null) {
            return cached;
        }
        final OutputOrder order = switch (plan) {
            case ReadPlan read -> outputOrder(read.getTarget());
            case GuardedReadPlan read -> outputOrder(read.getFiltered()).or(outputOrder(read.getOpen()));
            case AggregatePlan aggregate -> aggregate.getGroupingExpressions().size() == 0
                    ? OutputOrder.TOTAL
                    : aggregate.getStreamKeyIndex() >= 0 ? outputOrder(aggregate.getChild()) : OutputOrder.NONE;
            case DistinctPlan distinct -> distinct.getAlgorithm() == DistinctPlan.Algorithm.HASH
                    ? outputOrder(distinct.getChild()) : OutputOrder.TOTAL;
            case FilterPlan filter -> outputOrder(filter.getChild());
            case LimitPlan limit -> outputOrder(limit.getChild());
            case ProjectPlan project -> outputOrder(project.getChild());
            case SortPlan sort -> sort.requiresSort() ? OutputOrder.TOTAL : outputOrder(sort.getChild());
            case SetOperationPlan operation -> operation.isMerged()
                    ? OutputOrder.TOTAL
                    : outputOrder(operation.getLeft()).or(outputOrder(operation.getRight()));
            case JoinPlan join -> joinOutputOrder(join);
            default -> OutputOrder.TOTAL;
        };
        orders.put(plan, order);
        return order;
    }

    /**
     * Records the delivery of the output of {@code plan} to a consumer that requires {@code delivery}, and returns the
     * order of the output that the batch engine reproduces.
     */
    private OutputOrder require(LogicalPlan plan, BatchDelivery delivery) {
        if (plan instanceof ReadPlan read) {
            final LogicalPlan target = read.getTarget();
            final OutputOrder order = outputOrder(target);
            final BatchDelivery effectiveRead = delivery.mode() == BatchDelivery.Mode.UNORDERED || order == OutputOrder.TOTAL
                    ? delivery : delivery.unordered("as its input has no order");
            final BatchDelivery existing = readerDeliveries.get(target);
            final BatchDelivery mergedReader = existing != null ? mergeDelivery(existing, effectiveRead) : effectiveRead;
            readerDeliveries.put(target, mergedReader);
            final BatchDelivery prevPropagated = propagated.get(target);
            if (prevPropagated != null && isStricter(mergeDelivery(prevPropagated, mergedReader), prevPropagated)) {
                upgradedTargets.add(target);
            }
            orders.put(read, order);
            deliveries.put(read, effectiveRead);
            return order;
        }
        final BatchDelivery readerReq = readerDeliveries.get(plan);
        final BatchDelivery incoming = readerReq != null ? mergeDelivery(delivery, readerReq) : delivery;
        propagated.put(plan, incoming);
        final OutputOrder order = switch (plan) {
            case UnaryPlan stage -> BatchStageRule.of(stage).require(this, stage, incoming);
            case GuardedReadPlan read -> require(read.getFiltered(), incoming).or(require(read.getOpen(), incoming));
            case JoinPlan join -> requireJoin(join, incoming);
            case SetOperationPlan operation -> requireSetOperation(operation, incoming);
            default -> {
                // an operation that reads its inputs in order: a window, SAMPLE BY, a fill, LATEST ON, a time series
                // DISTINCT, and the time series joins
                for (int i = 0, n = plan.inputCount(); i < n; i++) {
                    final LogicalPlan input = plan.inputAt(i);
                    if (input != null) {
                        require(input, BatchDelivery.ordered(consumerName(plan)).under(null, incoming.isLimited()));
                    }
                }
                yield OutputOrder.TOTAL;
            }
        };
        orders.put(plan, order);
        deliveries.put(plan, incoming.mode() == BatchDelivery.Mode.UNORDERED || order == OutputOrder.TOTAL ? incoming
                : incoming.unordered("as its input has no order"));
        return order;
    }

    /**
     * Passes the requirement of the consumer of {@code stage}, which passes the rows on to it, to the stage's input.
     */
    OutputOrder requireInput(UnaryPlan stage, BatchDelivery delivery) {
        return require(stage.getChild(), delivery);
    }

    OutputOrder requireLimit(LimitPlan limit, BatchDelivery delivery) {
        if (isSortLimit(limit)) {
            final LogicalPlan savedBoundedSort = boundedSort;
            boundedSort = LogicalPlans.skipProjects(limit.getChild());
            try {
                return require(limit.getChild(), delivery);
            } finally {
                boundedSort = savedBoundedSort;
            }
        }
        return require(limit.getChild(), BatchDelivery.positional("Limit").limited(BatchOperatorLowering.readsFewRows(limit) ? limit : null));
    }

    OutputOrder requireOrdered(UnaryPlan stage, String consumer, @Nullable LimitPlan limit) {
        return requireOrdered(stage, consumer, limit, limit != null);
    }

    OutputOrder requireOrdered(UnaryPlan stage, String consumer, @Nullable LimitPlan limit, boolean isLimited) {
        require(stage.getChild(), BatchDelivery.ordered(consumer).under(limit, isLimited));
        return OutputOrder.TOTAL;
    }

    OutputOrder requireSort(SortPlan sort, BatchDelivery delivery) {
        if (!sort.requiresSort()) {
            return require(sort.getChild(), delivery);
        }
        // Rows with equal keys keep the order of their input. A sort that restores the order of the last rows, see
        // BatchOperatorLowering#isRestoring, turns them round as well: they come in the reverse of the order of their table.
        require(sort.getChild(), BatchDelivery.forSort(sort == boundedSort ? "Top K" : "Sort"));
        return OutputOrder.TOTAL;
    }

    OutputOrder requireAggregate(AggregatePlan aggregate) {
        final BatchDelivery input = aggregateInput(aggregate);
        final OutputOrder inputOrder = require(aggregate.getChild(), input);
        if (aggregate.getGroupingExpressions().size() == 0) {
            return OutputOrder.TOTAL;
        }
        // a GROUP BY promises no order of its groups but that of the key it streams by
        return aggregate.getStreamKeyIndex() >= 0 ? inputOrder : OutputOrder.NONE;
    }

    /**
     * A relational join step puts its rows out in the order of the input it probes with, and keeps none of the order of
     * the one it builds, see {@link JoinStepRules#buildSide}; a time series join reads its inputs in timestamp order.
     */
    private OutputOrder requireJoin(JoinPlan join, BatchDelivery delivery) {
        final LogicalPlan savedBoundedSort = boundedSort;
        boundedSort = null;
        try {
            final ObjList<JoinInput> steps = join.getOrderedInputs();
            final boolean isTemporal = LogicalPlans.consumesInputTimestamp(join, 0);
            final BatchDelivery ordered = BatchDelivery.ordered("Join").under(null, delivery.isLimited());
            final BatchDelivery build = BatchDelivery.unordered(HASH_BUILD, "which keeps no order of its rows");
            // the last step that probes with its own input, and so builds the rows of every step before it, or the first input
            int driving = 0;
            for (int i = 1, n = steps.size(); i < n; i++) {
                final JoinInput step = steps.getQuick(i);
                if (step.getJoinType().isRelational() && !step.isMarkout() && JoinStepRules.isRightDriven(steps, i, observedCache)) {
                    driving = i;
                }
            }
            final BatchDelivery probe = driving == 0 && isTemporal ? ordered : delivery;
            OutputOrder order = require(steps.getQuick(0).getInput(), isTemporal ? ordered : (driving == 0 ? probe : build));
            for (int i = 1, n = steps.size(); i < n; i++) {
                final JoinInput step = steps.getQuick(i);
                if (step.getJoinType() == JoinKind.UNNEST) {
                    continue;
                }
                if (step.getJoinType().isTemporal() || step.isMarkout()) {
                    order = order.or(require(step.getInput(), ordered));
                    continue;
                }
                switch (JoinStepRules.buildSide(steps, i, observedCache)) {
                    case MASTER -> order = require(step.getInput(), i == driving ? probe : build);
                    case SMALLER -> order = order.or(require(step.getInput(), driving == 0 ? probe : build));
                    case FIXED_MASTER, SLAVE -> require(step.getInput(), build);
                }
            }
            return order;
        } finally {
            boundedSort = savedBoundedSort;
        }
    }

    private OutputOrder requireSetOperation(SetOperationPlan operation, BatchDelivery delivery) {
        if (operation.isMerged()) {
            final BatchDelivery merge = BatchDelivery.ordered("Merge").under(null, delivery.isLimited());
            require(operation.getLeft(), merge);
            require(operation.getRight(), merge);
            return OutputOrder.TOTAL;
        }
        return require(operation.getLeft(), delivery).or(require(operation.getRight(), delivery));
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
         * Every row has a place among all the rows.
         */
        TOTAL;

        /**
         * The order of rows that have this order or {@code other}, as an execution chooses, or each for a part of them.
         */
        OutputOrder or(OutputOrder other) {
            return compareTo(other) >= 0 ? this : other;
        }
    }
}
