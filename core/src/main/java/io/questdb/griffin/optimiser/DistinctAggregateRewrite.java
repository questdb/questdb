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

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.AggregateLowering;
import io.questdb.griffin.CharacterStore;
import io.questdb.griffin.FilteredAggregateFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.PlanRewriter;
import io.questdb.griffin.plan.logical.PlanVisitor;
import io.questdb.griffin.plan.logical.ReadPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.UniqueColumnNames;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;

/**
 * Rewrites single-argument {@code count_distinct(a)} aggregates in the batch engine into two-stage
 * aggregation so parallel hash grouping deduplicates {@code (k..., a)} without per-group growing
 * hash sets:
 * <ul>
 *   <li>Grouped ({@code GROUP BY k...}): inner {@code GROUP BY k..., a} (without dropping NULL
 *       {@code a} rows so groups where all {@code a} are NULL still emit {@code (k..., 0)}) feeding
 *       outer {@code GROUP BY k..., count(a)} (or {@code count()} for no-null types).</li>
 *   <li>Ungrouped (when {@code AggregateBinder.rewriteCountDistinct} did not fire, e.g., with
 *       {@code WHERE}, joins, or subqueries) on a plain column: optional {@code Filter(null != a)}
 *       feeding inner {@code GROUP BY a} feeding outer {@code count()}, enabling count-only
 *       2-segment execution.</li>
 * </ul>
 * <p>
 * Strictly gated on {@link OptimiserContext#isBatch()}; LEGACY plans remain untouched.
 */
final class DistinctAggregateRewrite implements OptimiserPass {
    private static final String DISTINCT_ARG_NAME = "distinct_arg";
    private final CharacterStore characterStore;
    private final PlanVisitor checkSharedTarget = this::checkSharedTarget;
    private final PlanVisitor collectSharedTargets = this::collectSharedTargets;
    private final OptimiserContext context;
    private final FilterPushdown filterPushdown;
    private final PlanNodePools planNodes;
    private final PlanRewriter rewriter = this::rewrite;
    private final ObjHashSet<LogicalPlan> sharedTargets = new ObjHashSet<>();
    private final UniqueColumnNames takenNames;
    private boolean hasFoundSharedTarget;
    private boolean hasMutated;

    DistinctAggregateRewrite(
            OptimiserContext context,
            PlanNodePools planNodes,
            FilterPushdown filterPushdown,
            CharacterStore characterStore,
            UniqueColumnNames takenNames
    ) {
        this.context = context;
        this.planNodes = planNodes;
        this.filterPushdown = filterPushdown;
        this.characterStore = characterStore;
        this.takenNames = takenNames;
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan) throws SqlException {
        hasMutated = false;
        if (!context.isBatch()) {
            return plan;
        }
        sharedTargets.clear();
        try {
            plan.walkTopDown(collectSharedTargets);
            return plan.rewriteBottomUp(rewriter);
        } finally {
            sharedTargets.clear();
        }
    }

    void collectForestSharedTargets(LogicalPlan root, ObjList<LogicalPlan> detachedProducers) {
        sharedTargets.clear();
        root.walkTopDown(collectSharedTargets);
        for (int i = 0, n = detachedProducers.size(); i < n; i++) {
            detachedProducers.getQuick(i).walkTopDown(collectSharedTargets);
        }
    }

    LogicalPlan applyWithSharedTargets(LogicalPlan plan) throws SqlException {
        if (!context.isBatch()) {
            return plan;
        }
        return plan.rewriteBottomUp(rewriter);
    }

    boolean hasMutated() {
        return hasMutated;
    }

    void resetMutated() {
        hasMutated = false;
    }

    @Override
    public void clear() {
        sharedTargets.clear();
    }

    @Override
    public String getName() {
        return "distinct aggregate rewrite";
    }

    private static boolean isEligibleArgType(BoundExpression arg, OutputSchema childOut) {
        final int type = arg.getDataType();
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.SHORT,
                 ColumnType.INT,
                 ColumnType.IPv4,
                 ColumnType.LONG,
                 ColumnType.DATE,
                 ColumnType.TIMESTAMP,
                 ColumnType.UUID,
                 ColumnType.LONG256,
                 ColumnType.STRING,
                 ColumnType.VARCHAR -> true;
            case ColumnType.SYMBOL -> isStaticSymbolColumn(arg, childOut);
            default -> false;
        };
    }

    private static boolean isStaticSymbolColumn(BoundExpression arg, OutputSchema childOut) {
        if (arg instanceof ColumnExpression col && !col.isCast()) {
            final int idx = childOut.getColumnIndexById(col.getColumnId());
            return idx >= 0 && childOut.isSymbolTableStatic(idx);
        }
        return false;
    }

    private TreeWalk checkSharedTarget(LogicalPlan node) {
        if (node.isSharedProducer() || sharedTargets.contains(node)) {
            hasFoundSharedTarget = true;
            return TreeWalk.STOP;
        }
        return TreeWalk.CONTINUE;
    }

    private TreeWalk collectSharedTargets(LogicalPlan node) {
        if (node instanceof ReadPlan read) {
            final LogicalPlan target = read.getTarget();
            if (target != null) {
                sharedTargets.add(target);
            }
        }
        return TreeWalk.CONTINUE;
    }

    private boolean hasSharedTarget(LogicalPlan subtree) {
        if (sharedTargets.size() == 0 && !context.hasSharedSources()) {
            return false;
        }
        hasFoundSharedTarget = false;
        subtree.walkTopDown(checkSharedTarget);
        return hasFoundSharedTarget;
    }

    private LogicalPlan rewrite(LogicalPlan plan) throws SqlException {
        if (!(plan instanceof AggregatePlan agg)) {
            return plan;
        }
        if (agg.hasGroupingSets()
                || agg.getReaderCount() > 0
                || agg.getBucketKeyIndex() >= 0
                || agg.getTimestampColumnId() >= 0
                || agg.getChild() instanceof HorizonJoinPlan) {
            return plan;
        }
        final ObjList<FunctionExpression> aggregates = agg.getAggregates();
        final int aggCount = aggregates.size();
        if (aggCount == 0) {
            return plan;
        }
        BoundExpression distinctArg = null;
        for (int i = 0; i < aggCount; i++) {
            final FunctionExpression call = aggregates.getQuick(i);
            if (call.getOverload().getImplementation() instanceof FilteredAggregateFactory
                    || call.getOverload().getAggregateLowering() != AggregateLowering.Family.COUNT_DISTINCT
                    || call.getArgumentCount() != 1) {
                return plan;
            }
            final BoundExpression arg = call.argumentAt(0);
            if (distinctArg == null) {
                distinctArg = arg;
            } else if (!LogicalPlans.isSameExpression(distinctArg, arg)) {
                return plan;
            }
        }
        assert distinctArg != null;
        final LogicalPlan child = agg.getChild();
        final OutputSchema childOut = child.getOutput();
        if (distinctArg instanceof ConstantExpression
                || !LogicalPlans.isStableWithinExecution(distinctArg)
                || distinctArg.isVolatile()
                || !SqlExecutionRequirements.isComputedAhead(distinctArg)
                || LogicalPlans.hasSubquery(distinctArg)
                || !isEligibleArgType(distinctArg, childOut)) {
            return plan;
        }

        final ObjList<BoundExpression> keys = agg.getGroupingExpressions();
        final int keyCount = keys.size();
        if (keyCount == 0) {
            return rewriteUngrouped(agg, child, childOut, distinctArg);
        }
        int fixedKeyBytes = 0;
        for (int i = 0; i < keyCount; i++) {
            final BoundExpression key = keys.getQuick(i);
            final int keyType = key.getDataType();
            // Skip variable-width grouping keys (VARCHAR/STRING): duplicating and re-hashing
            // wide text keys across two aggregation stages regresses queries like ClickBench Q14.
            if (ColumnType.isVarSize(keyType)
                    || LogicalPlans.hasSubquery(key)
                    || LogicalPlans.isSameExpression(key, distinctArg)) {
                return plan;
            }
            final int keySize = ColumnType.sizeOf(keyType);
            fixedKeyBytes = keySize > 0 && fixedKeyBytes >= 0 ? fixedKeyBytes + keySize : -1;
        }
        // Keep fixed-width single-word keys (<= 8 bytes) with a single fixed-width 32/64-bit
        // distinct argument on the single-stage radix-partitioned GROUP BY + COUNT(DISTINCT) kernel.
        if (aggCount == 1
                && !agg.isInputOrderKept()
                && fixedKeyBytes > 0
                && fixedKeyBytes <= 8
                && isSingleStageDistinctArg(distinctArg, childOut)) {
            return plan;
        }
        return rewriteGrouped(agg, child, childOut, distinctArg);
    }

    private static boolean isSingleStageDistinctArg(BoundExpression arg, OutputSchema childOut) {
        return switch (ColumnType.tagOf(arg.getDataType())) {
            case ColumnType.SHORT,
                 ColumnType.INT,
                 ColumnType.IPv4,
                 ColumnType.LONG,
                 ColumnType.DATE,
                 ColumnType.TIMESTAMP -> true;
            case ColumnType.SYMBOL -> isStaticSymbolColumn(arg, childOut);
            default -> false;
        };
    }

    private LogicalPlan rewriteGrouped(
            AggregatePlan agg,
            LogicalPlan child,
            OutputSchema childOut,
            BoundExpression distinctArg
    ) throws SqlException {
        final ObjList<BoundExpression> keys = agg.getGroupingExpressions();
        final int keyCount = keys.size();
        final OutputSchema aggOut = agg.getOutput();
        final AggregatePlan inner = planNodes.aggregates.next().of(child, agg.getPosition());
        inner.setExplicitGrouping(true);
        inner.setInputOrderKept(agg.isInputOrderKept());
        final OutputSchema innerOut = inner.getOutput();

        for (int i = 0; i < keyCount; i++) {
            final BoundExpression key = keys.getQuick(i);
            inner.getGroupingExpressions().add(key);
            innerOut.addColumnAs(aggOut, i, context.newColumnId(), aggOut.getColumnName(i), false);
        }
        takenNames.of(innerOut);
        try {
            inner.getGroupingExpressions().add(distinctArg);
            final CharSequence argName = takenNames.take(DISTINCT_ARG_NAME, characterStore);
            innerOut.add(context.newColumnId(), argName, distinctArg.getDataType(), false);
            if (ColumnType.isSymbol(distinctArg.getDataType()) && isStaticSymbolColumn(distinctArg, childOut)) {
                innerOut.setSymbolTableStatic(keyCount, true);
            }
        } finally {
            takenNames.clear();
        }
        if (aggOut.getTimestampIndex() >= 0 && aggOut.getTimestampIndex() < keyCount) {
            innerOut.setTimestampIndex(aggOut.getTimestampIndex());
        }

        for (int i = 0; i < keyCount; i++) {
            final int pos = keys.getQuick(i).getPosition();
            keys.setQuick(i, context.columnAt(innerOut, i, pos));
        }
        final boolean isNoNullType = ColumnType.isNoNullSentinelFixedType(distinctArg.getDataType());
        final ObjList<FunctionExpression> aggregates = agg.getAggregates();
        for (int i = 0, n = aggregates.size(); i < n; i++) {
            final FunctionExpression oldCall = aggregates.getQuick(i);
            final BoundExpression countArg = isNoNullType
                    ? null
                    : context.columnAt(innerOut, keyCount, oldCall.argumentAt(0).getPosition());
            aggregates.setQuick(i, context.bindAggregate("count", oldCall.getPosition(), countArg, innerOut));
        }
        agg.replaceInput(0, inner);
        hasMutated = true;
        return agg;
    }

    private LogicalPlan rewriteUngrouped(
            AggregatePlan agg,
            LogicalPlan child,
            OutputSchema childOut,
            BoundExpression distinctArg
    ) throws SqlException {
        // Keep ungrouped static SYMBOL count_distinct on the direct early-exit CountDistinctSymbol path.
        if (!(distinctArg instanceof ColumnExpression col) || col.isCast() || ColumnType.isSymbol(distinctArg.getDataType())) {
            return agg;
        }
        final boolean isNoNullType = ColumnType.isNoNullSentinelFixedType(distinctArg.getDataType());
        LogicalPlan innerInput = child;
        if (!isNoNullType) {
            final BoundExpression predicate = context.bindCall(
                    "!=",
                    0,
                    planNodes.constants.next().ofNull(0).markLiteral(),
                    context.getRewriter().copy(distinctArg),
                    childOut
            );
            final FilterPlan filter = planNodes.filters.next().of(child, predicate, 0);
            // Do not push filters into a subtree that contains a SubplanSharing or SourceReadPlan
            // target: FilterPushdown mutates joins and aggregates in place and would corrupt sibling readers.
            innerInput = hasSharedTarget(child) ? filter : filterPushdown.pushIntoInput(filter);
        }
        final AggregatePlan inner = planNodes.aggregates.next().of(innerInput, agg.getPosition());
        inner.setExplicitGrouping(true);
        inner.setInputOrderKept(agg.isInputOrderKept());
        inner.getGroupingExpressions().add(distinctArg);
        final OutputSchema innerOut = inner.getOutput();
        final int srcIdx = childOut.getColumnIndexById(col.getColumnId());
        final CharSequence argName = srcIdx >= 0 ? childOut.getColumnName(srcIdx) : DISTINCT_ARG_NAME;
        innerOut.add(context.newColumnId(), argName, distinctArg.getDataType(), false);

        final ObjList<FunctionExpression> aggregates = agg.getAggregates();
        for (int i = 0, n = aggregates.size(); i < n; i++) {
            final FunctionExpression oldCall = aggregates.getQuick(i);
            aggregates.setQuick(i, context.bindAggregate("count", oldCall.getPosition(), null, innerOut));
        }
        agg.replaceInput(0, inner);
        hasMutated = true;
        return agg;
    }
}
