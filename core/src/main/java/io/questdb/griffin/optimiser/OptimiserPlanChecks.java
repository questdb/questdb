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
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.TableFunctionSources;
import io.questdb.griffin.batch.agg.BatchAggregateCompiler;
import io.questdb.griffin.engine.functions.rnd.LongSequenceFunctionFactory;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.DomainReadPlan;
import io.questdb.griffin.plan.logical.Fallibility;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanVisitor;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ReadPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.SourceReadPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.TypeExpression;
import io.questdb.std.IntHashSet;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Shared package-private safety and key-uniqueness checks used by {@link ColumnPruning},
 * {@link WidePayloadJoinDeferral}, and {@link AggregateInputOrder}.
 */
final class OptimiserPlanChecks {
    private static final int DROPPABLE_LIFTED_SOURCE_REQUIREMENTS =
            SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT;
    private static final PlanVisitor SAFE_COUNT_LIMIT_SUBTREE = plan -> checkSafeSubtreeNode(plan, true, null);
    private static final PlanVisitor SAFE_DROPPABLE_SUBTREE = plan -> checkSafeSubtreeNode(plan, false, null);

    private OptimiserPlanChecks() {
    }

    static boolean isExactIntegralType(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG -> true;
            default -> false;
        };
    }

    /**
     * Whether {@code plan} (the child of a constant {@link LimitPlan} beneath {@code count()}) contains only
     * side-effect-free, order-independent, infallible relational operators whose row count does not change
     * when inner sorts are dropped.
     */
    static boolean isSafeCountLimitSubtree(LogicalPlan plan) {
        return plan.walkTopDown(SAFE_COUNT_LIMIT_SUBTREE);
    }

    /**
     * Whether {@code plan} contains only side-effect-free, infallible, non-volatile, unobserved operators
     * and no shared/source/domain reads, so dropping the subtree (or pruning an unused unique LEFT JOIN
     * over it) cannot silence errors or drop side effects.
     */
    static boolean isSafeDroppableSubtree(LogicalPlan plan) {
        return plan.walkTopDown(SAFE_DROPPABLE_SUBTREE);
    }

    /**
     * Whether {@code plan} produces at most one row per distinct value of the slave join keys {@code keys}.
     * Callers provide reusable scratch sets {@code uniqueKeyIds} and {@code uniqueNextKeyIds}.
     */
    static boolean isUniqueOnKeys(
            LogicalPlan plan,
            ObjList<JoinKey> keys,
            OutputSchema masterOut,
            OutputSchema slaveOut,
            IntHashSet uniqueKeyIds,
            IntHashSet uniqueNextKeyIds
    ) {
        uniqueKeyIds.clear();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final JoinKey key = keys.getQuick(i);
            final int mIdx = masterOut.getColumnIndexById(key.getMasterColumnId());
            final int sIdx = slaveOut.getColumnIndexById(key.getSlaveColumnId());
            if (mIdx < 0 || sIdx < 0) {
                return false;
            }
            final int mType = masterOut.getColumnType(mIdx);
            final int sType = slaveOut.getColumnType(sIdx);
            if (LogicalPlans.isFloatingPoint(mType) || LogicalPlans.isFloatingPoint(sType)) {
                return false;
            }
            if (mType != sType && !(isExactIntegralType(mType) && isExactIntegralType(sType))) {
                return false;
            }
            uniqueKeyIds.add(key.getSlaveColumnId());
        }
        LogicalPlan cur = plan;
        while (true) {
            if (cur instanceof ProjectPlan project) {
                uniqueNextKeyIds.clear();
                final OutputSchema out = project.getOutput();
                final ObjList<BoundExpression> exprs = project.getExpressions();
                for (int i = 0, n = out.getColumnCount(); i < n; i++) {
                    if (uniqueKeyIds.contains(out.getColumnId(i))) {
                        final BoundExpression e = LogicalPlans.skipIdentities(exprs.getQuick(i));
                        if (e instanceof ColumnExpression col && !col.isCast()) {
                            uniqueNextKeyIds.add(col.getColumnId());
                        }
                    }
                }
                uniqueKeyIds.clear();
                uniqueKeyIds.addAll(uniqueNextKeyIds);
                uniqueNextKeyIds.clear();
                cur = project.getChild();
            } else if (cur instanceof FilterPlan filter) {
                cur = filter.getChild();
            } else if (cur instanceof SortPlan sort) {
                cur = sort.getChild();
            } else {
                break;
            }
        }
        if (cur instanceof AggregatePlan agg) {
            if (agg.hasGroupingSets()) {
                return false;
            }
            final int keyCount = agg.getGroupingExpressions().size();
            final OutputSchema out = agg.getOutput();
            for (int i = 0; i < keyCount; i++) {
                if (!uniqueKeyIds.contains(out.getColumnId(i))) {
                    return false;
                }
            }
            return true;
        }
        if (cur instanceof DistinctPlan distinct) {
            final OutputSchema out = distinct.getOutput();
            if (out.getColumnCount() == 0) {
                return false;
            }
            for (int i = 0, n = out.getColumnCount(); i < n; i++) {
                if (!uniqueKeyIds.contains(out.getColumnId(i))) {
                    return false;
                }
            }
            return true;
        }
        return false;
    }

    /**
     * Whether evaluating {@code expr} may fail on a column value, is unstable/volatile within execution,
     * has observed side effects, or contains a subquery.
     */
    static boolean isUnsafeExpr(@Nullable BoundExpression expr) {
        return expr != null && (Fallibility.mayFailOnColumnValue(expr)
                || LogicalPlans.isUnstableWithinExecution(expr)
                || SqlExecutionRequirements.isObserved(expr)
                || LogicalPlans.hasSubquery(expr));
    }

    /**
     * Checks whether an unread lifted uncorrelated scalar subquery subtree {@code root} can be dropped safely:
     * enforces the full {@link #isSafeDroppableSubtree} checks and additionally permits deterministic, unobserved,
     * infallible {@link FunctionSourcePlan} leaves (including SHOW statements, administrative metadata sources
     * deferred to codegen, and cursor arguments whose inner plan is also safe), as well as internal
     * {@link SourceReadPlan} / {@link DomainReadPlan} nodes whose target belongs to {@code root} (never external
     * {@link io.questdb.griffin.plan.logical.SharedReadPlan} CTE reads).
     */
    static boolean isSafeDroppableLiftedScalarSubtree(
            LogicalPlan root,
            TableFunctionSources functionSources,
            @Nullable ObjHashSet<Object> scratchTargets
    ) {
        final ObjHashSet<Object> ownedTargets = scratchTargets != null ? scratchTargets : new ObjHashSet<>();
        ownedTargets.clear();
        try {
            collectOwnedTargets(root, ownedTargets);
            return checkSafeLiftedSubtree(root, functionSources, ownedTargets);
        } finally {
            ownedTargets.clear();
        }
    }

    private static void collectOwnedTargets(LogicalPlan node, ObjHashSet<Object> ownedTargets) {
        if (node instanceof JoinPlan join) {
            final ObjList<JoinInput> inputs = join.getInputs();
            for (int i = 0, n = inputs.size(); i < n; i++) {
                ownedTargets.add(inputs.getQuick(i));
            }
        } else if (node instanceof AggregatePlan agg) {
            ownedTargets.add(agg);
        }
        for (int i = 0, n = node.inputCount(); i < n; i++) {
            final LogicalPlan child = node.inputAt(i);
            if (child != null) {
                collectOwnedTargets(child, ownedTargets);
            }
        }
    }

    private static boolean checkSafeLiftedSubtree(
            LogicalPlan node,
            TableFunctionSources functionSources,
            ObjHashSet<Object> ownedTargets
    ) {
        if (checkSafeSubtreeNode(node, false, functionSources, ownedTargets) == TreeWalk.STOP) {
            return false;
        }
        for (int i = 0, n = node.inputCount(); i < n; i++) {
            final LogicalPlan child = node.inputAt(i);
            if (child != null && !checkSafeLiftedSubtree(child, functionSources, ownedTargets)) {
                return false;
            }
        }
        return true;
    }

    private static TreeWalk checkSafeSubtreeNode(LogicalPlan node, boolean isCountLimitMode, @Nullable TableFunctionSources functionSources) {
        return checkSafeSubtreeNode(node, isCountLimitMode, functionSources, null);
    }

    private static TreeWalk checkSafeSubtreeNode(
            LogicalPlan node,
            boolean isCountLimitMode,
            @Nullable TableFunctionSources functionSources,
            @Nullable ObjHashSet<Object> ownedTargets
    ) {
        if (node.isMaterialized() || node.isSharedProducer()) {
            return TreeWalk.STOP;
        }
        if (node instanceof ReadPlan) {
            if (ownedTargets != null) {
                if (node instanceof SourceReadPlan sourceRead && ownedTargets.contains(sourceRead.getSource())) {
                    return TreeWalk.CONTINUE;
                }
                if (node instanceof DomainReadPlan domainRead && ownedTargets.contains(domainRead.getProducer())) {
                    return TreeWalk.CONTINUE;
                }
            }
            return TreeWalk.STOP;
        }
        return switch (node) {
            case ScanPlan scan -> (scan.getTableToken().isLiveView() || scan.isUpdate())
                    ? TreeWalk.STOP : TreeWalk.CONTINUE;
            case FilterPlan filter -> (filter.getLimitCount() != null || isUnsafeExpr(filter.getPredicate()))
                    ? TreeWalk.STOP : TreeWalk.CONTINUE;
            case ProjectPlan project -> {
                if (isCountLimitMode && project.hasTimestampDeclaration()) {
                    yield TreeWalk.STOP;
                }
                final ObjList<BoundExpression> exprs = project.getExpressions();
                for (int i = 0, n = exprs.size(); i < n; i++) {
                    if (isUnsafeExpr(exprs.getQuick(i))) {
                        yield TreeWalk.STOP;
                    }
                }
                yield TreeWalk.CONTINUE;
            }
            case SortPlan sort -> (!sort.hasEncodableKeys()
                    || isCountLimitMode && (sort.hasNullPlacement() || sort.isMarkoutHorizon()))
                    ? TreeWalk.STOP : TreeWalk.CONTINUE;
            case DistinctPlan _ -> TreeWalk.CONTINUE;
            case LimitPlan limit -> (isCountLimitMode
                    || isUnsafeExpr(limit.getLo())
                    || isUnsafeExpr(limit.getHi()))
                    ? TreeWalk.STOP : TreeWalk.CONTINUE;
            case AggregatePlan agg -> {
                if (isCountLimitMode) {
                    yield TreeWalk.STOP;
                }
                final ObjList<BoundExpression> keys = agg.getGroupingExpressions();
                for (int i = 0, n = keys.size(); i < n; i++) {
                    if (isUnsafeExpr(keys.getQuick(i))) {
                        yield TreeWalk.STOP;
                    }
                }
                final ObjList<FunctionExpression> aggs = agg.getAggregates();
                for (int i = 0, n = aggs.size(); i < n; i++) {
                    final FunctionExpression call = aggs.getQuick(i);
                    if (isUnsafeExpr(call) || BatchAggregateCompiler.canFinishFail(call, agg.getChild())) {
                        yield TreeWalk.STOP;
                    }
                }
                yield TreeWalk.CONTINUE;
            }
            case JoinPlan join -> {
                if (isCountLimitMode && AggregateInputOrder.hasTemporalStep(join)) {
                    yield TreeWalk.STOP;
                }
                final ObjList<BoundExpression> filterConjuncts = join.getFilterConjuncts();
                for (int i = 0, n = filterConjuncts.size(); i < n; i++) {
                    if (isUnsafeExpr(filterConjuncts.getQuick(i))) {
                        yield TreeWalk.STOP;
                    }
                }
                final ObjList<JoinInput> inputs = join.getInputs();
                for (int i = 0, n = inputs.size(); i < n; i++) {
                    final JoinInput step = inputs.getQuick(i);
                    if (step.getUnnest() != null
                            || isUnsafeExpr(step.getOnResidual())
                            || isUnsafeExpr(step.getPostJoinFilter())
                            || isUnsafeExpr(step.getKeyFilter())) {
                        yield TreeWalk.STOP;
                    }
                }
                yield TreeWalk.CONTINUE;
            }
            case FunctionSourcePlan source when functionSources != null ->
                    isSafeDroppableFunctionSource(source, functionSources) ? TreeWalk.CONTINUE : TreeWalk.STOP;
            // Conservatively reject FunctionSourcePlan (for non-lifted drops), WindowPlan, SampleByPlan, FillPlan,
            // LatestByPlan, HorizonJoinPlan, WindowJoinPlan, SetOperationPlan, GuardedReadPlan, and any future operator.
            default -> TreeWalk.STOP;
        };
    }

    private static boolean isSafeDroppableFunctionSource(FunctionSourcePlan source, TableFunctionSources functionSources) {
        if (source.getNonDeterministicFact() != null || source.hasExternalDataSource()) {
            return false;
        }
        if (functionSources.isShow(source)) {
            return true;
        }
        final FunctionExpression call = functionSources.getCall(source);
        if (call == null
                || call.isVolatile()
                || call.getOverload().getFactory().isNonDeterministic()
                || (call.getOverload().getFactory().getExecutionRequirements() & ~DROPPABLE_LIFTED_SOURCE_REQUIREMENTS) != 0
                || SqlExecutionRequirements.isObservedCall(call)
                || call.getOverload().getFactory().isFallible(call.getArguments())
                || !Fallibility.areArgumentsInfallible(call)
                || (call.getOverload().getFactory() instanceof LongSequenceFunctionFactory && call.getArgumentCount() > 1)) {
            return false;
        }
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            final BoundExpression arg = call.argumentAt(i);
            if (arg instanceof CursorExpression cursor) {
                if (cursor.getDataType() != ColumnType.CURSOR
                        || cursor.getPlan() == null
                        || !isSafeDroppableLiftedScalarSubtree(cursor.getPlan(), functionSources, null)) {
                    return false;
                }
            } else if ((!(arg instanceof ConstantExpression) && !(arg instanceof TypeExpression)) || isUnsafeExpr(arg)) {
                return false;
            }
        }
        return true;
    }
}
