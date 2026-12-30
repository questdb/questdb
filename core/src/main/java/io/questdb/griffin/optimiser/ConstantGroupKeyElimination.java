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
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.batch.expr.HostFunctionFactory;
import io.questdb.griffin.engine.functions.RecordFreeFunctionFactory;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.PlanRewriter;
import io.questdb.griffin.plan.logical.PlanVisitor;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ReadPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.TypeExpression;
import io.questdb.std.IntList;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.Trimmable;
import org.jetbrains.annotations.Nullable;

/**
 * Eliminates provably constant grouping keys from {@link AggregatePlan} nodes in batch mode so
 * hash grouping hashes fewer keys (and unlocks single-key fast paths) while preserving exact SQL
 * semantics and output schemas.
 * <p>
 * When at least one non-constant grouping key remains, the pass removes every constant key and
 * projects its constant value directly above the aggregate under the original column ID and
 * attributes. When every grouping key is constant, the pass retains one cheapest constant key so
 * empty-table semantics ({@code 0} rows rather than {@code 1} row) remain preserved.
 * <p>
 * Strictly gated on {@link OptimiserContext#isBatch()}; LEGACY plans remain untouched. Skips
 * {@code GROUPING SETS}/{@code ROLLUP}/{@code CUBE}, {@code SAMPLE BY}, decorrelation domains,
 * fused horizon aggregates, and shared read targets.
 */
final class ConstantGroupKeyElimination implements OptimiserPass {
    private static final int KIND_BIND_CONSTANT = 2;
    private static final int KIND_CONSTANT = 1;
    private static final int KIND_NOT_CONSTANT = 0;

    private final PlanVisitor collectSharedTargets = this::collectSharedTarget;
    private final OptimiserContext context;
    private final PlanNodePools planNodes;
    private final ObjList<BoundExpression> resolvedConstants = new ObjList<>();
    private final IntList retainedIndexes = new IntList();
    private final PlanRewriter rewriter = this::rewrite;
    private final ObjHashSet<LogicalPlan> sharedTargets = new ObjHashSet<>();

    ConstantGroupKeyElimination(OptimiserContext context, PlanNodePools planNodes) {
        this.context = context;
        this.planNodes = planNodes;
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan) throws SqlException {
        if (!context.isBatch()) {
            return plan;
        }
        sharedTargets.clear();
        resolvedConstants.clear();
        retainedIndexes.clear();
        try {
            if (context.hasSharedSources()) {
                plan.walkTopDown(collectSharedTargets);
            }
            return plan.rewriteBottomUp(rewriter);
        } finally {
            sharedTargets.clear();
            resolvedConstants.clear();
            retainedIndexes.clear();
        }
    }

    @Override
    public void clear() {
        sharedTargets.clear();
        resolvedConstants.clearAndTrim(Trimmable.MAX_RETAINED_CAPACITY);
        retainedIndexes.clearAndTrim(Trimmable.MAX_RETAINED_CAPACITY);
    }

    @Override
    public String getName() {
        return "constant group key elimination";
    }

    private static int cheapestKeyCost(int dataType) {
        if (ColumnType.isSymbol(dataType)) {
            return Integer.MAX_VALUE;
        }
        final int size = ColumnType.sizeOf(dataType);
        if (size > 0 && size <= 8) {
            return size;
        }
        if (size > 0) {
            return 16 + size;
        }
        return Integer.MAX_VALUE;
    }

    /**
     * Reports whether {@code expression} evaluates to the same value for every row of an execution
     * without side effects, fallibility, volatility, clock/session dependency, or column reads.
     */
    private static boolean isProvablyConstant(@Nullable BoundExpression expression) {
        return provableConstantKind(expression) != KIND_NOT_CONSTANT;
    }

    /**
     * Classifies {@code expression} in O(N) over its AST: {@link #KIND_CONSTANT} for compile-time
     * deterministic infallible constants, {@link #KIND_BIND_CONSTANT} when fixed per execution via
     * non-dynamic bind variables, or {@link #KIND_NOT_CONSTANT} otherwise.
     */
    private static int provableConstantKind(@Nullable BoundExpression expression) {
        if (expression == null
                || expression.getDataType() == ColumnType.UNDEFINED
                || expression.hasFoldedSubqueries()) {
            return KIND_NOT_CONSTANT;
        }
        return switch (expression) {
            case ConstantExpression constant ->
                    constant.getAdministrativeFact() == null ? KIND_CONSTANT : KIND_NOT_CONSTANT;
            case BindVariableExpression bind ->
                    !bind.isDynamicType() ? KIND_BIND_CONSTANT : KIND_NOT_CONSTANT;
            case FunctionExpression call -> {
                final FunctionFactoryDescriptor overload = call.getOverload();
                final FunctionFactory factory = overload.getFactory();
                final FunctionFactory impl = overload.getImplementation();
                final int flags = call.getFunctionFlags();
                if (call.isAggregate()
                        || call.isWindow()
                        || !call.isConstantOrRuntimeConstant()
                        || call.getAdministrativeFact() != null
                        || SqlExecutionRequirements.isObservedCall(call)
                        || factory.isNonDeterministic()
                        || factory.getExecutionRequirements() != SqlExecutionRequirements.NONE
                        || (flags & (BoundExpression.RANDOM | BoundExpression.SCALAR_SUBQUERY)) != 0
                        || (flags & BoundExpression.STABLE_WITHIN_EXECUTION) == 0
                        || overload.getScalarLowering() == null
                        || impl instanceof HostFunctionFactory
                        || impl instanceof RecordFreeFunctionFactory) {
                    yield KIND_NOT_CONSTANT;
                }
                final int argCount = call.getArgumentCount();
                // Reject 0-argument calls (such as now(), today(), current_user(), etc.)
                // unless explicitly marked compile-time CONSTANT.
                if (argCount == 0 && (flags & BoundExpression.CONSTANT) == 0) {
                    yield KIND_NOT_CONSTANT;
                }
                if (CommonSubexpressionElimination.isContextSensitive(call)
                        || CommonSubexpressionElimination.isCallLocallyFallible(call)) {
                    yield KIND_NOT_CONSTANT;
                }
                boolean hasBindArg = false;
                for (int i = 0; i < argCount; i++) {
                    final BoundExpression arg = call.argumentAt(i);
                    if (arg instanceof TypeExpression) {
                        continue;
                    }
                    final int argKind = provableConstantKind(arg);
                    if (argKind == KIND_NOT_CONSTANT) {
                        yield KIND_NOT_CONSTANT;
                    }
                    if (argKind == KIND_BIND_CONSTANT) {
                        hasBindArg = true;
                    }
                }
                // BindVariableExpression sets NON_DETERMINISTIC via BIND_VARIABLE_FLAGS and propagates
                // it through pure calls such as upper($1). Any call without bind variable arguments
                // must never carry NON_DETERMINISTIC.
                if (!hasBindArg && (flags & BoundExpression.NON_DETERMINISTIC) != 0) {
                    yield KIND_NOT_CONSTANT;
                }
                yield hasBindArg ? KIND_BIND_CONSTANT : KIND_CONSTANT;
            }
            default -> KIND_NOT_CONSTANT;
        };
    }

    private TreeWalk collectSharedTarget(LogicalPlan node) {
        if (node instanceof ReadPlan read) {
            final LogicalPlan target = read.getTarget();
            if (target != null) {
                sharedTargets.add(target);
            }
        }
        return TreeWalk.CONTINUE;
    }

    /**
     * Resolves {@code key} to a provably constant expression usable directly in a projection above
     * {@code agg}, or returns {@code null} when {@code key} is not provably constant. Copies
     * expressions traced from child projections so no expression node is shared across plans.
     */
    private @Nullable BoundExpression resolveConstantKey(BoundExpression key, LogicalPlan aggChild) {
        if (isProvablyConstant(key)) {
            return key;
        }
        if (!(key instanceof ColumnExpression col) || col.isCast()) {
            return null;
        }
        int colId = col.getColumnId();
        final int expectedType = key.getDataType();
        LogicalPlan cur = aggChild;
        while (cur != null) {
            switch (cur) {
                case FilterPlan _, SortPlan _, LimitPlan _ -> cur = cur.inputAt(0);
                case ProjectPlan project -> {
                    if (project.hasUpdateConversions()) {
                        return null;
                    }
                    final OutputSchema projOut = project.getOutput();
                    int idx = projOut.getColumnIndexById(colId);
                    if (idx < 0) {
                        return null;
                    }
                    final OutputSchema childOut = project.getChild().getOutput();
                    BoundExpression expr = project.getExpressions().getQuick(idx);
                    while (expr instanceof ColumnExpression innerCol
                            && !innerCol.isCast()
                            && innerCol.getDataType() == expectedType) {
                        // Mirror PlanVerifier.column() & BatchOperatorLowering: child columns take
                        // precedence over earlier output aliases with the same column ID.
                        if (childOut.getColumnIndexById(innerCol.getColumnId()) >= 0) {
                            break;
                        }
                        final int aliasIdx = projOut.getColumnIndexById(innerCol.getColumnId());
                        if (aliasIdx >= 0 && aliasIdx < idx) {
                            idx = aliasIdx;
                            expr = project.getExpressions().getQuick(idx);
                            continue;
                        }
                        return null;
                    }
                    if (expr instanceof ColumnExpression innerCol
                            && !innerCol.isCast()
                            && innerCol.getDataType() == expectedType) {
                        assert childOut.getColumnIndexById(innerCol.getColumnId()) >= 0;
                        colId = innerCol.getColumnId();
                        cur = project.getChild();
                    } else if (expr.getDataType() == expectedType && isProvablyConstant(expr)) {
                        return context.getRewriter().copy(expr);
                    } else {
                        return null;
                    }
                }
                default -> {
                    return null;
                }
            }
        }
        return null;
    }

    private LogicalPlan rewrite(LogicalPlan plan) {
        if (!(plan instanceof AggregatePlan agg)) {
            return plan;
        }
        final ObjList<BoundExpression> keys = agg.getGroupingExpressions();
        final int keyCount = keys.size();
        if (keyCount < 2
                || agg.hasGroupingSets()
                || agg.getReaderCount() > 0
                || agg.isSharedProducer()
                || agg.isMaterialized()
                || agg.getBucketKeyIndex() >= 0
                || agg.getTimestampColumnId() >= 0
                || agg.getChild() instanceof HorizonJoinPlan
                || sharedTargets.contains(agg)) {
            return plan;
        }

        final OutputSchema aggOut = agg.getOutput();
        final int tsIdx = aggOut.getTimestampIndex();
        final LogicalPlan child = agg.getChild();

        resolvedConstants.clear();
        int constantCount = 0;
        for (int i = 0; i < keyCount; i++) {
            final BoundExpression resolved = i == tsIdx ? null : resolveConstantKey(keys.getQuick(i), child);
            resolvedConstants.add(resolved);
            if (resolved != null) {
                constantCount++;
            }
        }
        if (constantCount == 0) {
            resolvedConstants.clear();
            return plan;
        }

        // Preserve empty-table semantics: GROUP BY over an empty table returns 0 rows, whereas
        // an ungrouped aggregate returns 1 row. When all keys are constant, keep one cheapest key.
        if (constantCount == keyCount) {
            int bestCost = Integer.MAX_VALUE;
            int keptConstantIndex = 0;
            for (int i = 0; i < keyCount; i++) {
                final int cost = cheapestKeyCost(aggOut.getColumnType(i));
                if (cost < bestCost) {
                    bestCost = cost;
                    keptConstantIndex = i;
                }
            }
            final BoundExpression keptResolved = resolvedConstants.getQuick(keptConstantIndex);
            // If the retained constant key was a column reference to a child constant projection,
            // inline the constant directly into the aggregate so ColumnPruning can drop the column.
            if (keptResolved != keys.getQuick(keptConstantIndex)) {
                keys.setQuick(keptConstantIndex, keptResolved);
                aggOut.setSymbolTableStatic(keptConstantIndex, false);
            }
            resolvedConstants.setQuick(keptConstantIndex, null);
            constantCount--;
        }
        assert constantCount > 0;

        final ProjectPlan project = planNodes.projects.next().of(agg, agg.getPosition());
        final OutputSchema projOut = project.getOutput();
        final ObjList<BoundExpression> projExprs = project.getExpressions();
        final int totalCols = aggOut.getColumnCount();
        for (int i = 0; i < totalCols; i++) {
            projOut.addColumnFrom(aggOut, i);
            final BoundExpression eliminated = i < keyCount ? resolvedConstants.getQuick(i) : null;
            if (eliminated != null) {
                projExprs.add(eliminated);
                projOut.setSymbolTableStatic(i, false);
            } else {
                projExprs.add(context.columnAt(aggOut, i, agg.getPosition()));
            }
        }
        projOut.setTimestampIndex(tsIdx);

        if (resolvedConstants.getQuick(0) != null) {
            agg.setConstantLeadingGroupBy(true);
        }
        retainedIndexes.clear();
        int write = 0;
        for (int i = 0; i < keyCount; i++) {
            if (resolvedConstants.getQuick(i) == null) {
                if (write != i) {
                    keys.setQuick(write, keys.getQuick(i));
                }
                retainedIndexes.add(i);
                write++;
            }
        }
        keys.set(write, keyCount, null);
        keys.setPos(write);
        for (int i = keyCount; i < totalCols; i++) {
            retainedIndexes.add(i);
        }
        aggOut.retain(retainedIndexes);
        retainedIndexes.clear();
        agg.clearReadOutputColumns();
        resolvedConstants.clear();
        return project;
    }
}
