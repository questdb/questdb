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
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.engine.functions.bool.BetweenTimestampFunctionFactory;
import io.questdb.griffin.engine.functions.bool.GuardedFilterFunctionFactory;
import io.questdb.griffin.engine.functions.conditional.CoalesceFunctionFactory;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.Fallibility;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.griffin.plan.logical.PlanRewriter;
import io.questdb.griffin.plan.logical.TypeExpression;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;

/**
 * Filters an input of a join by the conjuncts over the joined rows that read that input alone and that
 * {@link FilterPushdown} left above the join, because a step of the join NULL-extends the input. Dropping such a row of
 * the input early may turn rows joined with it into NULL-extended ones, which the conjuncts drop too when one of them is
 * false on the NULL row. Where that holds in every execution, see {@link NullRowEvaluator#isNullRejecting}, the pushdown
 * has reduced the outer join and moved the conjuncts. What is left turns on a bind variable or a runtime constant, as
 * {@code column = $1} does, which NULL equals when {@code $1} is NULL: the conjuncts stay above the join, and the input
 * takes a copy of them that applies only in the executions in which they reject the NULL row, see
 * {@link GuardedFilterFunctionFactory}. So do the rows of each step but the last that NULL-extends the input: a later
 * step joins every row it NULL-extended with every NULL key of its own input, as NULL equals NULL, for the conjuncts to
 * drop.
 * <p>
 * An input row may join no row, so a copy that fails on the row, or costs more than a comparison of column values, would
 * make the query fail or slow down for a row the conjuncts over the joined rows never read: the pass copies only
 * conjuncts that compare columns, arithmetic over them and values fixed for the execution, and whose conversions of
 * column values cannot fail, see {@link #classify}.
 */
final class NullExtendedFilterCopy implements OptimiserPass {
    /**
     * The conjunct is not copied: it may fail on a row, its cost is unknown, or it may take another value when it is
     * evaluated again.
     */
    private static final int NOT_COPIED = 0;
    /**
     * The conjunct may fail, on a value fixed for the execution, whichever row it reads, as {@code column > $1} does
     * when {@code $1} is text that spells no number.
     */
    private static final int FAILS_PER_EXECUTION = 1;
    /**
     * The conjunct does not fail.
     */
    private static final int INFALLIBLE = 2;
    private static final int MIXED_SOURCES = -2;
    private static final int NO_SOURCE = -1;
    private final ObjList<BoundExpression> conjuncts = new ObjList<>();
    private final OptimiserContext context;
    private final FilterPushdown filterPushdown;
    private final ObjectPool<FilterPlan> filters;
    private final NullRowEvaluator nullRowEvaluator;
    private final IntList sources = new IntList();
    private final PlanRewriter inputCopies = this::copyFilters;

    NullExtendedFilterCopy(OptimiserContext context, FilterPushdown filterPushdown, NullRowEvaluator nullRowEvaluator, ObjectPool<FilterPlan> filters) {
        this.context = context;
        this.filterPushdown = filterPushdown;
        this.nullRowEvaluator = nullRowEvaluator;
        this.filters = filters;
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan) throws SqlException {
        return copyFilters(plan);
    }

    @Override
    public void clear() {
        conjuncts.clear();
        sources.clear();
    }

    @Override
    public String getName() {
        return "NULL-extended filter copy";
    }

    /**
     * Whether the copy of the conjunct may fail, and whether it is worth its cost, see {@link #INFALLIBLE},
     * {@link #FAILS_PER_EXECUTION} and {@link #NOT_COPIED}. A connective evaluates its second argument only for some
     * rows, so the guard, which evaluates the conjunct on one row, proves nothing of a failure under it.
     */
    private static int classify(BoundExpression expression) {
        return switch (expression) {
            case ColumnExpression column ->
                    NullRowEvaluator.isNullRepresentable(column.getDataType()) ? INFALLIBLE : NOT_COPIED;
            case BindVariableExpression _, ConstantExpression _, TypeExpression _ -> INFALLIBLE;
            case FunctionExpression call -> classifyCall(call);
            default -> NOT_COPIED;
        };
    }

    private static int classifyCall(FunctionExpression call) {
        if (!LogicalPlans.isStableWithinExecution(call)) {
            return NOT_COPIED;
        }
        if (GuardedFilterFunctionFactory.isGuardedFilter(call)) {
            // the guard has evaluated what may fail in the filter
            return classify(GuardedFilterFunctionFactory.filterOf(call)) == NOT_COPIED ? NOT_COPIED : INFALLIBLE;
        }
        final boolean isConnective = call.isAnd() || call.isOr() || call.isNot();
        final boolean isCheap = isConnective || call.getComparisonOperator() != null || call.isMembershipTest() || call.isCast()
                || call.getOverload().getFactory() instanceof CoalesceFunctionFactory
                || call.getOverload().getFactory() instanceof BetweenTimestampFunctionFactory;
        int result = isCheap || isFixedSizeArithmetic(call) ? INFALLIBLE : NOT_COPIED;
        if (result == INFALLIBLE && call.getOverload().getFactory().isFallible(call.getArguments())) {
            result = LogicalPlans.readsColumn(call) ? NOT_COPIED : FAILS_PER_EXECUTION;
        }
        for (int i = 0, n = call.getArgumentCount(); i < n && result != NOT_COPIED; i++) {
            final BoundExpression argument = call.argumentAt(i);
            int argumentResult = classify(argument);
            if (argumentResult == INFALLIBLE && !Fallibility.isArgumentInfallible(call, i)) {
                argumentResult = LogicalPlans.readsColumn(argument) ? NOT_COPIED : FAILS_PER_EXECUTION;
            }
            if (argumentResult == FAILS_PER_EXECUTION && isConnective && !call.isNot()) {
                argumentResult = NOT_COPIED;
            }
            result = Math.min(result, argumentResult);
        }
        return result;
    }

    /**
     * Whether the call computes a value of a fixed size from column values of fixed sizes, as arithmetic does, or from
     * no column at all. The cost of a call over text, a binary or an array, as md5() is, grows with the value, and a
     * call that builds such a value needs a buffer for it in every copy.
     */
    private static boolean isFixedSizeArithmetic(FunctionExpression call) {
        if (ColumnType.isVarSize(call.getDataType())) {
            return false;
        }
        if (!LogicalPlans.readsColumn(call)) {
            return true;
        }
        if (!call.isNullPropagating() || ColumnType.isDecimal(call.getDataType())) {
            return false;
        }
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            if (ColumnType.isVarSize(call.argumentAt(i).getDataType())) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether a filter after the step at {@code lastPosition} of the input of the step at {@code position} stays above
     * the join because a step up to there NULL-extends the input, and an earlier copy of it drops only rows the filter
     * drops too when the filter rejects the NULL row, see {@link LogicalPlans#canPushJoinFilterPast}.
     */
    private static boolean isGuardable(ObjList<JoinInput> steps, int position, int lastPosition) {
        final JoinInput step = steps.getQuick(position);
        return step.getInput() != null && (position == 0 || step.getJoinType().isRelational())
                && !LogicalPlans.canPushJoinFilter(steps, position, lastPosition)
                && LogicalPlans.canPushJoinFilterPast(steps, position, lastPosition, true);
    }

    /**
     * The ordinal of the only input of the join the expression reads, {@code source} when it reads no column, or
     * {@link #MIXED_SOURCES}; {@code source} is what the expressions before it read.
     */
    private static int source(BoundExpression expression, JoinPlan join, int source) {
        if (expression instanceof ColumnExpression column) {
            final int read = LogicalPlans.joinColumnSource(join, column.getColumnId());
            return read >= 0 && (source == NO_SOURCE || source == read) ? read : MIXED_SOURCES;
        }
        if (expression instanceof FunctionExpression call) {
            for (int i = 0, n = call.getArgumentCount(); i < n && source != MIXED_SOURCES; i++) {
                source = source(call.argumentAt(i), join, source);
            }
        }
        return source;
    }

    /**
     * The conjunction of {@code copy} with a copy of each conjunct of {@code predicate} in turn, so that a copy over the
     * filters of several guarded filters chains their conjuncts as one.
     */
    private BoundExpression combineCopies(BoundExpression copy, BoundExpression predicate) throws SqlException {
        if (predicate instanceof FunctionExpression call && call.isAnd()) {
            BoundExpression combined = copy;
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                combined = combineCopies(combined, call.argumentAt(i));
            }
            return combined;
        }
        final BoundExpression conjunctCopy = context.getRewriter().copy(predicate);
        return context.getRewriter().combineConjunction(copy, conjunctCopy, conjunctCopy.getPosition());
    }

    /**
     * Copies the filters over the joined rows of every join of the plan into the inputs of the join, from the top, so
     * that a copy that reaches another join in its turn reaches the inputs of that join.
     */
    private LogicalPlan copyFilters(LogicalPlan plan) throws SqlException {
        if (plan instanceof FilterPlan filter && filter.getChild() instanceof JoinPlan join) {
            // before the filter over the join, whose copies the steps take
            copyStepFilters(join);
            copyJoinFilter(join, filter.getPredicate(), join.getOrderedInputs().size() - 1, true);
            join.rewriteInputs(inputCopies);
            return plan;
        }
        if (plan instanceof JoinPlan join) {
            copyStepFilters(join);
        }
        plan.rewriteInputs(inputCopies);
        return plan;
    }

    /**
     * Copies the conjuncts of the filter after the step at {@code lastPosition} that the pass copies, see
     * {@link #classify}, into the one input each reads and after the steps that NULL-extend the input before
     * {@code lastPosition}, when a step up to there NULL-extends the input.
     */
    private void copyJoinFilter(JoinPlan join, BoundExpression filter, int lastPosition, boolean isOuterFilter) throws SqlException {
        if (filter == null) {
            return;
        }
        final ObjList<JoinInput> inputs = join.getInputs();
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        try {
            LogicalPlans.collectConjuncts(filter, conjuncts);
            boolean isObservedKept = false;
            int walSource = NO_SOURCE;
            for (int i = 0, n = conjuncts.size(); i < n; i++) {
                final BoundExpression conjunct = conjuncts.getQuick(i);
                final boolean hasObservedCall = SqlExecutionRequirements.hasObservedCall(conjunct);
                if (context.isBatch() && hasObservedCall) {
                    isObservedKept = true;
                }
                // a copy evaluates for more rows than the conjunct, and once for the NULL row: others count calls, not waits
                final boolean isCopied = !isObservedKept && classify(conjunct) != NOT_COPIED && !hasObservedCall;
                int conjunctSource = isCopied ? source(conjunct, join, NO_SOURCE) : NO_SOURCE;
                if (conjunctSource >= 0 && context.isBatch() && walSource >= 0 && conjunctSource != walSource) {
                    conjunctSource = NO_SOURCE;
                }
                if (conjunctSource >= 0) {
                    final int position = steps.indexOf(inputs.getQuick(conjunctSource));
                    if (!isGuardable(steps, position, lastPosition) || hasObservedStepBetween(steps, position, lastPosition, isOuterFilter)) {
                        conjunctSource = NO_SOURCE;
                    }
                }
                sources.add(conjunctSource);
                if (context.isBatch() && SqlExecutionRequirements.requiresLiveWalProgress(conjunct)) {
                    if (conjunctSource < 0) {
                        isObservedKept = true;
                    } else if (walSource < 0) {
                        walSource = conjunctSource;
                    }
                }
            }
            for (int i = 0, n = conjuncts.size(); i < n; i++) {
                final int source = sources.getQuick(i);
                if (source < 0) {
                    continue;
                }
                final JoinInput step = inputs.getQuick(source);
                final int position = steps.indexOf(step);
                final BoundExpression copy = guardedCopy(i);
                final boolean isApplied = copy != null && !context.getRewriter().isDeepened(filter, copy);
                if (isApplied) {
                    filterNullExtendedRows(steps, position, lastPosition, copy);
                    step.setInput(filterPushdown.pushIntoInput(filters.next().of(step.getInput(), copy, copy.getPosition())));
                }
                boolean hasUncopiedWalWait = false;
                for (int j = i; j < n; j++) {
                    if (sources.getQuick(j) == source) {
                        sources.setQuick(j, NO_SOURCE);
                        if (!isApplied && context.isBatch() && !hasUncopiedWalWait
                                && SqlExecutionRequirements.requiresLiveWalProgress(conjuncts.getQuick(j))) {
                            hasUncopiedWalWait = true;
                        }
                    }
                }
                if (hasUncopiedWalWait) {
                    break;
                }
            }
        } finally {
            conjuncts.clear();
            sources.clear();
        }
    }

    /**
     * Copies the filters of the steps of the join, in their order, so that no step filter takes a copy before the pass
     * has copied it.
     */
    private void copyStepFilters(JoinPlan join) throws SqlException {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        for (int i = 1, n = steps.size(); i < n; i++) {
            copyJoinFilter(join, steps.getQuick(i).getPostJoinFilter(), i, false);
        }
    }

    /**
     * Filters the rows of each step before {@code lastPosition} that NULL-extends the input of the step at
     * {@code position} by the copy of the conjuncts that read the input.
     */
    private void filterNullExtendedRows(ObjList<JoinInput> steps, int position, int lastPosition, BoundExpression copy) throws SqlException {
        final BoundExpressionRewriter rewriter = context.getRewriter();
        for (int i = Math.max(position, 1); i < lastPosition; i++) {
            final JoinInput step = steps.getQuick(i);
            if (i == position ? step.getJoinType().isSlaveNulling() : step.getJoinType().isMasterNulling()) {
                step.setPostJoinFilter(rewriter.combineConjunction(step.getPostJoinFilter(), rewriter.copy(copy), copy.getPosition()));
            }
        }
    }

    private boolean hasObservedStepBetween(ObjList<JoinInput> steps, int position, int lastPosition, boolean isOuterFilter) {
        if (!context.isBatch()) {
            return false;
        }
        for (int k = Math.max(position, 1); k <= lastPosition; k++) {
            final JoinInput step = steps.getQuick(k);
            if (step.getOnResidual() != null && SqlExecutionRequirements.isObserved(step.getOnResidual())) {
                return true;
            }
            if ((isOuterFilter || k < lastPosition) && step.getPostJoinFilter() != null && SqlExecutionRequirements.isObserved(step.getPostJoinFilter())) {
                return true;
            }
        }
        return false;
    }

    /**
     * The conjuncts from the one at {@code first} on that read the same input, in their order, as one filter guarded by
     * the value all of them have together on the NULL row; null when no execution may make that value false. Conjuncts
     * a pass over an outer join has guarded by that value already keep it, as the guard of one filter over theirs. One
     * guard serves all the conjuncts, so the copy grows with them alone.
     */
    private BoundExpression guardedCopy(int first) throws SqlException {
        final BoundExpressionRewriter rewriter = context.getRewriter();
        final int source = sources.getQuick(first);
        BoundExpression guard = sharedGuard(first);
        final boolean isGuarded = guard != null;
        if (!isGuarded) {
            guard = guard(first, false);
            if (guard == null) {
                return null;
            }
        }
        BoundExpression copy = null;
        for (int i = first, n = conjuncts.size(); i < n; i++) {
            if (sources.getQuick(i) == source) {
                copy = combineCopies(copy, isGuarded
                        ? GuardedFilterFunctionFactory.filterOf((FunctionExpression) conjuncts.getQuick(i)) : conjuncts.getQuick(i));
            }
        }
        if (isGuarded) {
            return rewriter.newGuardedFilter(rewriter.copy(guard), copy);
        }
        return guard instanceof ConstantExpression ? copy : rewriter.newGuardedFilter(guard, copy);
    }

    /**
     * The value on the NULL row of the conjuncts from the one at {@code first} on that read the same input, of the
     * filters they guard when {@code isUnguarded}; null when no conjunct may be false there. It evaluates every conjunct
     * that may fail, so a copy of them applies only in an execution that fails none of them, and the others where none
     * of those is false. Null too when the guard is true or fails in every execution, see
     * {@link OptimiserContext#evaluatePredicate}.
     */
    private BoundExpression guard(int first, boolean isUnguarded) throws SqlException {
        final BoundExpressionRewriter rewriter = context.getRewriter();
        final int source = sources.getQuick(first);
        BoundExpression fallible = null;
        BoundExpression infallible = null;
        for (int i = first, n = conjuncts.size(); i < n; i++) {
            if (sources.getQuick(i) != source) {
                continue;
            }
            final BoundExpression conjunct = isUnguarded
                    ? GuardedFilterFunctionFactory.filterOf((FunctionExpression) conjuncts.getQuick(i)) : conjuncts.getQuick(i);
            if (nullRowEvaluator.nullRowValue(conjunct) == NullValue.TRUE) {
                continue;
            }
            final BoundExpression overNullRow = nullRowEvaluator.overNullRow(conjunct);
            if (overNullRow == null) {
                // the guard would fail in every execution
                return null;
            }
            if (classify(conjunct) == FAILS_PER_EXECUTION) {
                fallible = rewriter.newEagerConjunction(fallible, overNullRow);
            } else {
                infallible = rewriter.combineConjunction(infallible, overNullRow, conjunct.getPosition());
            }
        }
        // a constant over the conjuncts that cannot fail still leaves the others to evaluate
        final BoundExpression guard = fallible != null && infallible instanceof ConstantExpression constant
                ? constant.getBooleanValue() ? fallible : rewriter.newEagerConjunction(fallible, infallible)
                : rewriter.combineConjunction(fallible, infallible, conjuncts.getQuick(first).getPosition());
        if (guard == null) {
            return null;
        }
        final int value = context.evaluatePredicate(guard);
        return value == NullValue.TRUE || value == NullValue.MAY_FAIL ? null : guard;
    }

    /**
     * The guard of the conjuncts from the one at {@code first} on that read the same input when all of them are filters
     * guarded by the value those filters have together on the NULL row; null otherwise.
     */
    private BoundExpression sharedGuard(int first) throws SqlException {
        if (!GuardedFilterFunctionFactory.isGuardedFilter(conjuncts.getQuick(first))) {
            return null;
        }
        final BoundExpression guard = GuardedFilterFunctionFactory.guardOf((FunctionExpression) conjuncts.getQuick(first));
        for (int i = first + 1, n = conjuncts.size(); i < n; i++) {
            if (sources.getQuick(i) == sources.getQuick(first)
                    && (!GuardedFilterFunctionFactory.isGuardedFilter(conjuncts.getQuick(i))
                    || !LogicalPlans.isSameExpression(guard, GuardedFilterFunctionFactory.guardOf((FunctionExpression) conjuncts.getQuick(i))))) {
                return null;
            }
        }
        final BoundExpression unguarded = guard(first, true);
        return unguarded != null && LogicalPlans.isSameExpression(guard, unguarded) ? guard : null;
    }
}
