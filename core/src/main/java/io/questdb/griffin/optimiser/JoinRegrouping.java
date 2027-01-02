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
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.BuildSide;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.Fallibility;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanVisitor;
import io.questdb.griffin.plan.logical.SourceReadPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.std.IntHashSet;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;
import org.jetbrains.annotations.Nullable;

/**
 * Joins a run of the ordered steps of a join on its own, and the join joins the result as one step. The conditions of
 * the run that read inputs before it become those of that step: they filter the same joined rows later, and an INNER
 * or CROSS step commutes with every LEFT, SEMI and ANTI step that reads none of its columns. Such a step of the run
 * must therefore read inputs of the run alone. A step of the run keyed on a column of an input before the run keys on
 * an equal column of the run instead where the keys say that there is one and {@link #nest} may imply it.
 */
final class JoinRegrouping implements Mutable {
    private final OptimiserContext context;
    /**
     * The columns that INNER keys of the steps before the run equate.
     */
    private final EqualColumns equalColumns = new EqualColumns();
    private final ObjectPool<FilterPlan> filters;
    private final IntHashSet groupColumnIds = new IntHashSet();
    private final ExpressionVisitor groupReads = expression ->
            expression instanceof ColumnExpression column && !groupColumnIds.contains(column.getColumnId()) ? TreeWalk.STOP : TreeWalk.CONTINUE;
    private final BoundExpressionRewriter.ConjunctTest isGroupConjunct = this::isGroupConjunct;
    private final ObjectPool<JoinInput> joinInputs;
    private final ObjectPool<JoinPlan> joins;
    /**
     * The keys of the run on columns before it, as the step that joins the run takes them over.
     */
    private final ObjList<JoinKey> outerKeys = new ObjList<>();
    private final BoundExpressionRewriter.ConjunctSplit split = new BoundExpressionRewriter.ConjunctSplit();
    private boolean isFilterObservedKept;
    private boolean isKeyImplied;
    private boolean isReadInGroup;
    private ObjList<JoinInput> ordered;
    private int runEnd;
    private int runStart;
    private final PlanVisitor closedReads = plan -> {
        if (plan instanceof SourceReadPlan read) {
            final int source = ordered.indexOf(read.getSource());
            if (source > -1 && (source >= runStart && source <= runEnd) != isReadInGroup) {
                return TreeWalk.STOP;
            }
        }
        return TreeWalk.CONTINUE;
    };

    JoinRegrouping(OptimiserContext context, ObjectPool<JoinPlan> joins, ObjectPool<JoinInput> joinInputs, ObjectPool<FilterPlan> filters) {
        this.context = context;
        this.joins = joins;
        this.joinInputs = joinInputs;
        this.filters = filters;
    }

    @Override
    public void clear() {
        equalColumns.clear();
        groupColumnIds.clear();
        isFilterObservedKept = false;
        ordered = null;
        outerKeys.clear();
        split.clear();
    }

    /**
     * Whether a step after the one at {@code end} reads the master NULL extension of a step up to that one, see
     * {@link LogicalPlans#masterNullingPosition}: it joins next to that step, so no run that ends at {@code end} can
     * join on its own.
     */
    static boolean isMasterNullExtensionRead(ObjList<JoinInput> ordered, int end) {
        for (int i = end + 1, n = ordered.size(); i < n; i++) {
            if (ordered.getQuick(i).getJoinType().isMasterNullExtensionRead() && LogicalPlans.masterNullingPosition(ordered, i) <= end) {
                return true;
            }
        }
        return false;
    }

    /**
     * Joins the ordered steps from {@code start} to {@code end} on their own and returns the step that joins the
     * result, or null, and leaves the join as it is, when a step of the run reads an input before the run in a way that
     * step cannot take over. {@code isKeyImplied}: two steps of the run whose keys equate their columns with the same
     * column before the run key on each other, which keeps fewer rows of the run.
     */
    @Nullable JoinInput nest(JoinPlan join, int start, int end, boolean isKeyImplied) throws SqlException {
        this.isKeyImplied = isKeyImplied;
        ordered = join.getOrderedInputs();
        runStart = start;
        runEnd = end;
        try {
            groupColumnIds.clear();
            for (int i = start; i <= end; i++) {
                final OutputSchema output = ordered.getQuick(i).getSourceOutput();
                for (int k = 0, n = output.getColumnCount(); k < n; k++) {
                    groupColumnIds.add(output.getColumnId(k));
                }
            }
            equateKeyColumns();
            return isNestable() ? nestRun(join) : null;
        } finally {
            clear();
        }
    }

    private int columnType(int columnId) {
        for (int i = 0; i <= runEnd; i++) {
            final OutputSchema output = ordered.getQuick(i).getSourceOutput();
            final int index = output.getColumnIndexById(columnId);
            if (index > -1) {
                return output.getColumnType(index);
            }
        }
        throw new IllegalStateException("join key is outside the inputs before its step");
    }

    /**
     * The key among {@link #outerKeys} whose slave column, of the run before {@code step}, equals the master column of
     * {@code key}, a key of the step on an input before the run, in every row that both keys match; null for none, and
     * where {@link #nest} implies no key.
     */
    private @Nullable JoinKey equalGroupKey(JoinInput step, JoinKey key) {
        if (!isKeyImplied) {
            return null;
        }
        final int slaveType = columnType(key.getSlaveColumnId());
        for (int i = 0, n = outerKeys.size(); i < n; i++) {
            final JoinKey outerKey = outerKeys.getQuick(i);
            if (equalColumns.isEqual(outerKey.getMasterColumnId(), key.getMasterColumnId()) && step.getSourceOutput().getColumnIndexById(outerKey.getSlaveColumnId()) < 0
                    && LogicalPlans.isKeyMatchType(columnType(key.getMasterColumnId()), columnType(outerKey.getSlaveColumnId()))
                    && LogicalPlans.isKeyMatchType(columnType(outerKey.getSlaveColumnId()), slaveType)) {
                return outerKey;
            }
        }
        return null;
    }

    private void equateKeyColumns() {
        for (int i = 1; i < runStart && isKeyImplied; i++) {
            final JoinInput step = ordered.getQuick(i);
            for (int k = 0, n = step.getJoinType() == JoinKind.INNER ? step.getKeys().size() : 0; k < n; k++) {
                final JoinKey key = step.getKeys().getQuick(k);
                if (LogicalPlans.isKeyMatchType(columnType(key.getMasterColumnId()), columnType(key.getSlaveColumnId()))) {
                    equalColumns.equate(key.getMasterColumnId(), key.getSlaveColumnId());
                }
            }
        }
    }

    /**
     * Whether the run can join on its own; collects the keys of its INNER steps that the step joining it takes over.
     */
    private boolean isNestable() {
        outerKeys.clear();
        if (runStart > 0 && ordered.getQuick(runStart).getJoinType().isBarrier()) {
            return false;
        }
        for (int i = runStart; i <= runEnd; i++) {
            final JoinInput step = ordered.getQuick(i);
            final JoinKind type = step.getJoinType();
            // the steps before a later one join as they are, whatever their kind
            if (step.isDependent() || runStart > 0 && (!type.isRelational() || i > runStart && type.isBarrier() && type != JoinKind.LEFT_OUTER && !type.isFiltering())) {
                return false;
            }
            final boolean isBarrier = i > runStart && type.isBarrier();
            if (isBarrier && step.getOnResidual() != null
                    && (!readsGroupOnly(step.getOnResidual()) || runStart > 0 && !isMovableIntoRun(step.getOnResidual()))) {
                return false;
            }
            if (runStart > 0 && i < runEnd) {
                final boolean hasLaterFiltering = hasLaterFilteringStep(i);
                if (step.getPostJoinFilter() != null && (isObservedOrUnstable(step.getPostJoinFilter())
                        || hasLaterFiltering && Fallibility.mayFailOnColumnValue(step.getPostJoinFilter()))
                        || !isBarrier && step.getOnResidual() != null && (isObservedOrUnstable(step.getOnResidual())
                        || hasLaterFiltering && Fallibility.mayFailOnColumnValue(step.getOnResidual()))) {
                    return false;
                }
            }
            for (int k = 0, n = step.getKeys().size(); k < n; k++) {
                final JoinKey key = step.getKeys().getQuick(k);
                if (!groupColumnIds.contains(key.getMasterColumnId()) && equalGroupKey(step, key) == null) {
                    if (isBarrier) {
                        return false;
                    }
                    outerKeys.add(key);
                }
            }
        }
        for (int i = 0, n = context.hasSharedSources() ? ordered.size() : 0; i < n; i++) {
            final LogicalPlan input = ordered.getQuick(i).getInput();
            isReadInGroup = i >= runStart && i <= runEnd;
            if (input != null && !input.walkTopDown(closedReads)) {
                return false;
            }
        }
        return !isMasterNullExtensionRead(ordered, runEnd);
    }

    private JoinInput nestRun(JoinPlan join) throws SqlException {
        BoundExpression filter = null;
        boolean isGroupByPlaced = true;
        isFilterObservedKept = false;
        for (int i = runStart; i <= runEnd; i++) {
            final JoinInput step = ordered.getQuick(i);
            isGroupByPlaced &= step.isGroupByPlaced();
            final boolean isInner = !step.getJoinType().isBarrier();
            for (int k = step.getKeys().size() - 1; k > -1; k--) {
                final JoinKey key = step.getKeys().getQuick(k);
                if (groupColumnIds.contains(key.getMasterColumnId())) {
                    continue;
                }
                final JoinKey equalKey = outerKeys.indexOf(key) > -1 ? null : equalGroupKey(step, key);
                final int slaveId = key.getSlaveColumnId();
                final CharSequence slaveName = key.getSlaveName();
                final int position = key.getPosition();
                step.removeKey(k);
                if (equalKey != null) {
                    step.addKey(equalKey.getSlaveColumnId(), slaveId, equalKey.getSlaveName(), slaveName, position);
                }
            }
            if (isInner && step.getOnResidual() != null) {
                context.getRewriter().splitConjuncts(step.getOnResidual(), isGroupConjunct, split);
                step.setOnResidual(split.getMatched());
                filter = context.getRewriter().combineConjunction(filter, split.getRemainder(), join.getPosition());
            }
            if (step.getPostJoinFilter() != null) {
                context.getRewriter().splitConjuncts(step.getPostJoinFilter(), isGroupConjunct, split);
                step.setPostJoinFilter(split.getMatched());
                filter = context.getRewriter().combineConjunction(filter, split.getRemainder(), join.getPosition());
            }
            if (isInner && !step.isKeyed()) {
                step.reduceJoinType(JoinKind.CROSS);
            }
        }
        JoinNesting.nest(context, joins, joinInputs, filters, join, runStart, runEnd);
        final JoinInput joined = ordered.getQuick(runStart);
        for (int i = 0, n = outerKeys.size(); i < n; i++) {
            final JoinKey key = outerKeys.getQuick(i);
            joined.addKey(key.getMasterColumnId(), key.getSlaveColumnId(), key.getMasterName(), key.getSlaveName(), key.getPosition());
        }
        joined.setPostJoinFilter(filter);
        if (runStart > 0) {
            joined.setHintedBuildSide(BuildSide.SLAVE);
        }
        final JoinPlan nested = (JoinPlan) joined.getInput();
        nested.setOrderHinted(join.isOrderHinted());
        context.getPlanHints().copyTarget(join, nested);
        if (isGroupByPlaced) {
            for (int i = 0, n = nested.getInputs().size(); i < n; i++) {
                nested.getInputs().getQuick(i).setGroupByPlaced(false);
            }
            joined.setGroupByPlaced(true);
        }
        return joined;
    }

    private boolean hasLaterFilteringStep(int index) {
        for (int j = index + 1; j <= runEnd; j++) {
            if (ordered.getQuick(j).getJoinType().isFiltering()) {
                return true;
            }
        }
        return false;
    }

    private boolean isGroupConjunct(BoundExpression conjunct) {
        if (runStart == 0) {
            return readsGroupOnly(conjunct);
        }
        final boolean isObserved = context.isBatch() && SqlExecutionRequirements.isObserved(conjunct);
        if (isFilterObservedKept || isObserved
                || !readsGroupOnly(conjunct)
                || !LogicalPlans.isStableWithinExecution(conjunct)
                || Fallibility.mayFailOnColumnValue(conjunct)) {
            isFilterObservedKept |= isObserved;
            return false;
        }
        return true;
    }

    private boolean isMovableIntoRun(BoundExpression expression) {
        return LogicalPlans.isStableWithinExecution(expression)
                && !Fallibility.mayFailOnColumnValue(expression)
                && !(context.isBatch() && SqlExecutionRequirements.isObserved(expression));
    }

    private boolean isObservedOrUnstable(BoundExpression expression) {
        return !LogicalPlans.isStableWithinExecution(expression)
                || context.isBatch() && SqlExecutionRequirements.isObserved(expression);
    }

    private boolean readsGroupOnly(BoundExpression expression) {
        return expression.walk(groupReads);
    }
}
