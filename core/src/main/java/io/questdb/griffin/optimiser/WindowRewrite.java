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

import io.questdb.griffin.CharacterStore;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlHints;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanHints;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.PlanRewriter;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.UniqueColumnNames;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.std.IntIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Follows the use_window hint: a window over the rows of the join itself computes the aggregates of a sub-query that the
 * join joins on its grouping columns, so the tables of the sub-query are read once. {@link WindowMatch}
 * tells whether the join allows this, and which of its steps join below the window; this pass then rewrites the join.
 * <p>
 * The steps below the window join on their own, under the keys and conditions that the match leaves them, and the
 * window over their rows takes the place of the sub-query. The other steps join the window, and the lifted conditions
 * filter the joined rows as soon as these have the columns.
 * <p>
 * The window reads fewer tables than the sub-query but may read more rows, those that only the join drops. Which of the
 * two is less work takes statistics to tell, so the hint alone asks for it.
 * <p>
 * Runs after filter pushdown, which leaves each condition where the first rows that it can judge appear, and before
 * {@link JoinShaping}, which shapes the joins that the rewrite leaves.
 */
final class WindowRewrite implements OptimiserPass {
    private final CharacterStore characterStore;
    /**
     * The conditions that apply after the window: those that the match lifts, and the keys that no step can have.
     */
    private final ObjList<BoundExpression> conditions = new ObjList<>();
    private final OptimiserContext context;
    private final ObjList<FunctionExpression> functions = new ObjList<>();
    private final BoundExpressionRewriter.ConjunctTest isRetained;
    /**
     * The columns that the keys of the steps below the window equate.
     */
    private final EqualColumns keyedColumns = new EqualColumns();
    private final WindowMatch match;
    /**
     * The conditions that another step below the window takes over.
     */
    private final ObjList<BoundExpression> movedConditions = new ObjList<>();
    private final OutputSchema output = new OutputSchema();
    /**
     * The columns that hold the grouping columns of the sub-query in the rows of the window.
     */
    private final IntList partitionIds = new IntList();
    private final PlanNodePools planNodes;
    private final IntList readIds = new IntList();
    private final ExpressionVisitor columnReads = expression -> {
        if (expression instanceof ColumnExpression column) {
            readIds.add(column.getColumnId());
        }
        return TreeWalk.CONTINUE;
    };
    private final JoinRegrouping regrouping;
    private final IntIntHashMap remap = new IntIntHashMap();
    /**
     * The columns of every step of the join.
     */
    private final OutputSchema scope = new OutputSchema();
    /**
     * The pairs of columns that the keys between the tables of the sub-query equate, in the rows of the window.
     */
    private final IntList tableKeys = new IntList();
    private final UniqueColumnNames takenNames;
    private boolean hasRewritten;
    private final PlanRewriter rewrites = this::rewrite;

    WindowRewrite(
            OptimiserContext context,
            PlanNodePools planNodes,
            JoinRegrouping regrouping,
            CharacterStore characterStore,
            UniqueColumnNames takenNames
    ) {
        this.context = context;
        this.planNodes = planNodes;
        this.regrouping = regrouping;
        this.characterStore = characterStore;
        this.takenNames = takenNames;
        this.match = new WindowMatch(context, planNodes);
        this.isRetained = conjunct -> !match.isMoved(conjunct);
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan) throws SqlException {
        if (!context.getPlanHints().isDeclared(SqlHints.USE_WINDOW_HINT)) {
            return plan;
        }
        try {
            LogicalPlan rewritten = plan;
            do {
                // the join below a window may hold another sub-query to compute as one
                hasRewritten = false;
                rewritten = rewritten.rewriteBottomUp(rewrites);
            } while (hasRewritten);
            return rewritten;
        } finally {
            clear();
        }
    }

    @Override
    public void clear() {
        conditions.clear();
        functions.clear();
        keyedColumns.clear();
        match.clear();
        movedConditions.clear();
        output.clear();
        partitionIds.clear();
        readIds.clear();
        remap.clear();
        scope.clear();
        tableKeys.clear();
    }

    @Override
    public String getName() {
        return "window rewrite";
    }

    private static @Nullable JoinInput hintedStep(JoinPlan join) {
        for (int i = 0, n = join.getOrderedInputs().size(); i < n; i++) {
            if (join.getOrderedInputs().getQuick(i).isWindowHinted()) {
                return join.getOrderedInputs().getQuick(i);
            }
        }
        return null;
    }

    /**
     * Has the step apply the condition to the rows that it joins.
     */
    private void addCondition(JoinInput step, BoundExpression condition) throws SqlException {
        step.setPostJoinFilter(context.getRewriter().combineConjunction(step.getPostJoinFilter(), condition, condition.getPosition()));
    }

    /**
     * Has the later of the steps of the two columns key on them. False when it cannot, as it keeps rows without a
     * match, or as one step has both columns, or as an aggregate of the sub-query computes one.
     */
    private boolean addKey(int columnId, int otherId, int position) throws SqlException {
        final int rank = match.rankOf(columnId);
        final int otherRank = match.rankOf(otherId);
        if (rank == otherRank || rank < 0 || otherRank < 0) {
            return false;
        }
        final JoinInput later = match.getOrder().getQuick(Math.max(rank, otherRank));
        if (later.getJoinType().isBarrier()) {
            return false;
        }
        addKey(later, rank < otherRank ? columnId : otherId, rank < otherRank ? otherId : columnId, position);
        return true;
    }

    /**
     * Keys the step on the columns. A second key on the same master column filters the input of the step instead, whose
     * rows match both keys only where its two columns are equal.
     */
    private void addKey(JoinInput step, int masterId, int slaveId, int position) throws SqlException {
        final int keyIndex = step.indexOfMasterKey(masterId);
        if (keyIndex < 0) {
            step.addKey(masterId, slaveId, context.joinedName(scope, masterId), context.joinedName(scope, slaveId), position);
            return;
        }
        final BoundExpression equality = context.bindKeyFilter(step, keyIndex, slaveId, step.getSourceOutput(), position);
        if (equality != null) {
            filterInput(step, equality);
        }
    }

    /**
     * Has the projection pass on every column of {@code input}, and names each of them apart from the others.
     */
    private void addPassedColumns(ProjectPlan project, OutputSchema input, boolean isJoined) {
        for (int i = 0, n = input.getColumnCount(); i < n; i++) {
            passColumn(project, input, i, isJoined ? context.joinedName(input, input.getColumnId(i)) : input.getColumnName(i));
        }
        project.getOutput().setTimestampColumnId(input.getTimestampColumnId());
    }

    /**
     * Computes the sub-query as the window and has the join read it in place of the sub-query and of the tables below
     * the window. Returns the join, or the window when the join has no other table.
     */
    private LogicalPlan computeWindow(JoinPlan join) throws SqlException {
        match.mergeReferences();
        final ObjList<JoinInput> order = match.getOrder();
        final int start = match.getWindowStart();
        final int windowedCount = match.getWindowEnd() - start;
        final JoinInput first = order.getQuick(start);
        output.copyFrom(join.getOutput());
        exposeColumns(join);
        for (int i = start, n = match.getWindowEnd(); i < n; i++) {
            retainConditions(order.getQuick(i));
        }
        for (int i = 0, n = movedConditions.size(); i < n; i++) {
            moveCondition(movedConditions.getQuick(i));
        }
        moveKeys(join);
        join.clearFilterConjuncts();
        join.removeInput(match.getSubquery());
        for (int i = 0, n = order.size(); i < n; i++) {
            join.getOrderedInputs().setQuick(i, order.getQuick(i));
        }
        final BoundExpression condition = context.getRewriter().combineConjunction(first.getOnResidual(), first.getPostJoinFilter(), first.getPosition());
        if (condition != null) {
            // it reads the input of the first step alone
            filterInput(first, condition);
            first.setOnResidual(null);
            first.setPostJoinFilter(null);
        }
        if (windowedCount == order.size()) {
            LogicalPlan rows = first.getInput();
            if (windowedCount > 1) {
                moveGroups(join, join, null);
                join.deriveOutput();
                rows = join;
            }
            final LogicalPlan window = filtered(newWindow(rows), conditions.size());
            final ProjectPlan project = planNodes.projects.next().of(window, join.getPosition());
            takenNames.clear();
            addPassedColumns(project, output, false);
            return project;
        }
        JoinInput windowed = first;
        if (windowedCount > 1) {
            // the window reads the rows that a key on a table after it drops
            windowed = regrouping.nest(join, start, start + windowedCount - 1, false);
            if (windowed == null) {
                throw new IllegalStateException("a table below the window reads one that joins after it");
            }
            moveGroups(join, (JoinPlan) windowed.getInput(), windowed);
        }
        windowed.setInput(newWindow(windowed.getInput()));
        placeConditions(windowed);
        // the steps may pass on more columns, see exposeColumns()
        join.addMissingInputColumns();
        return context.withoutAddedColumns(join, output.getColumnCount());
    }

    /**
     * The expression over columns of the steps or of their bases, over the columns that the steps pass on.
     * {@code isBelowWindow}: the columns of its tables take the place of the grouping columns of the sub-query.
     */
    private BoundExpression expose(BoundExpression expression, boolean isBelowWindow) {
        readIds.clear();
        expression.walk(columnReads);
        remap.clear();
        for (int i = 0, n = readIds.size(); i < n; i++) {
            final int columnId = expose(readIds.getQuick(i));
            remap.put(readIds.getQuick(i), isBelowWindow ? partitionColumn(columnId) : columnId);
        }
        return context.getRewriter().remapColumns(expression, remap);
    }

    /**
     * The column that passes on the column of the base of a step in the output of that step, which passes it on from
     * here on if it does not yet.
     */
    private int expose(int columnId) {
        final int rank = match.rankOf(columnId);
        return rank < 0 ? columnId : expose(match.getOrder().getQuick(rank).getInput(), columnId);
    }

    private int expose(LogicalPlan plan, int columnId) {
        if (plan.getOutput().getColumnIndexById(columnId) > -1) {
            return columnId;
        }
        final int inputId = expose(plan.inputAt(0), columnId);
        if (plan instanceof FilterPlan filter) {
            filter.deriveOutput();
            return inputId;
        }
        final ProjectPlan project = (ProjectPlan) plan;
        for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
            if (project.getExpressions().getQuick(i) instanceof ColumnExpression column && column.getColumnId() == inputId && !column.isCast()) {
                return project.getOutput().getColumnId(i);
            }
        }
        final OutputSchema input = project.getChild().getOutput();
        final int index = input.getColumnIndexById(inputId);
        takenNames.of(project.getOutput());
        passColumn(project, input, index, input.getColumnName(index));
        return inputId;
    }

    /**
     * Has the steps pass on every column that the window, the conditions that move and the keys below the window read.
     */
    private void exposeColumns(JoinPlan join) {
        conditions.clear();
        functions.clear();
        movedConditions.clear();
        partitionIds.clear();
        scope.clear();
        tableKeys.clear();
        exposeColumns(match.getPartitionIds(), partitionIds);
        for (int i = 0, n = match.getFunctions().size(); i < n; i++) {
            functions.add((FunctionExpression) expose(match.getFunctions().getQuick(i), false));
        }
        for (int i = 0, n = match.getLiftedConditions().size(); i < n; i++) {
            conditions.add(expose(match.getLiftedConditions().getQuick(i), false));
        }
        for (int i = 0, n = match.getMovedConditions().size(); i < n; i++) {
            movedConditions.add(expose(match.getMovedConditions().getQuick(i), true));
        }
        exposeColumns(match.getTableKeys(), tableKeys);
        for (int i = 0, n = join.getOrderedInputs().size(); i < n; i++) {
            final JoinInput step = join.getOrderedInputs().getQuick(i);
            scope.addColumnsFrom(step.getSourceOutput(), step.getBindingAlias());
        }
    }

    private void exposeColumns(IntList columnIds, IntList sink) {
        for (int i = 0, n = columnIds.size(); i < n; i++) {
            sink.add(expose(columnIds.getQuick(i)));
        }
    }

    private void filterInput(JoinInput step, BoundExpression condition) throws SqlException {
        LogicalPlan rows = step.getInput();
        BoundExpression predicate = condition;
        if (rows instanceof FilterPlan filter && filter.getLimitCount() == null) {
            predicate = context.getRewriter().combineConjunction(filter.getPredicate(), condition, condition.getPosition());
            rows = filter.getChild();
        }
        step.setInput(planNodes.filters.next().of(rows, predicate, predicate.getPosition()));
    }

    /**
     * The plan under a filter on the first {@code count} of the {@link #conditions}.
     */
    private LogicalPlan filtered(LogicalPlan plan, int count) throws SqlException {
        BoundExpression predicate = null;
        for (int i = 0; i < count; i++) {
            predicate = context.getRewriter().combineConjunction(predicate, conditions.getQuick(i), plan.getPosition());
        }
        return predicate == null ? plan : planNodes.filters.next().of(plan, predicate, predicate.getPosition());
    }

    private boolean isBelowWindow(int rank) {
        return rank >= match.getWindowStart() && rank < match.getWindowEnd();
    }

    /**
     * Keys the tables below the window on the two columns of theirs, unless other keys of these tables equate them.
     */
    private void keyBelowWindow(int columnId, int otherId, int position) throws SqlException {
        if (!keyedColumns.isEqual(columnId, otherId) && addKey(columnId, otherId, position)) {
            keyedColumns.equate(columnId, otherId);
        }
    }

    /**
     * Has the only step below the window that the condition reads apply it to its input, or the last one of several to
     * the rows that it joins.
     */
    private void moveCondition(BoundExpression condition) throws SqlException {
        readIds.clear();
        condition.walk(columnReads);
        int first = Integer.MAX_VALUE;
        int last = match.getWindowStart();
        for (int i = 0, n = readIds.size(); i < n; i++) {
            final int rank = match.rankOf(readIds.getQuick(i));
            first = Math.min(first, rank);
            last = Math.max(last, rank);
        }
        final JoinInput step = match.getOrder().getQuick(last);
        if (first == last && !step.getJoinType().isBarrier() && !step.isDependent()) {
            filterInput(step, condition);
        } else {
            addCondition(step, condition);
        }
    }

    /**
     * Gives the groups of steps that the hints join on their own, see {@link JoinPlan#getNestedGroups}, to the join
     * that holds their steps now: {@code rows}, below the window, or {@code join}, which reads the window as the step
     * {@code windowed}.
     */
    private void moveGroups(JoinPlan join, JoinPlan rows, @Nullable JoinInput windowed) {
        final ObjList<JoinInput> order = match.getOrder();
        final ObjList<JoinInput> groups = join.getNestedGroups();
        int kept = 0;
        for (int i = 0, n = groups.size(); i < n; i += 2) {
            final int first = match.getGroupRanks().getQuick(i);
            final int last = match.getGroupRanks().getQuick(i + 1);
            if (!isBelowWindow(first) || !isBelowWindow(last)) {
                groups.setQuick(kept++, isBelowWindow(first) ? windowed : order.getQuick(first));
                groups.setQuick(kept++, isBelowWindow(last) ? windowed : order.getQuick(last));
            } else if (last - first + 1 < match.getWindowEnd() - match.getWindowStart()) {
                if (rows == join) {
                    groups.setQuick(kept++, order.getQuick(first));
                    groups.setQuick(kept++, order.getQuick(last));
                } else {
                    rows.getNestedGroups().add(order.getQuick(first));
                    rows.getNestedGroups().add(order.getQuick(last));
                }
            }
        }
        groups.set(kept, groups.size(), null);
        groups.setPos(kept);
    }

    /**
     * Moves the key of the sub-query, or of a step below the window, to the step that joins the later of its columns in
     * the new order, or after the window where the sub-query does not have the key between its tables. A grouping column
     * of the sub-query gives way to the column of its table. The key stays if it can, and the sub-query keeps one that
     * other keys of the join imply.
     */
    private void moveKey(JoinInput step, int keyIndex) throws SqlException {
        final JoinKey key = step.getKeys().getQuick(keyIndex);
        final int position = key.getPosition();
        final int masterId = partitionColumn(key.getMasterColumnId());
        final int slaveId = partitionColumn(key.getSlaveColumnId());
        final boolean isTableKey = match.isTableKey(masterId, slaveId);
        final boolean isEqualInWindow = match.isEqualInWindow(masterId, slaveId);
        final boolean isOfSubquery = step == match.getSubquery();
        final boolean isKept = isOfSubquery ? match.isEqualInJoin(masterId, slaveId)
                : masterId == key.getMasterColumnId() && match.rankOf(masterId) > -1 && match.rankOf(masterId) < match.rankOf(slaveId)
                && (!isTableKey || isEqualInWindow || match.isPartitionColumn(masterId) && match.isPartitionColumn(slaveId));
        if (isKept) {
            return;
        }
        step.removeKey(keyIndex);
        if (!isOfSubquery && step.getJoinType().isBarrier()) {
            addKey(step, masterId, slaveId, position);
        } else if (isTableKey ? !isEqualInWindow : !addKey(masterId, slaveId, position)) {
            conditions.add(context.bindEquality(masterId, slaveId, scope, position));
        }
    }

    /**
     * Moves the keys of the sub-query and of the steps below the window, and completes those of these steps: they have
     * every key between the tables of the sub-query, and each key that ties another table to a partition.
     */
    private void moveKeys(JoinPlan join) throws SqlException {
        final JoinInput subquery = match.getSubquery();
        final ObjList<JoinInput> order = match.getOrder();
        for (int i = 0, n = join.getOrderedInputs().size(); i < n; i++) {
            final JoinInput step = join.getOrderedInputs().getQuick(i);
            if (step == subquery || isBelowWindow(order.indexOf(step))) {
                for (int k = step.getKeys().size() - 1; k > -1; k--) {
                    moveKey(step, k);
                }
            }
        }
        // a key that the tables below the window need may follow from keys on a table that joins after it
        keyedColumns.copyFrom(match.getAliases());
        for (int i = match.getWindowStart(), n = match.getWindowEnd(); i < n; i++) {
            final ObjList<JoinKey> keys = order.getQuick(i).getKeys();
            for (int k = 0, m = order.getQuick(i).getJoinType().isBarrier() ? 0 : keys.size(); k < m; k++) {
                final int masterId = keys.getQuick(k).getMasterColumnId();
                final int slaveId = keys.getQuick(k).getSlaveColumnId();
                if (isBelowWindow(match.rankOf(masterId)) && match.isKeyMatch(masterId, slaveId)) {
                    keyedColumns.equate(masterId, slaveId);
                }
            }
        }
        for (int i = 0, n = tableKeys.size(); i < n; i += 2) {
            keyBelowWindow(tableKeys.getQuick(i), tableKeys.getQuick(i + 1), subquery.getPosition());
        }
        for (int i = 0, n = subquery.getKeys().size(); i < n; i++) {
            final JoinKey key = subquery.getKeys().getQuick(i);
            final int masterId = key.getMasterColumnId();
            final int partitionId = partitionColumn(key.getSlaveColumnId());
            // the window reads the rows that a key between tables of the sub-query drops, unless the sub-query has it
            if (isBelowWindow(match.rankOf(masterId)) && !match.isTableKey(masterId, partitionId)) {
                keyBelowWindow(masterId, partitionId, key.getPosition());
            }
        }
        for (int i = 0, n = order.size(); i < n; i++) {
            if (order.getQuick(i).getJoinType() == JoinKind.INNER && !order.getQuick(i).isKeyed()) {
                order.getQuick(i).reduceJoinType(JoinKind.CROSS);
            }
        }
    }

    /**
     * The rows with the columns of the sub-query, which window functions over the rows compute, next to their own.
     */
    private LogicalPlan newWindow(LogicalPlan rows) throws SqlException {
        final int position = match.getSubquery().getPosition();
        final int groupCount = partitionIds.size();
        final OutputSchema groups = match.getGrouping().getOutput();
        final OutputSchema input = rows.getOutput();
        LogicalPlan plan = rows;
        OutputSchema windowOutput = input;
        if (functions.size() > 0) {
            final WindowPlan window = planNodes.windowPlans.next().of(rows, position);
            windowOutput = window.getOutput();
            windowOutput.copyFrom(input);
            takenNames.of(windowOutput);
            for (int i = 0, n = functions.size(); i < n; i++) {
                final FunctionExpression function = functions.getQuick(i);
                final int columnId = context.newColumnId();
                window.getFunctions().add(function);
                window.getSpecs().add(match.newSpec(partitionIds, input));
                window.getFunctionColumnIds().add(columnId);
                windowOutput.addFunctionColumn(columnId, takenNames.take(function.getName(), characterStore), function, false);
            }
            plan = window;
        }
        final ProjectPlan values = planNodes.projects.next().of(plan, position);
        takenNames.clear();
        addPassedColumns(values, input, rows instanceof JoinPlan);
        for (int i = 0, n = groups.getColumnCount(); i < n; i++) {
            final CharSequence name = takenNames.take(groups.getColumnName(i), characterStore);
            if (i < groupCount) {
                final int index = windowOutput.getColumnIndexById(partitionIds.getQuick(i));
                values.getExpressions().add(context.columnAt(windowOutput, index, position));
                values.getOutput().addColumnAs(windowOutput, index, groups.getColumnId(i), name, false, null);
            } else {
                values.getExpressions().add(context.columnAt(windowOutput, input.getColumnCount() + i - groupCount, position));
                values.getOutput().addColumnFrom(groups, i);
                values.getOutput().setColumnName(values.getOutput().getColumnCount() - 1, name, null);
            }
        }
        return passOn(match.getSubquery().getInput(), values, input.getColumnCount());
    }

    /**
     * The column that holds the grouping column of the sub-query in the rows of the window; any other column itself.
     */
    private int partitionColumn(int columnId) {
        final int group = match.groupOf(columnId);
        return group < 0 ? columnId : partitionIds.getQuick(group);
    }

    /**
     * Has the projection pass on the column of {@code input}, its input, under {@code name} or the next one that is not
     * among {@link #takenNames}.
     */
    private void passColumn(ProjectPlan project, OutputSchema input, int index, CharSequence name) {
        final OutputSchema output = project.getOutput();
        project.getExpressions().add(context.columnAt(input, index, project.getPosition()));
        output.addColumnFrom(input, index);
        output.setColumnName(output.getColumnCount() - 1, takenNames.take(name, characterStore), null);
    }

    /**
     * Has the projections and the filters over the GROUP BY of the sub-query read the columns of {@code values}, whose
     * first {@code count} columns, those of the rows, the projections pass on.
     */
    private LogicalPlan passOn(LogicalPlan plan, ProjectPlan values, int count) {
        if (plan instanceof FilterPlan filter) {
            filter.replaceInput(0, passOn(filter.getChild(), values, count));
            return filter;
        }
        if (!(plan instanceof ProjectPlan project)) {
            return values;
        }
        project.replaceInput(0, passOn(project.getChild(), values, count));
        final OutputSchema input = project.getChild().getOutput();
        takenNames.of(project.getOutput());
        for (int i = 0; i < count; i++) {
            final int index = input.getColumnIndexById(values.getOutput().getColumnId(i));
            passColumn(project, input, index, input.getColumnName(index));
        }
        project.getOutput().setTimestampColumnId(input.getTimestampColumnId());
        return project;
    }

    /**
     * Applies the {@link #conditions}: to the rows of the window where they read nothing else, otherwise to the rows of
     * the step that joins the last column that they read.
     */
    private void placeConditions(JoinInput windowed) throws SqlException {
        int count = 0;
        for (int i = 0, n = conditions.size(); i < n; i++) {
            final BoundExpression condition = conditions.getQuick(i);
            readIds.clear();
            condition.walk(columnReads);
            JoinInput target = null;
            int targetRank = match.getWindowStart();
            for (int k = 0, m = readIds.size(); k < m; k++) {
                final int rank = match.rankOf(readIds.getQuick(k));
                if (rank > targetRank && !isBelowWindow(rank)) {
                    target = match.getOrder().getQuick(rank);
                    targetRank = rank;
                } else if (rank > -1 && rank < match.getWindowStart() && target == null) {
                    target = windowed;
                }
            }
            if (target == null) {
                conditions.setQuick(count++, condition);
            } else {
                addCondition(target, condition);
            }
        }
        windowed.setInput(filtered(windowed.getInput(), count));
    }

    /**
     * The plan without the conditions that the match lifts.
     */
    private LogicalPlan retainConditions(LogicalPlan plan) throws SqlException {
        if (plan instanceof ProjectPlan project) {
            project.replaceInput(0, retainConditions(project.getChild()));
        } else if (plan instanceof FilterPlan filter) {
            final LogicalPlan input = retainConditions(filter.getChild());
            final BoundExpression predicate = context.getRewriter().retainConjuncts(filter.getPredicate(), isRetained);
            return predicate == null ? input : planNodes.filters.next().of(input, predicate, filter.getPosition());
        }
        return plan;
    }

    private void retainConditions(JoinInput step) throws SqlException {
        final BoundExpressionRewriter rewriter = context.getRewriter();
        step.setInput(retainConditions(step.getInput()));
        step.setOnResidual(rewriter.retainConjuncts(step.getOnResidual(), isRetained));
        step.setPostJoinFilter(rewriter.retainConjuncts(step.getPostJoinFilter(), isRetained));
    }

    private LogicalPlan rewrite(LogicalPlan plan) throws SqlException {
        if (!(plan instanceof JoinPlan join)) {
            return plan;
        }
        for (JoinInput step = hintedStep(join); step != null; step = hintedStep(join)) {
            step.setWindowHinted(false);
            final String unmet = context.isBatch() ? match.of(join, step) : PlanHints.BATCH_ONLY;
            if (unmet == null) {
                hasRewritten = true;
                return computeWindow(join);
            }
            context.getPlanHints().ignore(SqlHints.USE_WINDOW_HINT, step, unmet);
        }
        return plan;
    }
}
