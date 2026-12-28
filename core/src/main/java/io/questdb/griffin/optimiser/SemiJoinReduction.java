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
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanExpressionVisitor;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.PlanRewriter;
import io.questdb.griffin.plan.logical.PlanVisitor;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.SourceReadPlan;
import io.questdb.griffin.plan.logical.StorageOrderProof;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Semi-join reduction, the magic sets of a GROUP BY a join reads: restricts the rows the GROUP BY aggregates to those
 * whose grouping key the join can match, by a SEMI step over the rows of a filtered input of the join that the key
 * equals. Decorrelation turns a correlated aggregate sub-query, such as {@code l_quantity < (SELECT avg(l_quantity) FROM
 * lineitem WHERE l_partkey = p_partkey)}, into a join with a GROUP BY of the whole table on the correlated column; when
 * the join keeps only the rows of a filtered input that the column equals, here the parts of one brand, the GROUP BY need
 * only aggregate the rows of those parts.
 * <p>
 * The pass reduces the input of a step of a join that reads a GROUP BY through projections and filters, see
 * {@link #groupingKey}, keyed on a grouping key the GROUP BY takes from a column of its input. The step's master column
 * equals, by the keys of the INNER and SEMI steps of the join, which drop the rows whose keys differ, a column of an
 * input that filters the rows of a table, see {@link #isFilteredSource}: every row of the join's result holds in the
 * master column a value of that column, so the GROUP BY need only aggregate the rows whose key is among them. Removing a
 * group leaves the groups the step matches as they were, so the step joins each row the result keeps with the same rows,
 * whether it joins INNER, LEFT, SEMI or ANTI. No step of the join may NULL-extend its master rows, which would put rows
 * in the result that no equality holds for. NULL equals NULL in a join key, so the SEMI step keeps a NULL key exactly
 * when the filtered input holds one.
 * <p>
 * The SEMI step reads the filtered input's rows through a source read, see {@link SourceReadPlan}, as a decorrelation
 * domain does: the generator computes the input once for both, or builds it again where it may. That pays when the
 * GROUP BY reads more rows than the input keeps, as when it aggregates a fact table for a filtered dimension, so the
 * pass leaves alone a GROUP BY over a table that holds fewer rows than the table the input filters, see
 * {@link #keyRowBound}, and one whose rows all have the same key, see {@link #onlyValue}: a SEMI step would read another
 * input to drop all of these rows or none. A runtime filter of the join's build would serve the GROUP BY without a read of
 * its own. Only the batch engine runs SEMI steps, so the pass rewrites only its plans.
 */
final class SemiJoinReduction implements OptimiserPass {
    // the alias of the step over a read of a source that binds none
    private static final String READ_ALIAS = "reduced";
    private final IntList classColumns = new IntList();
    private final OptimiserContext context;
    /**
     * The columns that hold equal values in every row of the join's result.
     */
    private final EqualColumns equalColumns = new EqualColumns();
    private final ObservedFinder observedFinder = new ObservedFinder();
    private final PlanNodePools planNodes;
    private final ObjList<JoinInput> readSources = new ObjList<>();
    private final PlanRewriter reductions = this::reduce;
    private final PlanVisitor sourceReads = this::collectSourceRead;
    // the GROUP BY that groupingKey() found last
    private AggregatePlan aggregate;

    SemiJoinReduction(OptimiserContext context, PlanNodePools planNodes) {
        this.context = context;
        this.planNodes = planNodes;
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan) throws SqlException {
        if (!context.isBatch()) {
            return plan;
        }
        try {
            if (context.hasSharedSources()) {
                plan.walkTopDown(sourceReads);
            }
            return reduce(plan);
        } finally {
            clear();
        }
    }

    @Override
    public void clear() {
        aggregate = null;
        classColumns.clear();
        equalColumns.clear();
        readSources.clear();
    }

    @Override
    public String getName() {
        return "semi-join reduction";
    }

    /**
     * Whether the plan filters the rows of a table, or of a table function, under projections: an input that keeps
     * fewer rows than its source, whose values the SEMI step reads, see {@link #restrict}.
     */
    private boolean isFilteredSource(LogicalPlan plan) {
        boolean isFiltered = false;
        while (true) {
            switch (plan) {
                case ProjectPlan project -> {
                    if (observedFinder.hasObservedNode(project)) {
                        return false;
                    }
                    plan = project.getChild();
                }
                case FilterPlan filter -> {
                    if (SqlExecutionRequirements.isObserved(filter.getPredicate())) {
                        return false;
                    }
                    isFiltered = true;
                    plan = filter.getChild();
                }
                case ScanPlan _, FunctionSourcePlan _ -> {
                    return isFiltered;
                }
                default -> {
                    return false;
                }
            }
        }
    }

    /**
     * Whether the step's input may filter the rows that every row of the join's result holds: the first input, or one
     * that an INNER, CROSS or SEMI step joins, which NULL-extends none of its rows.
     */
    private static boolean isFilteringSource(JoinPlan join, JoinInput input) {
        final JoinKind type = input.getJoinType();
        return !input.isDependent() && (join.getOrderedInputs().getQuick(0) == input
                || type == JoinKind.INNER || type == JoinKind.CROSS || type == JoinKind.SEMI);
    }

    /**
     * Whether a step of the join may take a SEMI step's restriction of the rows of its input, see {@link #isReducible},
     * and whether a SEMI step may join after the input of the join that defines a column: no step NULL-extends its master
     * rows, which would put in the result, or into the GROUP BY over the join, rows that no key equality holds for, and
     * every step joins an input of its own.
     */
    private static boolean isReducible(JoinPlan join) {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        for (int i = 0, n = steps.size(); i < n; i++) {
            final JoinInput step = steps.getQuick(i);
            if (step.getInput() == null) {
                return false;
            }
            if (i > 0) {
                switch (step.getJoinType()) {
                    case INNER, CROSS, LEFT_OUTER, SEMI, ANTI -> {
                    }
                    default -> {
                        return false;
                    }
                }
            }
        }
        return true;
    }

    /**
     * The value that filters leave as the only one of the column in the rows of the plan, which each branch of a set
     * operation has to agree on; null when there may be others, such as the NULL of a row that an outer join extends.
     */
    private static @Nullable BoundExpression onlyValue(LogicalPlan plan, int columnId) {
        while (true) {
            switch (plan) {
                case ProjectPlan project -> {
                    final ColumnExpression column = LogicalPlans.passedColumn(project, columnId);
                    if (column == null || !column.isDirectReference()) {
                        return null;
                    }
                    columnId = column.getColumnId();
                    plan = project.getChild();
                }
                case FilterPlan filter -> {
                    final BoundExpression value = pinnedValue(filter.getPredicate(), columnId);
                    if (value != null) {
                        return value;
                    }
                    plan = filter.getChild();
                }
                case LimitPlan limit -> plan = limit.getChild();
                case SortPlan sort -> plan = sort.getChild();
                case JoinPlan join -> {
                    final int source = LogicalPlans.joinColumnSource(join, columnId);
                    if (!LogicalPlans.canPushJoinFilter(join, source, join.getOrderedInputs().size() - 1)) {
                        return null;
                    }
                    plan = join.getInputs().getQuick(source).getInput();
                }
                case SetOperationPlan operation -> {
                    final int index = operation.getOutput().getColumnIndexById(columnId);
                    final BoundExpression value = onlyValue(operation.getLeft(), operation.getLeft().getOutput().getColumnId(index));
                    if (value == null) {
                        return null;
                    }
                    final BoundExpression other = onlyValue(operation.getRight(), operation.getRight().getOutput().getColumnId(index));
                    return other != null && LogicalPlans.isSameExpression(value, other) ? value : null;
                }
                default -> {
                    return null;
                }
            }
        }
    }

    /**
     * The value that a conjunct of the predicate holds the column to, see {@link StorageOrderProof#pinnedColumn}; null
     * when none does.
     */
    private static @Nullable BoundExpression pinnedValue(BoundExpression predicate, int columnId) {
        if (!(predicate instanceof FunctionExpression call)) {
            return null;
        }
        if (call.isAnd()) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                final BoundExpression value = pinnedValue(call.argumentAt(i), columnId);
                if (value != null) {
                    return value;
                }
            }
            return null;
        }
        final ColumnExpression column = StorageOrderProof.pinnedColumn(call);
        if (column == null || column.getColumnId() != columnId) {
            return null;
        }
        return call.argumentAt(call.argumentAt(0) == column ? 1 : 0);
    }

    /**
     * Whether the step matches the rows of its input by its keys alone, so that a row of its input that no key value of
     * the result's rows equals changes no row of the result: an INNER, LEFT, SEMI or ANTI step whose input reads no
     * column of the inputs before it and that no source read reads, see {@link SourceReadPlan}.
     */
    private boolean isReducibleStep(JoinInput step) {
        return switch (step.getJoinType()) {
            case INNER, LEFT_OUTER, SEMI, ANTI ->
                    !step.isDependent() && step.getKeys().size() > 0 && readSources.indexOf(step) < 0;
            default -> false;
        };
    }

    private TreeWalk collectSourceRead(LogicalPlan plan) {
        if (plan instanceof SourceReadPlan read) {
            readSources.add(read.getSource());
        }
        return TreeWalk.CONTINUE;
    }

    /**
     * Groups the columns of the join into classes of the columns that the keys of its INNER and SEMI steps equate: every
     * row of the join's result holds equal values in the columns of a class, NULL included, as NULL equals NULL in a key.
     */
    private void collectClasses(JoinPlan join) {
        classColumns.clear();
        equalColumns.clear();
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        for (int i = 1, n = steps.size(); i < n; i++) {
            final JoinInput step = steps.getQuick(i);
            final JoinKind type = step.getJoinType();
            if (type == JoinKind.INNER || type == JoinKind.SEMI) {
                final ObjList<JoinKey> keys = step.getKeys();
                for (int k = 0, m = keys.size(); k < m; k++) {
                    final JoinKey key = keys.getQuick(k);
                    equalColumns.equate(key.getMasterColumnId(), key.getSlaveColumnId());
                    classColumns.add(key.getMasterColumnId());
                    classColumns.add(key.getSlaveColumnId());
                }
            }
        }
    }

    /**
     * The column of the input of the GROUP BY under the plan that its grouping key {@code columnId} of the plan passes
     * on unchanged, or -1: the plan reaches the GROUP BY through projections that pass the key by reference and filters,
     * which drop whole groups, and the GROUP BY groups every row by the key, at no SAMPLE BY bucket, and serves no other
     * reader. Records the GROUP BY in {@link #aggregate}.
     */
    private int groupingKey(LogicalPlan plan, int columnId) {
        while (true) {
            switch (plan) {
                case ProjectPlan project -> {
                    final ColumnExpression column = LogicalPlans.passedColumn(project, columnId);
                    if (column == null || !column.isDirectReference()) {
                        return -1;
                    }
                    columnId = column.getColumnId();
                    plan = project.getChild();
                }
                case FilterPlan filter -> plan = filter.getChild();
                case AggregatePlan grouping -> {
                    final int index = grouping.getOutput().getColumnIndexById(columnId);
                    if (index < 0 || index >= grouping.getGroupingExpressions().size() || grouping.getReaderCount() > 0
                            || grouping.getBucketKeyIndex() > -1 || !LogicalPlans.isKeyInEveryGroupingSet(grouping, index)
                            || !(grouping.getGroupingExpressions().getQuick(index) instanceof ColumnExpression column)
                            || !column.isDirectReference()) {
                        return -1;
                    }
                    aggregate = grouping;
                    return column.getColumnId();
                }
                default -> {
                    return -1;
                }
            }
        }
    }

    /**
     * The rows of the table that the column of the GROUP BY's input comes from, see {@link #tableRowBound}: that of the
     * input that defines the column where the GROUP BY reads a join.
     */
    private long keyRowBound(LogicalPlan input, int keyColumnId) {
        return tableRowBound(input instanceof JoinPlan join
                ? join.getInputs().getQuick(LogicalPlans.joinColumnSource(join, keyColumnId)).getInput() : input);
    }

    private LogicalPlan reduce(LogicalPlan plan) throws SqlException {
        if (plan instanceof JoinPlan join && isReducible(join)) {
            reduceSteps(join);
        }
        plan.rewriteInputs(reductions);
        return plan;
    }

    /**
     * Restricts the GROUP BY under the step to the rows whose grouping key, the key's slave column, equals the key's
     * master column in some row of the join's result: to the values of a filtered input of the join in the class of
     * that column, see {@link #collectClasses}, that does not filter a table of more rows than the GROUP BY reads. The
     * join that the GROUP BY reads, also through projections that pass the key on, drops the other rows right after the
     * input that defines the key, which no later step changes, see {@link #isReducible}; any other input of the GROUP
     * BY gets a join of its own.
     */
    private void reduceKey(JoinPlan join, JoinInput step, JoinKey key) {
        final int keyColumnId = groupingKey(step.getInput(), key.getSlaveColumnId());
        if (keyColumnId < 0 || onlyValue(aggregate.getChild(), keyColumnId) != null || observedFinder.hasObserved(step.getInput())) {
            return;
        }
        final AggregatePlan grouping = aggregate;
        LogicalPlan input = grouping.getChild();
        int inputKeyId = keyColumnId;
        while (input instanceof ProjectPlan project && LogicalPlans.passedColumn(project, inputKeyId) instanceof ColumnExpression column
                && column.isDirectReference()) {
            input = project.getChild();
            inputKeyId = column.getColumnId();
        }
        final int keyType = input.getOutput().getColumnType(input.getOutput().getColumnIndexById(inputKeyId));
        final int masterColumnId = key.getMasterColumnId();
        final long keyRows = keyRowBound(input, inputKeyId);
        JoinInput source = null;
        int sourceColumnId = -1;
        int sourceOrder = Integer.MAX_VALUE;
        // the master column itself, then the columns of its class
        for (int i = -1, n = classColumns.size(); i < n; i++) {
            final int columnId = i < 0 ? masterColumnId : classColumns.getQuick(i);
            if (!equalColumns.isEqual(columnId, masterColumnId)) {
                continue;
            }
            final JoinInput candidate = join.getInputs().getQuick(LogicalPlans.joinColumnSource(join, columnId));
            final OutputSchema output = candidate.getSourceOutput();
            final int order = join.getOrderedInputs().indexOf(candidate);
            if (candidate != step && order < sourceOrder && isFilteringSource(join, candidate) && isFilteredSource(candidate.getInput())
                    && output.getColumnType(output.getColumnIndexById(columnId)) == keyType
                    && (keyRows < 0 || tableRowBound(candidate.getInput()) <= keyRows)) {
                source = candidate;
                sourceColumnId = columnId;
                sourceOrder = order;
            }
        }
        if (source == null) {
            return;
        }
        if (input instanceof JoinPlan inputJoin && isReducible(inputJoin)) {
            final JoinInput keySource = inputJoin.getInputs().getQuick(LogicalPlans.joinColumnSource(inputJoin, inputKeyId));
            restrict(inputJoin, inputJoin.getOrderedInputs().indexOf(keySource) + 1, inputKeyId, source, sourceColumnId, step.getPosition());
        } else {
            final JoinPlan inputJoin = context.joinOf(grouping.getChild(), step.getPosition());
            inputJoin.setRuntimeFilterHint(join.getRuntimeFilterHint());
            grouping.replaceInput(0, inputJoin);
            restrict(inputJoin, 1, keyColumnId, source, sourceColumnId, step.getPosition());
            inputJoin.getOutput().setTimestampColumnId(LogicalPlans.joinTimestampColumnId(inputJoin, 2));
        }
    }

    private void reduceSteps(JoinPlan join) {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        boolean hasClasses = false;
        for (int i = 1, n = steps.size(); i < n; i++) {
            final JoinInput step = steps.getQuick(i);
            if (isReducibleStep(step)) {
                if (!hasClasses) {
                    collectClasses(join);
                    hasClasses = true;
                }
                final ObjList<JoinKey> keys = step.getKeys();
                for (int k = 0, m = keys.size(); k < m; k++) {
                    reduceKey(join, step, keys.getQuick(k));
                }
            }
        }
    }

    /**
     * Keeps the rows of the join whose column {@code keyColumnId} equals column {@code sourceColumnId} of some row of the
     * input {@code source}, by a SEMI step at {@code stepOrder} over a read of the source's rows, see
     * {@link SourceReadPlan}: the generator computes the source once for the join and the read where it cannot build it
     * again, and source read inlining replaces the read with a copy of the source where it can.
     */
    private void restrict(JoinPlan join, int stepOrder, int keyColumnId, JoinInput source, int sourceColumnId, int position) {
        final SourceReadPlan read = context.nextSourceRead(source, position);
        read.addColumn(context.newColumnId(), source.getInput().getOutput().getColumnIndexById(sourceColumnId), true);
        context.uniqueReadNames(read);
        final OutputSchema readOutput = read.getOutput();
        // the join qualifies the read's columns by the step's alias, which another of its inputs may bind already, as
        // the source of a self join does
        final CharSequence sourceAlias = source.getBindingAlias();
        final CharSequence alias = context.uniqueInputAlias(join, sourceAlias != null ? sourceAlias : READ_ALIAS);
        final OutputSchema output = join.getOutput();
        final int keyIndex = output.getColumnIndexById(keyColumnId);
        final JoinInput step = planNodes.joinInputs.next().of(read, JoinKind.SEMI, alias, position);
        step.addKey(keyColumnId, readOutput.getColumnId(0),
                context.qualifiedName(output.getColumnQualifier(keyIndex), output.getColumnName(keyIndex)),
                context.qualifiedName(alias, readOutput.getColumnName(0)), position);
        join.getInputs().add(step);
        join.getOrderedInputs().insert(stepOrder, 1, step);
        join.addMissingInputColumns();
    }

    /**
     * An upper bound of the rows of the table whose rows the plan filters and projects, see
     * {@link OptimiserContext#tableRowBound}, -1 when unknown or when the plan reads anything else, such as a table
     * function.
     */
    private long tableRowBound(LogicalPlan plan) {
        while (plan instanceof ProjectPlan || plan instanceof FilterPlan) {
            plan = plan.inputAt(0);
        }
        return plan instanceof ScanPlan scan ? context.tableRowBound(scan) : -1;
    }

    private static final class ObservedFinder implements PlanExpressionVisitor, PlanVisitor {
        private boolean hasObserved;

        @Override
        public TreeWalk visit(LogicalPlan plan) {
            plan.visitReads(this);
            return hasObserved ? TreeWalk.STOP : TreeWalk.CONTINUE;
        }

        @Override
        public int visitColumnId(int columnId, int position) {
            return columnId;
        }

        @Override
        public BoundExpression visitExpression(BoundExpression expression) {
            if (!hasObserved && SqlExecutionRequirements.isObserved(expression)) {
                hasObserved = true;
            }
            return expression;
        }

        private boolean hasObserved(LogicalPlan plan) {
            hasObserved = false;
            plan.walkTopDown(this);
            return hasObserved;
        }

        private boolean hasObservedNode(LogicalPlan plan) {
            hasObserved = false;
            plan.visitReads(this);
            return hasObserved;
        }
    }
}
