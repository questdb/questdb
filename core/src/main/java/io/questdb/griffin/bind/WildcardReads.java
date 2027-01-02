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


package io.questdb.griffin.bind;

import io.questdb.griffin.TableFunctionSources;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanExpressionVisitor;
import io.questdb.griffin.plan.logical.PlanVisitor;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationKind;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.Subquery;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.std.IntHashSet;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;

/**
 * Finds the scans through which a bound statement reads every column of their tables, whatever columns each table has,
 * see {@link #getEveryColumnReadScans()}. A view lends every column of such a table to its readers (or only to
 * non-overridden reads when the scan reads through a view that lends {@code *} only to those reads), a column the table
 * gains after the view is created included, as the view's text selects it when a reader expands the view again.
 * <p>
 * A table is read whole when a wildcard of a SELECT list selects every column of a scan of it, directly or through the
 * wildcards of the sub-queries, CTEs and views between them, and the plan keeps every column that wildcard selects:
 * <ul>
 *     <li>the statement's own output keeps each of its columns, and a set operation passes what its consumer keeps on
 *     to each branch;</li>
 *     <li>a column a kept wildcard column selects is kept too;</li>
 *     <li>DISTINCT, and each branch of a set operation other than UNION ALL, compare whole rows, so they keep every
 *     column of their input whichever columns their consumer keeps;</li>
 *     <li>an aggregate groups by every column a wildcard of its SELECT list selects, so it keeps them all, and passes
 *     a kept key on to the column it groups by.</li>
 * </ul>
 * A column the SELECT list names keeps nothing: the view reads only that column, and lends no column a table gains
 * later. A wildcard written directly inside an expression sub-query lends only the concrete columns its plan reads,
 * not columns added later; a wildcard inside a view that an expression sub-query reads lends every column when that
 * view's plan keeps its rows whole and the sub-query survives optimisation. A node that keeps the ids of its input
 * columns, such as a filter, a sort or a join, passes what is kept on unchanged.
 */
final class WildcardReads implements PlanVisitor {
    // the scans through which the statement reads every column of their tables
    private final ObjList<ScanPlan> everyColumnReadScans = new ObjList<>();
    // at the same index as everyColumnReadScans: the owning expression sub-query, or null for the statement's own tree
    private final ObjList<Subquery> everyColumnReadSubqueries = new ObjList<>();
    // the column ids whose values the plan keeps whole
    private final IntHashSet keptColumnIds = new IntHashSet();
    // keeps the input column an output column passes on, see keepInput()
    private final PlanExpressionVisitor passedColumnReads = new PlanExpressionVisitor() {
        @Override
        public int visitColumnId(int columnId, int position) {
            keep(columnId, isPassedWildcardRead);
            return columnId;
        }

        @Override
        public BoundExpression visitExpression(BoundExpression expression) {
            if (expression instanceof ColumnExpression column) {
                keep(column.getColumnId(), isPassedWildcardRead);
            }
            return expression;
        }
    };
    private final ObjList<Subquery> pendingSubqueries = new ObjList<>();
    private final ObjHashSet<Subquery> visitedSubqueries = new ObjHashSet<>();
    private final ExpressionVisitor cursorCollector = expression -> {
        if (expression instanceof CursorExpression cursor) {
            final Subquery subquery = cursor.getSubquery();
            if (visitedSubqueries.add(subquery)) {
                pendingSubqueries.add(subquery);
            }
        }
        final ObjList<Subquery> folded = expression.getFoldedSubqueries();
        if (folded != null) {
            for (int i = 0, n = folded.size(); i < n; i++) {
                final Subquery subquery = folded.getQuick(i);
                if (visitedSubqueries.add(subquery)) {
                    pendingSubqueries.add(subquery);
                }
            }
        }
        return TreeWalk.CONTINUE;
    };
    private final PlanExpressionVisitor subqueryCollector = new PlanExpressionVisitor() {
        @Override
        public int visitColumnId(int columnId, int position) {
            return columnId;
        }

        @Override
        public BoundExpression visitExpression(BoundExpression expression) {
            expression.walk(cursorCollector);
            return expression;
        }
    };
    // the kept column ids a kept wildcard column selects, directly or through other kept columns
    private final IntHashSet wildcardReadIds = new IntHashSet();
    private Subquery currentSubquery;
    private int expressionSubqueryDepth;
    private TableFunctionSources functionSources;
    private boolean isPassedWildcardRead;
    private IntHashSet wildcardColumnIds;

    @Override
    public TreeWalk visit(LogicalPlan plan) {
        collectSubqueries(plan);
        switch (plan) {
            case ProjectPlan project -> {
                final OutputSchema output = project.getOutput();
                for (int i = 0, n = output.getColumnCount(); i < n; i++) {
                    final int columnId = output.getColumnId(i);
                    if (wildcardColumnIds.contains(columnId) && keptColumnIds.contains(columnId)) {
                        // binding expands a wildcard into references of the columns it selects
                        keepInput(project, i, true);
                    }
                }
            }
            case GroupingPlan grouping -> {
                final OutputSchema output = grouping.getOutput();
                for (int i = 0, n = grouping.getGroupingExpressions().size(); i < n; i++) {
                    final int columnId = output.getColumnId(i);
                    if (wildcardColumnIds.contains(columnId)) {
                        keepInput(grouping, i, true);
                    } else if (keptColumnIds.contains(columnId)) {
                        keepInput(grouping, i, wildcardReadIds.contains(columnId));
                    }
                }
            }
            case DistinctPlan distinct -> {
                final OutputSchema output = distinct.getOutput();
                for (int i = 0, n = output.getColumnCount(); i < n; i++) {
                    keptColumnIds.add(output.getColumnId(i));
                }
            }
            case SetOperationPlan operation -> {
                final boolean isEveryRowCompared = operation.getOperation() != SetOperationKind.UNION_ALL;
                final OutputSchema output = operation.getOutput();
                for (int i = 0, n = output.getColumnCount(); i < n; i++) {
                    final int columnId = output.getColumnId(i);
                    if (isEveryRowCompared || keptColumnIds.contains(columnId)) {
                        keepInput(operation, i, wildcardReadIds.contains(columnId));
                    }
                }
            }
            case JoinPlan join -> {
                final ObjList<JoinInput> inputs = join.getInputs();
                for (int i = 0, n = inputs.size(); i < n; i++) {
                    final JoinInput step = inputs.getQuick(i);
                    final LogicalPlan child = step.getInput();
                    if (child == null) {
                        continue;
                    }
                    final Subquery stepSubquery = step.getExpressionSubquery();
                    if (stepSubquery != null) {
                        final Subquery previousSubquery = currentSubquery;
                        currentSubquery = stepSubquery;
                        try {
                            if (!child.walkTopDown(this)) {
                                return TreeWalk.STOP;
                            }
                        } finally {
                            currentSubquery = previousSubquery;
                        }
                    } else if (step.isExpressionSubquery()) {
                        expressionSubqueryDepth++;
                        try {
                            if (!child.walkTopDown(this)) {
                                return TreeWalk.STOP;
                            }
                        } finally {
                            expressionSubqueryDepth--;
                        }
                    } else if (!child.walkTopDown(this)) {
                        return TreeWalk.STOP;
                    }
                }
                return TreeWalk.SKIP_CHILDREN;
            }
            case ScanPlan scan -> {
                if ((currentSubquery != null || expressionSubqueryDepth > 0) && scan.getViewRead() == null) {
                    return TreeWalk.CONTINUE;
                }
                final OutputSchema output = scan.getOutput();
                // binding gives a scan every column of its table, which has one at least
                assert output.getColumnCount() > 0;
                for (int i = 0, n = output.getColumnCount(); i < n; i++) {
                    if (!wildcardReadIds.contains(output.getColumnId(i))) {
                        return TreeWalk.CONTINUE;
                    }
                }
                everyColumnReadScans.add(scan);
                everyColumnReadSubqueries.add(currentSubquery);
            }
            default -> {
            }
        }
        return TreeWalk.CONTINUE;
    }

    void clear() {
        everyColumnReadScans.clear();
        everyColumnReadSubqueries.clear();
        keptColumnIds.clear();
        pendingSubqueries.clear();
        visitedSubqueries.clear();
        wildcardReadIds.clear();
        currentSubquery = null;
        expressionSubqueryDepth = 0;
        functionSources = null;
        isPassedWildcardRead = false;
    }

    /**
     * The scans through which the statement {@link #mark} last read reads every column of their tables.
     */
    ObjList<ScanPlan> getEveryColumnReadScans() {
        return everyColumnReadScans;
    }

    /**
     * At the same index as {@link #getEveryColumnReadScans()}: the expression sub-query that owns the scan, or null
     * for a scan of the statement's own plan tree.
     */
    ObjList<Subquery> getEveryColumnReadSubqueries() {
        return everyColumnReadSubqueries;
    }

    void mark(LogicalPlan root, IntHashSet wildcardColumnIds, TableFunctionSources functionSources) {
        clear();
        final OutputSchema output = root.getOutput();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            keptColumnIds.add(output.getColumnId(i));
        }
        this.wildcardColumnIds = wildcardColumnIds;
        this.functionSources = functionSources;
        try {
            currentSubquery = null;
            root.walkTopDown(this);
            while (pendingSubqueries.size() > 0) {
                currentSubquery = pendingSubqueries.popLast();
                currentSubquery.getRoot().walkTopDown(this);
            }
        } finally {
            currentSubquery = null;
            expressionSubqueryDepth = 0;
            this.wildcardColumnIds = null;
            this.functionSources = null;
            pendingSubqueries.clear();
            visitedSubqueries.clear();
        }
    }

    private void collectSubqueries(LogicalPlan plan) {
        plan.visitReads(subqueryCollector);
        if (plan instanceof FunctionSourcePlan source) {
            final FunctionExpression call = functionSources.getCall(source);
            if (call != null) {
                call.walk(cursorCollector);
            }
        }
    }

    private void keep(int columnId, boolean isWildcardRead) {
        keptColumnIds.add(columnId);
        if (isWildcardRead) {
            wildcardReadIds.add(columnId);
        }
    }

    /**
     * Keeps each input column the output column at {@code outputIndex} passes on, see
     * {@link LogicalPlan#visitOutputReads}: a column it computes keeps nothing.
     */
    private void keepInput(LogicalPlan plan, int outputIndex, boolean isWildcardRead) {
        isPassedWildcardRead = isWildcardRead;
        plan.visitOutputReads(outputIndex, passedColumnReads);
    }
}
