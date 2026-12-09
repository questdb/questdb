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

import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanExpressionVisitor;
import io.questdb.griffin.plan.logical.PlanVisitor;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationKind;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.std.IntHashSet;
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
 * later. A sub-query of an expression is no input of the plan, and its reader reads its tables as itself. A node that
 * keeps the ids of its input columns, such as a filter, a sort or a join, passes what is kept on unchanged.
 */
final class WildcardReads implements PlanVisitor {
    // the scans through which the statement reads every column of their tables
    private final ObjList<ScanPlan> everyColumnReadScans = new ObjList<>();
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
    // the kept column ids a kept wildcard column selects, directly or through other kept columns
    private final IntHashSet wildcardReadIds = new IntHashSet();
    private boolean isPassedWildcardRead;
    private IntHashSet wildcardColumnIds;

    @Override
    public TreeWalk visit(LogicalPlan plan) {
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
            case ScanPlan scan -> {
                final OutputSchema output = scan.getOutput();
                // binding gives a scan every column of its table, which has one at least
                assert output.getColumnCount() > 0;
                for (int i = 0, n = output.getColumnCount(); i < n; i++) {
                    if (!wildcardReadIds.contains(output.getColumnId(i))) {
                        return TreeWalk.CONTINUE;
                    }
                }
                everyColumnReadScans.add(scan);
            }
            default -> {
            }
        }
        return TreeWalk.CONTINUE;
    }

    void clear() {
        everyColumnReadScans.clear();
        keptColumnIds.clear();
        wildcardReadIds.clear();
        isPassedWildcardRead = false;
    }

    /**
     * The scans through which the statement {@link #mark} last read reads every column of their tables.
     */
    ObjList<ScanPlan> getEveryColumnReadScans() {
        return everyColumnReadScans;
    }

    void mark(LogicalPlan root, IntHashSet wildcardColumnIds) {
        clear();
        final OutputSchema output = root.getOutput();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            keptColumnIds.add(output.getColumnId(i));
        }
        this.wildcardColumnIds = wildcardColumnIds;
        try {
            root.walkTopDown(this);
        } finally {
            this.wildcardColumnIds = null;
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
