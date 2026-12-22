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
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.OuterColumnExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanExpressionVisitor;
import io.questdb.griffin.plan.logical.PlanVisitor;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntIntHashMap;
import io.questdb.std.Mutable;
import io.questdb.std.RetainedRoom;
import org.jetbrains.annotations.TestOnly;

/**
 * Records on the scans of a bound query level the columns its text references, with the text position of the first
 * reference, which selecting from a table requires the permission on whatever the optimiser later prunes or binding
 * folds away. Every expression and column id a node reads references its columns, except in an implied projection,
 * whose column is referenced when a reference of its output column is; a set operation passes the references of its
 * output columns on to its inputs. A sub-query binds and marks its own scans, so its plan is not visited, and a scan
 * that reads a table through a view records none: the view's own text references its columns, and the view's
 * permission covers them.
 */
final class ReferencedColumns implements ExpressionVisitor, PlanExpressionVisitor, Mutable {
    // references what an output column reads at the position of the reference of the output column
    private final PlanExpressionVisitor passedColumnReads = new PlanExpressionVisitor() {
        @Override
        public int visitColumnId(int columnId, int position) {
            reference(columnId, passedPosition);
            return columnId;
        }

        @Override
        public BoundExpression visitExpression(BoundExpression expression) {
            if (expression instanceof ColumnExpression column) {
                reference(column.getColumnId(), passedPosition);
            } else {
                expression.walk(ReferencedColumns.this);
            }
            return expression;
        }
    };
    private final IntHashSet inAllIds = new IntHashSet();
    private final RetainedRoom inAllIdsRoom = new RetainedRoom(OutputSchema.MAX_RETAINED_CAPACITY);
    private final ExpressionVisitor inAllExpressionVisitor = expression -> {
        final int columnId = referencedColumnId(expression);
        if (columnId > -1) {
            inAllIds.add(columnId);
        }
        return TreeWalk.CONTINUE;
    };
    private final PlanExpressionVisitor inAllReadCollector = new PlanExpressionVisitor() {
        @Override
        public int visitColumnId(int columnId, int position) {
            inAllIds.add(columnId);
            return columnId;
        }

        @Override
        public BoundExpression visitExpression(BoundExpression expression) {
            expression.walk(inAllExpressionVisitor);
            return expression;
        }
    };
    private final PlanVisitor passedReads = this::passReferences;
    private final IntIntHashMap positions = new IntIntHashMap();
    private final RetainedRoom positionsRoom = new RetainedRoom(OutputSchema.MAX_RETAINED_CAPACITY);
    private final PlanVisitor scans = this::markScan;
    private final PlanVisitor statedReads = this::collect;
    private int passedPosition;

    @Override
    public void clear() {
        reset();
        positionsRoom.clearAndTrim(positions);
        inAllIdsRoom.clearAndTrim(inAllIds);
    }

    @TestOnly
    int getCapacity() {
        return positions.capacity();
    }

    void reset() {
        positions.clear();
        inAllIds.clear();
        passedPosition = 0;
    }

    /**
     * The id of the column {@code expression} references, a column of its own query level or of an outer one, or -1
     * when it is no column reference.
     */
    static int referencedColumnId(BoundExpression expression) {
        return switch (expression) {
            case ColumnExpression column -> column.getColumnId();
            case OuterColumnExpression outer -> outer.getColumnId();
            default -> -1;
        };
    }

    @Override
    public TreeWalk visit(BoundExpression expression) {
        final int columnId = referencedColumnId(expression);
        if (columnId > -1) {
            reference(columnId, expression.getPosition());
        }
        return TreeWalk.CONTINUE;
    }

    @Override
    public int visitColumnId(int columnId, int position) {
        reference(columnId, position < 0 ? Integer.MAX_VALUE : position);
        return columnId;
    }

    @Override
    public BoundExpression visitExpression(BoundExpression expression) {
        expression.walk(this);
        return expression;
    }

    private TreeWalk collect(LogicalPlan plan) {
        if (!(plan instanceof ProjectPlan project && project.isImplied())) {
            plan.visitReads(this);
        }
        return TreeWalk.CONTINUE;
    }

    private TreeWalk markScan(LogicalPlan plan) {
        if (plan instanceof ScanPlan scan && scan.getViewRead() == null) {
            scan.markReferencedColumns(positions);
        }
        return TreeWalk.CONTINUE;
    }

    private void markInAllReads(LogicalPlan plan) {
        if (plan instanceof ScanPlan scan) {
            scan.markInAllColumns(inAllIds);
            return;
        }
        final OutputSchema output = plan.getOutput();
        for (int i = output.getColumnCount() - 1; i >= 0; i--) {
            if (inAllIds.contains(output.getColumnId(i))) {
                plan.visitOutputReads(i, inAllReadCollector);
            }
        }
        // Visit inputs in reverse order so LATERAL/UNNEST inputs expand their outer-column
        // references into inAllIds before earlier inputs' ScanPlans are marked.
        for (int i = plan.inputCount() - 1; i >= 0; i--) {
            markInAllReads(plan.inputAt(i));
        }
    }

    private TreeWalk passReferences(LogicalPlan plan) {
        if (plan instanceof ProjectPlan project && project.isImplied() || plan instanceof SetOperationPlan) {
            final OutputSchema output = plan.getOutput();
            for (int i = 0, n = output.getColumnCount(); i < n; i++) {
                final int index = positions.keyIndex(output.getColumnId(i));
                if (index < 0) {
                    passedPosition = positions.valueAt(index);
                    plan.visitOutputReads(i, passedColumnReads);
                }
            }
        }
        return TreeWalk.CONTINUE;
    }

    private void reference(int columnId, int position) {
        final int index = positions.keyIndex(columnId);
        if (index > -1 || position < positions.valueAt(index)) {
            positions.putAt(index, columnId, position);
        }
    }

    /**
     * Records the references of a bound query level on its scans, before any pass prunes their columns, together with
     * the references that the binder folded away.
     */
    void mark(LogicalPlan plan, FunctionBinder binder) {
        positions.clear();
        for (int i = 0, n = binder.getFoldedReferenceCount(); i < n; i++) {
            visitColumnId(binder.getFoldedReferenceColumnId(i), binder.getFoldedReferencePosition(i));
        }
        plan.walkTopDown(statedReads);
        plan.walkTopDown(passedReads);
        plan.walkTopDown(scans);
        final int inAllCount = binder.getInAllFoldedColumnCount();
        if (inAllCount > 0) {
            inAllIds.clear();
            for (int i = 0; i < inAllCount; i++) {
                inAllIds.add(binder.getInAllFoldedColumnId(i));
            }
            markInAllReads(plan);
        }
    }
}
