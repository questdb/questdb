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

import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.PlanExpressionVisitor;
import io.questdb.griffin.plan.logical.TreeWalk;

/**
 * The ordered positions of the inputs whose columns the conditions of a join step read, among those the join orders
 * before the step.
 */
final class JoinStepReads {
    private JoinPlan join;
    private int maxPosition;
    private int minPosition;
    private int stepPosition;
    private final ExpressionVisitor expressionReads = expression -> {
        if (expression instanceof ColumnExpression column) {
            readColumn(column.getColumnId());
        }
        return TreeWalk.CONTINUE;
    };
    private final PlanExpressionVisitor stepReads = new PlanExpressionVisitor() {
        @Override
        public int visitColumnId(int columnId, int position) {
            readColumn(columnId);
            return columnId;
        }

        @Override
        public BoundExpression visitExpression(BoundExpression expression) {
            expression.walk(expressionReads);
            return expression;
        }
    };

    /**
     * The highest position the step reads, -1 when it reads none.
     */
    int getMaxPosition() {
        return maxPosition;
    }

    /**
     * The lowest position the step reads, {@link Integer#MAX_VALUE} when it reads none.
     */
    int getMinPosition() {
        return minPosition;
    }

    /**
     * Collects what the step at {@code position} reads.
     */
    void of(JoinPlan join, int position) {
        this.join = join;
        stepPosition = position;
        minPosition = Integer.MAX_VALUE;
        maxPosition = -1;
        join.getOrderedInputs().getQuick(position).visitReads(stepReads);
        this.join = null;
    }

    private void readColumn(int columnId) {
        final int source = LogicalPlans.findJoinColumnSource(join, columnId);
        if (source >= 0) {
            final int position = join.getOrderedInputs().indexOf(join.getInputs().getQuick(source));
            if (position < stepPosition) {
                minPosition = Math.min(minPosition, position);
                maxPosition = Math.max(maxPosition, position);
            }
        }
    }
}
