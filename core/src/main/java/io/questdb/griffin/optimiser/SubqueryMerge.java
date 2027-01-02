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

import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.PlanExpressionVisitor;
import io.questdb.griffin.plan.logical.PlanVisitor;
import io.questdb.griffin.plan.logical.Subquery;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.std.ObjList;
import io.questdb.std.ObjObjHashMap;

/**
 * Has the expressions of a query level that read equal sub-queries read one of them, for the batch engine: it compiles
 * that sub-query once, and each execution reads it once, see {@link io.questdb.griffin.batch.expr.ExpressionShares}. A
 * statement states a sub-query several times where it names it by a DECLARE variable or a WITH clause.
 * <p>
 * A sub-query that may return other rows each time it runs stays, and so does one that waits for WAL progress or
 * calls an observed host function, which runs with the first row that reads it.
 */
final class SubqueryMerge implements OptimiserPass, PlanExpressionVisitor, PlanVisitor {
    /**
     * The most pairs of unequal sub-queries to compare, as a statement may have many.
     */
    private static final int MAX_FAILED_COMPARISONS = 1_000;
    private final OptimiserContext context;
    /**
     * The sub-queries that expressions read after the pass, each unequal to those before it.
     */
    private final ObjList<Subquery> distinct = new ObjList<>();
    private final PlanMatcher matcher;
    private final ExpressionVisitor reads = this::visitRead;
    /**
     * By sub-query, the one that its expressions read instead, itself for most.
     */
    private final ObjObjHashMap<Subquery, Subquery> replacements = new ObjObjHashMap<>();
    private int failedComparisons;

    SubqueryMerge(OptimiserContext context) {
        this.context = context;
        this.matcher = new PlanMatcher(context.getFunctionSources(), context.getPlanHints(), new EqualColumns());
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan) {
        // a view reads its sub-queries again from its definition
        if (context.isBatch() && !context.getRewriter().isPreservingViewSubqueries()) {
            plan.walkTopDown(this);
        }
        return plan;
    }

    @Override
    public TreeWalk visit(LogicalPlan node) {
        node.visitReads(this);
        return TreeWalk.CONTINUE;
    }

    @Override
    public void clear() {
        distinct.clear();
        failedComparisons = 0;
        matcher.clear();
        replacements.clear();
    }

    @Override
    public String getName() {
        return "sub-query merge";
    }

    @Override
    public int visitColumnId(int columnId, int position) {
        return columnId;
    }

    @Override
    public BoundExpression visitExpression(BoundExpression expression) {
        expression.walk(reads);
        return expression;
    }

    private Subquery find(CursorExpression cursor) {
        final Subquery subquery = cursor.getSubquery();
        if (!subquery.isStable() || subquery.isCorrelated() || SqlExecutionRequirements.isObservedIncludingSubqueries(cursor)) {
            return subquery;
        }
        for (int i = 0, n = distinct.size(); i < n && failedComparisons < MAX_FAILED_COMPARISONS; i++) {
            matcher.clear();
            if (matcher.isSame(distinct.getQuick(i), subquery)) {
                // the scans that stay check the permission on every column that the query names in the others
                matcher.replaceOthers();
                return distinct.getQuick(i);
            }
            failedComparisons++;
        }
        distinct.add(subquery);
        return subquery;
    }

    private TreeWalk visitRead(BoundExpression expression) {
        if (expression instanceof CursorExpression cursor) {
            Subquery replacement = replacements.get(cursor.getSubquery());
            if (replacement == null) {
                replacement = find(cursor);
                replacements.put(cursor.getSubquery(), replacement);
            }
            cursor.setSubquery(replacement);
        }
        return TreeWalk.CONTINUE;
    }
}
