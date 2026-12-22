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

import io.questdb.griffin.SqlKeywords;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.QueryModel;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.Subquery;
import io.questdb.std.IntList;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The sub-queries of the WHERE clauses being bound that their blocks may join as steps, stacked by the blocks being
 * bound. {@link #extract} detaches the sub-query predicates from a clause: the conjuncts {@code EXISTS (query)} and
 * {@code value IN (query)}, and their negations, which join as SEMI and ANTI steps, see
 * {@link io.questdb.griffin.plan.logical.JoinKind#isFiltering}. It leaves {@code column IN (query)} and its negation in
 * the clause as set filter candidates until the block's sources bind, see {@link #resolve}: over a SYMBOL column, a
 * query that reads no column of the block is a set that the filter translates into the column's symbol keys, which a
 * scan may read through an index, so the clause keeps it; the block joins any other candidate, and
 * {@link #detachJoined} detaches it from the clause. {@link #collectValues} collects the sub-queries the clause reads
 * as values, which a dependent LEFT step joins when they read a column of the block, see
 * {@link Subquery#isCorrelated}; the clause keeps them. The join of the block binds the sub-queries from the mark it
 * took before, see {@link JoinBinder}, and truncates the stack back to it. A predicate elsewhere, such as an operand of
 * OR, stays in its clause and binds as an expression, as does a value sub-query that reads no column of the block.
 */
final class JoinedSubqueries implements Mutable {
    // kinds
    private static final int ANTI = 1;
    // states: a predicate the block joins, which the clause no longer holds, and any value sub-query
    private static final int DETACHED = 0;
    // states: a set filter candidate the block joins, which the clause holds until detachJoined() detaches it
    private static final int JOINED = 2;
    // states: a set filter candidate the clause keeps as a filter
    private static final int KEPT = 3;
    // states: a set filter candidate the clause holds until resolve() decides it
    private static final int PENDING = 1;
    // kinds
    private static final int SEMI = 0;
    private static final int VALUE = 2;
    // the conjunct of the clause that is the predicate, or its negation, or that reads the value sub-query
    private final ObjList<ExpressionNode> conjuncts = new ObjList<>();
    // the bound value an IN predicate looks up, null until bound and for any other sub-query
    private final ObjList<BoundExpression> boundInValues = new ObjList<>();
    private final BindContext ctx;
    private final IntList kinds = new IntList();
    // the predicate, or the query node of a value sub-query
    private final ObjList<ExpressionNode> nodes = new ObjList<>();
    // the predicate's state: DETACHED, PENDING, JOINED or KEPT
    private final IntList states = new IntList();
    // the bound value sub-query, or the bound query of a correlated set filter candidate; null until bound and for any
    // other predicate, whose query binds as the block joins it
    private final ObjList<Subquery> subqueries = new ObjList<>();

    JoinedSubqueries(BindContext ctx) {
        this.ctx = ctx;
    }

    @Override
    public void clear() {
        boundInValues.clear();
        conjuncts.clear();
        kinds.clear();
        nodes.clear();
        states.clear();
        subqueries.clear();
    }

    /**
     * Collects the sub-queries that the clause reads as values, in the order the clause binds them, each once: any
     * sub-query but an operand of IN and the query of EXISTS, which bind as cursors. The clause keeps them.
     */
    void collectValues(@Nullable ExpressionNode where) {
        if (where != null && ctx.functionBinder.isIntrinsicConjunction(where)) {
            collectValues(where.lhs);
            collectValues(where.rhs);
        } else {
            collectValues(where, where);
        }
    }

    /**
     * Makes the value sub-query {@code query} the first of those its conjunct reads, which start at {@code first}, see
     * {@link #isFirstOfConjunct}.
     */
    void bindFirst(int first, ExpressionNode query) {
        for (int i = first + 1, n = nodes.size(); i < n && conjuncts.getQuick(i) == conjuncts.getQuick(first); i++) {
            if (nodes.getQuick(i) == query) {
                nodes.remove(i);
                nodes.insert(first, 1, query);
                return;
            }
        }
    }

    /**
     * Detaches from the clause the set filter candidates from the mark on that {@link #resolve} joins, and returns the
     * clause the other conjuncts make, null when none is left. The clause is the binder's copy of the model's, which
     * it may restructure.
     */
    @Nullable
    ExpressionNode detachJoined(@Nullable ExpressionNode where, int mark) {
        for (int i = mark, n = states.size(); i < n; i++) {
            if (states.getQuick(i) == JOINED) {
                return detach(where, mark);
            }
        }
        return where;
    }

    /**
     * Detaches the sub-query predicates among the conjuncts of the clause, in their written order, and returns the
     * clause the other conjuncts make, null when none is left. It records each, and leaves the set filter candidates
     * in the clause, see {@link #isPending}. The clause is the binder's copy of the model's, which it may restructure.
     */
    @Nullable
    ExpressionNode extract(@Nullable ExpressionNode where) {
        if (where == null) {
            return null;
        }
        if (ctx.functionBinder.isIntrinsicConjunction(where)) {
            final ExpressionNode left = extract(where.lhs);
            final ExpressionNode right = extract(where.rhs);
            if (left == null || right == null) {
                return left == null ? right : left;
            }
            where.lhs = left;
            where.rhs = right;
            return where;
        }
        if (isPredicate(where)) {
            return addPredicate(where, where, SEMI);
        }
        if (where.type == ExpressionNode.OPERATION && where.paramCount == 1 && SqlKeywords.isNotKeyword(where.token)
                && where.rhs != null && isPredicate(where.rhs)) {
            return addPredicate(where.rhs, where, ANTI);
        }
        return where;
    }

    /**
     * The bound value an IN predicate looks up in its query, see {@link #setBoundInValue}, null for EXISTS.
     */
    @Nullable
    BoundExpression getBoundInValue(int index) {
        assert boundInValues.getQuick(index) != null || getInValue(index) == null : "IN value before the join binds it";
        return boundInValues.getQuick(index);
    }

    /**
     * The conjunct of the clause that is the predicate, or its negation, or that reads the value sub-query.
     */
    ExpressionNode getConjunct(int index) {
        return conjuncts.getQuick(index);
    }

    /**
     * The value an IN predicate looks up in its query, null for EXISTS.
     */
    @Nullable
    ExpressionNode getInValue(int index) {
        final ExpressionNode predicate = nodes.getQuick(index);
        return predicate.paramCount == 2 ? predicate.lhs : null;
    }

    int getPosition(int index) {
        return nodes.getQuick(index).position;
    }

    QueryModel getQuery(int index) {
        return getQueryNode(index).queryModel;
    }

    /**
     * The query node of the sub-query, which positions the errors about the query as a whole.
     */
    ExpressionNode getQueryNode(int index) {
        final ExpressionNode node = nodes.getQuick(index);
        return kinds.getQuick(index) == VALUE ? node : node.rhs;
    }

    /**
     * The bound value sub-query, or the bound query of a set filter candidate the block joins, see {@link #setSubquery};
     * null when it has not bound.
     */
    @Nullable
    Subquery getSubquery(int index) {
        return subqueries.getQuick(index);
    }

    /**
     * Whether a sub-query predicate from the mark on joins, see {@link #isJoined}.
     */
    boolean hasPredicates(int mark) {
        for (int i = mark, n = kinds.size(); i < n; i++) {
            if (isJoined(i)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether a set filter candidate from the mark on waits for {@link #resolve}.
     */
    boolean hasPending(int mark) {
        for (int i = mark, n = states.size(); i < n; i++) {
            if (states.getQuick(i) == PENDING) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether the clauses read a value sub-query from the mark on.
     */
    boolean hasValues(int mark) {
        for (int i = mark, n = kinds.size(); i < n; i++) {
            if (kinds.getQuick(i) == VALUE) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether the predicate is negated: NOT EXISTS and NOT IN join as ANTI steps.
     */
    boolean isAnti(int index) {
        return kinds.getQuick(index) == ANTI;
    }

    /**
     * Whether the value sub-query at {@code index} is the first of those from {@code mark} on that its conjunct reads.
     */
    boolean isFirstOfConjunct(int index, int mark) {
        return index == mark || !isValue(index - 1) || conjuncts.getQuick(index - 1) != conjuncts.getQuick(index);
    }

    /**
     * Whether the block joins the sub-query predicate as a step: any predicate but a set filter candidate that waits
     * for {@link #resolve} or that the clause keeps.
     */
    boolean isJoined(int index) {
        final int state = states.getQuick(index);
        return kinds.getQuick(index) != VALUE && (state == DETACHED || state == JOINED);
    }

    /**
     * Whether the predicate is a set filter candidate that waits for {@link #resolve}: {@code column IN (query)} or its
     * negation, which the clause holds.
     */
    boolean isPending(int index) {
        return states.getQuick(index) == PENDING;
    }

    /**
     * Whether the sub-query is one a clause reads as a value, see {@link #collectValues}, rather than a predicate.
     */
    boolean isValue(int index) {
        return kinds.getQuick(index) == VALUE;
    }

    /**
     * Decides the set filter candidate at {@code index}: the clause keeps it as a filter, or the block joins it, and
     * {@link #detachJoined} then detaches it from the clause.
     */
    void resolve(int index, boolean isKept) {
        assert states.getQuick(index) == PENDING;
        states.setQuick(index, isKept ? KEPT : JOINED);
    }

    void setBoundInValue(int index, BoundExpression value) {
        boundInValues.setQuick(index, value);
    }

    void setSubquery(int index, Subquery subquery) {
        subqueries.setQuick(index, subquery);
    }

    int size() {
        return nodes.size();
    }

    void truncate(int mark) {
        boundInValues.setPos(mark);
        conjuncts.setPos(mark);
        kinds.setPos(mark);
        nodes.setPos(mark);
        states.setPos(mark);
        subqueries.setPos(mark);
    }

    private static boolean isPredicate(ExpressionNode node) {
        if (node.type != ExpressionNode.FUNCTION || node.rhs == null || node.rhs.type != ExpressionNode.QUERY) {
            return false;
        }
        return node.paramCount == 1 && SqlKeywords.isExistsKeyword(node.token)
                || node.paramCount == 2 && SqlKeywords.isInKeyword(node.token) && node.lhs != null;
    }

    /**
     * Whether the predicate may filter as a set rather than join, see {@link #resolve}: {@code column IN (query)}.
     */
    private static boolean isSetFilterCandidate(ExpressionNode predicate) {
        return predicate.paramCount == 2 && predicate.lhs.type == ExpressionNode.LITERAL;
    }

    private void add(ExpressionNode node, ExpressionNode conjunct, int kind, int state) {
        boundInValues.add(null);
        conjuncts.add(conjunct);
        nodes.add(node);
        kinds.add(kind);
        states.add(state);
        subqueries.add(null);
    }

    /**
     * Records the predicate, which is {@code conjunct} or its operand, and returns what remains of the conjunct in the
     * clause: the conjunct of a set filter candidate, null for any other predicate.
     */
    @Nullable
    private ExpressionNode addPredicate(ExpressionNode predicate, ExpressionNode conjunct, int kind) {
        final boolean isCandidate = isSetFilterCandidate(predicate);
        add(predicate, conjunct, kind, isCandidate ? PENDING : DETACHED);
        return isCandidate ? conjunct : null;
    }

    private void collectValues(@Nullable ExpressionNode node, ExpressionNode conjunct) {
        if (node == null) {
            return;
        }
        if (node.type == ExpressionNode.QUERY) {
            for (int i = 0, n = nodes.size(); i < n; i++) {
                if (kinds.getQuick(i) == VALUE && nodes.getQuick(i).queryModel == node.queryModel) {
                    return;
                }
            }
            add(node, conjunct, VALUE, DETACHED);
            return;
        }
        if (node.type == ExpressionNode.FUNCTION && SqlKeywords.isExistsKeyword(node.token)) {
            return;
        }
        // an IN reads a sub-query among its operands as a set, or as a list element, which stays as it binds now
        final boolean isIn = (node.type == ExpressionNode.FUNCTION || node.type == ExpressionNode.SET_OPERATION)
                && SqlKeywords.isInKeyword(node.token);
        for (int i = 0, n = node.operandCount(); i < n; i++) {
            final ExpressionNode operand = node.operandAt(i);
            if (!isIn || operand == null || operand.type != ExpressionNode.QUERY) {
                collectValues(operand, conjunct);
            }
        }
    }

    @Nullable
    private ExpressionNode detach(@Nullable ExpressionNode where, int mark) {
        if (where == null) {
            return null;
        }
        if (ctx.functionBinder.isIntrinsicConjunction(where)) {
            final ExpressionNode left = detach(where.lhs, mark);
            final ExpressionNode right = detach(where.rhs, mark);
            if (left == null || right == null) {
                return left == null ? right : left;
            }
            where.lhs = left;
            where.rhs = right;
            return where;
        }
        for (int i = mark, n = conjuncts.size(); i < n; i++) {
            if (conjuncts.getQuick(i) == where && states.getQuick(i) == JOINED) {
                states.setQuick(i, DETACHED);
                return null;
            }
        }
        return where;
    }
}
