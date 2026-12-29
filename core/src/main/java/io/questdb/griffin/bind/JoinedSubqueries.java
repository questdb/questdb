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
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;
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
    private static final int PENDING_NESTED = 4;
    // states: a nested IN (query) resolved into a pre-bound mark-join VALUE sub-query
    private static final int RESOLVED_NESTED = 5;
    // kinds
    private static final int SEMI = 0;
    private static final int VALUE = 2;
    // the conjunct of the clause that is the predicate, or its negation, or that reads the value sub-query
    private final ObjList<ExpressionNode> conjuncts = new ObjList<>();
    // the bound value an IN predicate looks up, null until bound and for any other sub-query
    private final ObjList<BoundExpression> boundInValues = new ObjList<>();
    private final BindContext ctx;
    // the short-circuit boolean guard under which a nested IN / EXISTS evaluates, or null when unguarded
    private final ObjList<ExpressionNode> guards = new ObjList<>();
    private final IntList kinds = new IntList();
    private final ObjectPool<QueryModel> markModels = new ObjectPool<>(QueryModel.FACTORY, 4);
    // the predicate, or the query node of a value sub-query
    private final ObjList<ExpressionNode> nodes = new ObjList<>();
    // the predicate's state: DETACHED, PENDING, JOINED or KEPT
    private final IntList states = new IntList();
    // the bound value sub-query, or the bound query of a correlated set filter candidate; null until bound and for any
    // other predicate, whose query binds as the block joins it
    private final ObjList<Subquery> subqueries = new ObjList<>();
    // reusable iterative traversal stacks (avoids JVM stack overflow on deep AND/OR chains)
    private final ObjList<ExpressionNode> andStack = new ObjList<>();
    private final ObjList<ExpressionNode> keptConjuncts = new ObjList<>();
    private final ObjList<ExpressionNode> walkStack = new ObjList<>();
    // immediate AST parent of a VALUE sub-query node, or null for predicates / top-level
    private final ObjList<ExpressionNode> valueParents = new ObjList<>();

    JoinedSubqueries(BindContext ctx) {
        this.ctx = ctx;
    }

    @Override
    public void clear() {
        andStack.clear();
        boundInValues.clear();
        conjuncts.clear();
        guards.clear();
        keptConjuncts.clear();
        kinds.clear();
        markModels.clear();
        nodes.clear();
        states.clear();
        subqueries.clear();
        valueParents.clear();
        walkStack.clear();
    }

    /**
     * Collects the sub-queries that the clause reads as values, in the order the clause binds them, each once: any
     * sub-query but an operand of IN and the query of EXISTS, which bind as cursors. The clause keeps them.
     */
    void collectValues(@Nullable ExpressionNode where) {
        if (where == null || !hasQuery(where)) {
            return;
        }
        if (!ctx.functionBinder.isIntrinsicConjunction(where)) {
            collectValues(where, where, null);
            return;
        }
        final int mark = walkStack.size();
        walkStack.add(where);
        try {
            while (walkStack.size() > mark) {
                final ExpressionNode cur = popWalk();
                if (cur == null) {
                    continue;
                }
                if (ctx.functionBinder.isIntrinsicConjunction(cur)) {
                    walkStack.add(cur.rhs);
                    walkStack.add(cur.lhs);
                } else {
                    collectValues(cur, cur, null);
                }
            }
        } finally {
            walkStack.setPos(mark);
        }
    }

    /**
     * Makes the value sub-query {@code query} the first of those its conjunct reads, which start at {@code first}, see
     * {@link #isFirstOfConjunct}.
     */
    void bindFirst(int first, ExpressionNode query) {
        for (int i = first + 1, n = nodes.size(); i < n && conjuncts.getQuick(i) == conjuncts.getQuick(first); i++) {
            if (nodes.getQuick(i) == query) {
                final ExpressionNode parent = valueParents.getQuick(i);
                nodes.remove(i);
                nodes.insert(first, 1, query);
                valueParents.remove(i);
                valueParents.insert(first, 1, parent);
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
     * in the clause, see {@link #isPending}. When {@code isNestedJoined} is true, predicates nested below OR, NOT, or
     * CASE are also collected for mark-join lowering. The clause is the binder's copy of the model's, which it may
     * restructure.
     */
    @Nullable
    ExpressionNode extract(@Nullable ExpressionNode where, boolean isNestedJoined) {
        if (where == null) {
            return null;
        }
        if (!ctx.functionBinder.isIntrinsicConjunction(where)) {
            return extractSingleConjunct(where, isNestedJoined);
        }
        final int walkMark = walkStack.size();
        final int andMark = andStack.size();
        final int keptMark = keptConjuncts.size();
        walkStack.add(where);
        try {
            while (walkStack.size() > walkMark) {
                final ExpressionNode cur = popWalk();
                if (cur == null) {
                    continue;
                }
                if (ctx.functionBinder.isIntrinsicConjunction(cur)) {
                    andStack.add(cur);
                    walkStack.add(cur.rhs);
                    walkStack.add(cur.lhs);
                } else {
                    final ExpressionNode kept = extractSingleConjunct(cur, isNestedJoined);
                    if (kept != null) {
                        keptConjuncts.add(kept);
                    }
                }
            }
            return rebuildConjunction(andMark, keptMark);
        } finally {
            walkStack.setPos(walkMark);
            andStack.setPos(andMark);
            keptConjuncts.setPos(keptMark);
        }
    }

    private @Nullable ExpressionNode extractSingleConjunct(ExpressionNode conjunct, boolean isNestedJoined) {
        if (isPredicate(conjunct)) {
            return addPredicate(conjunct, conjunct, SEMI);
        }
        if (conjunct.type == ExpressionNode.OPERATION && conjunct.paramCount == 1 && SqlKeywords.isNotKeyword(conjunct.token)
                && conjunct.rhs != null && isPredicate(conjunct.rhs)) {
            return addPredicate(conjunct.rhs, conjunct, ANTI);
        }
        return isNestedJoined ? rewriteNestedPredicates(conjunct, conjunct, null) : conjunct;
    }

    private @Nullable ExpressionNode rebuildConjunction(int andMark, int keptMark) {
        final int keptCount = keptConjuncts.size() - keptMark;
        if (keptCount == 0) {
            return null;
        }
        ExpressionNode acc = keptConjuncts.getQuick(keptMark);
        for (int i = 1; i < keptCount; i++) {
            final ExpressionNode and = andStack.getQuick(andMark + i - 1);
            and.lhs = acc;
            and.rhs = keptConjuncts.getQuick(keptMark + i);
            acc = and;
        }
        return acc;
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
     * The short-circuit boolean guard expression under which a nested predicate evaluates, or null when unguarded.
     */
    @Nullable
    ExpressionNode getGuard(int index) {
        return guards.getQuick(index);
    }

    /**
     * The value an IN predicate looks up in its query, null for EXISTS.
     */
    @Nullable
    ExpressionNode getInValue(int index) {
        final ExpressionNode predicate = nodes.getQuick(index);
        return predicate.paramCount == 2 ? predicate.lhs : null;
    }

    ExpressionNode getNode(int index) {
        return nodes.getQuick(index);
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

    @Nullable
    ExpressionNode getValueParent(int index) {
        return valueParents.getQuick(index);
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
            final int state = states.getQuick(i);
            if (state == PENDING || state == PENDING_NESTED) {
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
        return index == mark
                || !isValue(index - 1)
                || states.getQuick(index - 1) == RESOLVED_NESTED
                || conjuncts.getQuick(index - 1) != conjuncts.getQuick(index);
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
        final int state = states.getQuick(index);
        return state == PENDING || state == PENDING_NESTED;
    }

    /**
     * Whether the predicate is a nested {@code value IN (query)} below OR/NOT/CASE awaiting mark-join resolution.
     */
    boolean isPendingNested(int index) {
        return states.getQuick(index) == PENDING_NESTED;
    }

    /**
     * Whether the predicate is a top-level set filter candidate awaiting {@link #resolve}.
     */
    boolean isPendingTopLevel(int index) {
        return states.getQuick(index) == PENDING;
    }

    /**
     * Whether the sub-query is one a clause reads as a value, see {@link #collectValues}, rather than a predicate.
     */
    boolean isValue(int index) {
        return kinds.getQuick(index) == VALUE;
    }

    QueryModel nextMarkModel(int position) {
        final QueryModel model = markModels.next();
        model.setModelPosition(position);
        return model;
    }

    /**
     * Decides the top-level set filter candidate at {@code index}: the clause keeps it as a filter, or the block joins
     * it, and {@link #detachJoined} then detaches it from the clause.
     */
    void resolve(int index, boolean isKept) {
        assert states.getQuick(index) == PENDING;
        states.setQuick(index, isKept ? KEPT : JOINED);
    }

    /**
     * Marks a nested {@code IN (query)} candidate as kept on the native SYMBOL set-filter path.
     */
    void resolveKept(int index) {
        assert states.getQuick(index) == PENDING_NESTED;
        states.setQuick(index, KEPT);
    }

    /**
     * Replaces a nested {@code IN (query)} candidate in place with {@code 0L < wrappedQuery} backed by the already-bound
     * mark-join {@code markSub} so the query never binds twice.
     */
    void resolveNestedValue(int index, Subquery markSub, QueryModel markModel) {
        assert states.getQuick(index) == PENDING_NESTED;
        final ExpressionNode inNode = nodes.getQuick(index);
        final int pos = inNode.position;
        final int queryPos = inNode.rhs.position;
        final ExpressionNode wrappedQuery = ctx.bindingExpressions.next().of(ExpressionNode.QUERY, null, 0, queryPos);
        wrappedQuery.queryModel = markModel;
        final ExpressionNode zero = ctx.bindingExpressions.next().of(ExpressionNode.CONSTANT, "0L", 0, pos);
        inNode.type = ExpressionNode.OPERATION;
        inNode.token = "<";
        inNode.paramCount = 2;
        inNode.lhs = zero;
        inNode.rhs = wrappedQuery;
        nodes.setQuick(index, wrappedQuery);
        kinds.setQuick(index, VALUE);
        states.setQuick(index, RESOLVED_NESTED);
        subqueries.setQuick(index, markSub);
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
        guards.setPos(mark);
        kinds.setPos(mark);
        nodes.setPos(mark);
        states.setPos(mark);
        subqueries.setPos(mark);
        valueParents.setPos(mark);
    }

    static boolean isExplicitSymbolCast(@Nullable ExpressionNode node) {
        if (node == null || node.paramCount != 2 || node.rhs == null) {
            return false;
        }
        return (node.type == ExpressionNode.OPERATION && Chars.equals(node.token, "::")
                || node.type == ExpressionNode.FUNCTION && SqlKeywords.isCastKeyword(node.token))
                && SqlKeywords.isSymbolKeyword(node.rhs.token);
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

    private void add(
            ExpressionNode node,
            ExpressionNode conjunct,
            int kind,
            int state,
            @Nullable ExpressionNode guard,
            @Nullable ExpressionNode valueParent
    ) {
        boundInValues.add(null);
        conjuncts.add(conjunct);
        guards.add(guard);
        nodes.add(node);
        kinds.add(kind);
        states.add(state);
        subqueries.add(null);
        valueParents.add(valueParent);
    }

    /**
     * Records the predicate, which is {@code conjunct} or its operand, and returns what remains of the conjunct in the
     * clause: the conjunct of a set filter candidate, null for any other predicate.
     */
    @Nullable
    private ExpressionNode addPredicate(ExpressionNode predicate, ExpressionNode conjunct, int kind) {
        final boolean isCandidate = isSetFilterCandidate(predicate);
        add(predicate, conjunct, kind, isCandidate ? PENDING : DETACHED, null, null);
        return isCandidate ? conjunct : null;
    }

    private void collectValues(@Nullable ExpressionNode node, ExpressionNode conjunct, @Nullable ExpressionNode parent) {
        if (node == null) {
            return;
        }
        if (node.type == ExpressionNode.QUERY) {
            for (int i = 0, n = nodes.size(); i < n; i++) {
                if (kinds.getQuick(i) == VALUE && nodes.getQuick(i).queryModel == node.queryModel) {
                    return;
                }
            }
            add(node, conjunct, VALUE, DETACHED, null, parent);
            return;
        }
        if (node.type == ExpressionNode.FUNCTION && SqlKeywords.isExistsKeyword(node.token)) {
            return;
        }
        // a PENDING_NESTED IN binds its own LHS inside JoinBinder.resolveNestedIn(); skip both operands so scalar
        // sub-queries inside its LHS are not also collected and double-bound here
        if (isPendingNestedNode(node)) {
            return;
        }
        // an IN reads a sub-query among its operands as a set, or as a list element, which stays as it binds now
        final boolean isIn = (node.type == ExpressionNode.FUNCTION || node.type == ExpressionNode.SET_OPERATION)
                && SqlKeywords.isInKeyword(node.token);
        for (int i = 0, n = node.operandCount(); i < n; i++) {
            final ExpressionNode operand = node.operandAt(i);
            if (!isIn || operand == null || operand.type != ExpressionNode.QUERY) {
                collectValues(operand, conjunct, node);
            }
        }
    }

    @Nullable
    private ExpressionNode detach(@Nullable ExpressionNode where, int mark) {
        if (where == null) {
            return null;
        }
        if (!ctx.functionBinder.isIntrinsicConjunction(where)) {
            return detachSingleConjunct(where, mark);
        }
        final int walkMark = walkStack.size();
        final int andMark = andStack.size();
        final int keptMark = keptConjuncts.size();
        walkStack.add(where);
        try {
            while (walkStack.size() > walkMark) {
                final ExpressionNode cur = popWalk();
                if (cur == null) {
                    continue;
                }
                if (ctx.functionBinder.isIntrinsicConjunction(cur)) {
                    andStack.add(cur);
                    walkStack.add(cur.rhs);
                    walkStack.add(cur.lhs);
                } else {
                    final ExpressionNode kept = detachSingleConjunct(cur, mark);
                    if (kept != null) {
                        keptConjuncts.add(kept);
                    }
                }
            }
            return rebuildConjunction(andMark, keptMark);
        } finally {
            walkStack.setPos(walkMark);
            andStack.setPos(andMark);
            keptConjuncts.setPos(keptMark);
        }
    }

    private @Nullable ExpressionNode detachSingleConjunct(ExpressionNode conjunct, int mark) {
        for (int i = mark, n = conjuncts.size(); i < n; i++) {
            if (conjuncts.getQuick(i) == conjunct && states.getQuick(i) == JOINED) {
                states.setQuick(i, DETACHED);
                return null;
            }
        }
        return conjunct;
    }

    private ExpressionNode popWalk() {
        final int last = walkStack.size() - 1;
        final ExpressionNode node = walkStack.getQuick(last);
        walkStack.setPos(last);
        return node;
    }

    private boolean isPendingNestedNode(ExpressionNode node) {
        for (int i = nodes.size() - 1; i >= 0; i--) {
            if (states.getQuick(i) == PENDING_NESTED && nodes.getQuick(i) == node) {
                return true;
            }
        }
        return false;
    }

    private boolean hasQuery(@Nullable ExpressionNode root) {
        if (root == null) {
            return false;
        }
        final int mark = walkStack.size();
        walkStack.add(root);
        try {
            while (walkStack.size() > mark) {
                final ExpressionNode cur = popWalk();
                if (cur.type == ExpressionNode.QUERY) {
                    return true;
                }
                if (cur.paramCount < 3) {
                    if (cur.rhs != null) {
                        walkStack.add(cur.rhs);
                    }
                    if (cur.lhs != null) {
                        walkStack.add(cur.lhs);
                    }
                } else {
                    for (int i = cur.args.size() - 1; i >= 0; i--) {
                        final ExpressionNode arg = cur.args.getQuick(i);
                        if (arg != null) {
                            walkStack.add(arg);
                        }
                    }
                }
            }
            return false;
        } finally {
            walkStack.setPos(mark);
        }
    }

    private @Nullable ExpressionNode collectNotPureOrGuard(@Nullable ExpressionNode node, @Nullable ExpressionNode guard, int position) {
        if (node == null) {
            return guard;
        }
        final int mark = walkStack.size();
        walkStack.add(node);
        try {
            while (walkStack.size() > mark) {
                final ExpressionNode cur = popWalk();
                if (cur == null) {
                    continue;
                }
                if (!hasQuery(cur)) {
                    guard = combineAndGuard(guard, makeNot(cloneAst(cur), position), position);
                } else if (cur.type == ExpressionNode.OPERATION && cur.paramCount == 2 && SqlKeywords.isOrKeyword(cur.token)) {
                    walkStack.add(cur.rhs);
                    walkStack.add(cur.lhs);
                } else {
                    // Stop at the first short-circuiting branch that contains a sub-query:
                    // branches to its right may only be safe when that sub-query evaluates false.
                    break;
                }
            }
            return guard;
        } finally {
            walkStack.setPos(mark);
        }
    }

    private @Nullable ExpressionNode collectPureAndGuard(@Nullable ExpressionNode node, @Nullable ExpressionNode guard, int position) {
        if (node == null) {
            return guard;
        }
        final int mark = walkStack.size();
        walkStack.add(node);
        try {
            while (walkStack.size() > mark) {
                final ExpressionNode cur = popWalk();
                if (cur == null) {
                    continue;
                }
                if (!hasQuery(cur)) {
                    guard = combineAndGuard(guard, cloneAst(cur), position);
                } else if (ctx.functionBinder.isIntrinsicConjunction(cur)) {
                    walkStack.add(cur.rhs);
                    walkStack.add(cur.lhs);
                } else {
                    // Stop at the first short-circuiting branch that contains a sub-query:
                    // branches to its right may only be safe when that sub-query evaluates true.
                    break;
                }
            }
            return guard;
        } finally {
            walkStack.setPos(mark);
        }
    }

    private ExpressionNode cloneAst(ExpressionNode node) {
        return ExpressionNode.deepClone(ctx.bindingExpressions, node);
    }

    private ExpressionNode combineAndGuard(@Nullable ExpressionNode existing, ExpressionNode extra, int position) {
        if (existing == null) {
            return extra;
        }
        final ExpressionNode and = ctx.bindingExpressions.next().of(ExpressionNode.OPERATION, "and", 0, position);
        and.paramCount = 2;
        and.lhs = existing;
        and.rhs = extra;
        return and;
    }

    private ExpressionNode makeEq(ExpressionNode left, ExpressionNode right, int position) {
        final ExpressionNode eq = ctx.bindingExpressions.next().of(ExpressionNode.OPERATION, "=", 0, position);
        eq.paramCount = 2;
        eq.lhs = cloneAst(left);
        eq.rhs = cloneAst(right);
        return eq;
    }

    private ExpressionNode makeNot(ExpressionNode operand, int position) {
        final ExpressionNode not = ctx.bindingExpressions.next().of(ExpressionNode.OPERATION, "not", 0, position);
        not.paramCount = 1;
        not.rhs = operand;
        return not;
    }

    /**
     * Records nested {@code EXISTS (Q)} and {@code val IN (Q)} predicates below OR / NOT / CASE inside WHERE as
     * {@link #PENDING_NESTED} along with their short-circuit boolean guard, so {@link JoinBinder} binds each inner
     * query once over the block's bound source schema and lowers them directly into logical mark-join plans.
     */
    private @Nullable ExpressionNode rewriteNestedPredicates(
            @Nullable ExpressionNode node,
            ExpressionNode conjunct,
            @Nullable ExpressionNode guard
    ) {
        if (node == null || node.type == ExpressionNode.QUERY || !hasQuery(node)) {
            return node;
        }
        if (isPredicate(node)) {
            add(node, conjunct, SEMI, PENDING_NESTED, guard != null ? cloneAst(guard) : null, null);
            return node;
        }
        if (node.type == ExpressionNode.OPERATION && node.paramCount == 2 && SqlKeywords.isOrKeyword(node.token)) {
            node.lhs = rewriteNestedPredicates(node.lhs, conjunct, guard);
            final ExpressionNode rhsGuard = collectNotPureOrGuard(node.lhs, guard, node.position);
            node.rhs = rewriteNestedPredicates(node.rhs, conjunct, rhsGuard);
            return node;
        }
        if (ctx.functionBinder.isIntrinsicConjunction(node)) {
            node.lhs = rewriteNestedPredicates(node.lhs, conjunct, guard);
            final ExpressionNode rhsGuard = collectPureAndGuard(node.lhs, guard, node.position);
            node.rhs = rewriteNestedPredicates(node.rhs, conjunct, rhsGuard);
            return node;
        }
        if (node.type == ExpressionNode.FUNCTION && SqlKeywords.isCaseKeyword(node.token)) {
            if (node.paramCount == 2) {
                node.lhs = rewriteNestedPredicates(node.lhs, conjunct, guard);
                final ExpressionNode thenGuard = collectPureAndGuard(node.lhs, guard, node.position);
                node.rhs = rewriteNestedPredicates(node.rhs, conjunct, thenGuard);
                return node;
            }
            if (node.paramCount >= 3 && node.args.size() == node.paramCount) {
                final boolean hasElse = (node.paramCount & 1) == 1;
                final int lim = hasElse ? 0 : -1;
                ExpressionNode branchGuard = guard;
                boolean isBranchGuardOpen = true;
                for (int i = node.paramCount - 1; i > lim; i -= 2) {
                    final ExpressionNode when = rewriteNestedPredicates(node.args.getQuick(i), conjunct, branchGuard);
                    node.args.setQuick(i, when);
                    final ExpressionNode thenGuard = isBranchGuardOpen
                            ? collectPureAndGuard(when, branchGuard, node.position)
                            : branchGuard;
                    node.args.setQuick(i - 1, rewriteNestedPredicates(node.args.getQuick(i - 1), conjunct, thenGuard));
                    if (isBranchGuardOpen) {
                        branchGuard = collectNotPureOrGuard(when, branchGuard, node.position);
                        if (hasQuery(when)) {
                            isBranchGuardOpen = false;
                        }
                    }
                }
                if (hasElse) {
                    node.args.setQuick(0, rewriteNestedPredicates(node.args.getQuick(0), conjunct, branchGuard));
                }
                return node;
            }
        }
        if (node.type == ExpressionNode.FUNCTION && node.paramCount >= 3 && node.args.size() == node.paramCount
                && Chars.equals(node.token, "switch")) {
            final ExpressionNode key = rewriteNestedPredicates(node.args.getQuick(node.paramCount - 1), conjunct, guard);
            node.args.setQuick(node.paramCount - 1, key);
            final boolean isKeyPure = !hasQuery(key);
            final boolean hasElse = (node.paramCount & 1) == 0;
            final int lim = hasElse ? 0 : -1;
            ExpressionNode branchGuard = guard;
            boolean isBranchGuardOpen = isKeyPure;
            for (int i = node.paramCount - 2; i > lim; i -= 2) {
                final ExpressionNode val = rewriteNestedPredicates(node.args.getQuick(i), conjunct, branchGuard);
                node.args.setQuick(i, val);
                final boolean isValPure = !hasQuery(val);
                final ExpressionNode eq = isBranchGuardOpen && isValPure ? makeEq(key, val, node.position) : null;
                final ExpressionNode thenGuard = eq != null ? combineAndGuard(branchGuard, eq, node.position) : branchGuard;
                node.args.setQuick(i - 1, rewriteNestedPredicates(node.args.getQuick(i - 1), conjunct, thenGuard));
                if (isBranchGuardOpen) {
                    if (eq != null) {
                        branchGuard = combineAndGuard(branchGuard, makeNot(cloneAst(eq), node.position), node.position);
                    } else {
                        isBranchGuardOpen = false;
                    }
                }
            }
            if (hasElse) {
                node.args.setQuick(0, rewriteNestedPredicates(node.args.getQuick(0), conjunct, branchGuard));
            }
            return node;
        }
        if (node.paramCount < 3) {
            node.lhs = rewriteNestedPredicates(node.lhs, conjunct, guard);
            node.rhs = rewriteNestedPredicates(node.rhs, conjunct, guard);
        } else {
            for (int i = 0, n = node.args.size(); i < n; i++) {
                node.args.setQuick(i, rewriteNestedPredicates(node.args.getQuick(i), conjunct, guard));
            }
        }
        return node;
    }
}
