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

import io.questdb.cairo.sql.BindVariableService;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlKeywords;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.plan.logical.Fallibility;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Factors the conjuncts that every branch of a disjunction holds out of the WHERE clause of a join, before the binder
 * collects the keys of the join from its conjuncts: {@code (C AND B1) OR (C AND B2)} is {@code C AND (B1 OR B2)} in
 * SQL's three-valued logic. A condition that lists alternative matches, such as {@code (p.k = l.k AND p.brand = 'A' AND
 * l.qty < 10) OR (p.k = l.k AND p.brand = 'B' AND l.qty < 20)}, then keys the join on {@code p.k = l.k}, which the
 * disjunction hides, and a common conjunct over one input filters it. When a branch holds nothing else the disjunction
 * stays whole, as {@code C OR (C AND B)} is {@code C} but binding {@code B} still reports its errors. What the rest of
 * the disjunction implies for one input alone the optimiser derives, as it places the filters of the join.
 * <p>
 * A factor calls no volatile function, which it would evaluate once where the branches evaluate it once each, and holds
 * no sub-query and no window, which bind once per occurrence. Nor does factoring evaluate a term that may fail on a row,
 * see {@link Fallibility#mayFailOnColumnValue}, on a row where the terms written before it in each branch did not lead
 * to it. Where a term of the disjunction may fail:
 * <ul>
 *     <li>the common terms that lead every branch, which every row reads first, still factor out;</li>
 *     <li>a later common term that equates columns of two inputs becomes a conjunct ahead of the disjunction, to key the
 *     join, and stays in the branches too, where it guards the terms after it;</li>
 *     <li>every other common term stays in the branches alone.</li>
 * </ul>
 */
final class DisjunctionFactoring {
    // the most branches combineDisjunction() chains before splitting in halves to bound tree depth
    private static final int MAX_DISJUNCTION_CHAIN = 16;
    // the end of the terms of each branch in branchTerms
    private final IntList branchEnds = new IntList();
    // non-common terms of a single branch while building rest()
    private final ObjList<ExpressionNode> branchRest = new ObjList<>();
    // the terms of each branch of the disjunction being factored, branch after branch
    private final ObjList<ExpressionNode> branchTerms = new ObjList<>();
    // the conjuncts every branch holds
    private final ObjList<ExpressionNode> common = new ObjList<>();
    // the conjuncts of the WHERE clause being rewritten
    private final ObjList<ExpressionNode> conjuncts = new ObjList<>();
    private final BindContext ctx;
    // terms of the factored conjunction for a single disjunction
    private final ObjList<ExpressionNode> factoredTerms = new ObjList<>();
    // the common conjuncts that key the join while the branches keep them
    private final ObjList<ExpressionNode> implied = new ObjList<>();
    private final JoinBinder joinBinder;
    // reduced branches for rest()
    private final ObjList<ExpressionNode> restBranches = new ObjList<>();
    // explicit traversal stack so deep AND/OR chains never overflow the JVM stack
    private final ObjList<ExpressionNode> workStack = new ObjList<>();

    DisjunctionFactoring(BindContext ctx, JoinBinder joinBinder) {
        this.ctx = ctx;
        this.joinBinder = joinBinder;
    }

    /**
     * The WHERE clause {@code where} of {@code join}, with each of its conjuncts that is a disjunction replaced by the
     * conjuncts the disjunction factors into, see the class, or {@code where} itself when none factors.
     * {@code inputAlias}: the alias of the sources, by which the clause names their columns too.
     */
    @Nullable ExpressionNode rewrite(@Nullable ExpressionNode where, JoinPlan join, CharSequence inputAlias, SqlExecutionContext executionContext) {
        if (where == null || join.getInputs().size() < 2) {
            return where;
        }
        try {
            collectConjuncts(where, conjuncts);
            boolean isChanged = false;
            for (int i = 0, n = conjuncts.size(); i < n; i++) {
                final ExpressionNode conjunct = conjuncts.getQuick(i);
                final ExpressionNode factored = isOr(conjunct) ? factor(conjunct, join, inputAlias, executionContext) : null;
                if (factored != null) {
                    isChanged = true;
                    conjuncts.setQuick(i, factored);
                }
            }
            return isChanged ? ctx.combinePredicates(conjuncts, 0) : where;
        } finally {
            conjuncts.clear();
            clearBranches();
        }
    }

    private static boolean isOr(ExpressionNode node) {
        return node.type == ExpressionNode.OPERATION && node.paramCount == 2 && SqlKeywords.isOrKeyword(node.token);
    }

    private static boolean isPresent(ObjList<ExpressionNode> terms, int lo, int hi, ExpressionNode term) {
        for (int i = lo; i < hi; i++) {
            if (ExpressionNode.compareNodesExact(terms.getQuick(i), term)) {
                return true;
            }
        }
        return false;
    }

    private void collectConjuncts(ExpressionNode node, ObjList<ExpressionNode> out) {
        final int base = workStack.size();
        workStack.add(node);
        while (workStack.size() > base) {
            final ExpressionNode cur = workStack.getQuick(workStack.size() - 1);
            workStack.setPos(workStack.size() - 1);
            if (cur.isAnd()) {
                workStack.add(cur.rhs);
                workStack.add(cur.lhs);
            } else {
                out.add(cur);
            }
        }
    }

    /**
     * Whether every bind variable {@code node} reads has a type, so that binding the node gives none of them one.
     */
    private boolean hasTypedVariables(ExpressionNode node, @Nullable BindVariableService variables) throws SqlException {
        if (node == null) {
            return true;
        }
        final int base = workStack.size();
        workStack.add(node);
        try {
            while (workStack.size() > base) {
                final ExpressionNode cur = workStack.getQuick(workStack.size() - 1);
                workStack.setPos(workStack.size() - 1);
                if (cur == null) {
                    continue;
                }
                if (cur.type == ExpressionNode.BIND_VARIABLE) {
                    final boolean isTyped = variables != null && (cur.token.charAt(0) == ':' ? variables.getFunction(cur.token)
                            : variables.getFunction(FunctionResolver.bindVariableIndex(cur.position, cur.token))) != null;
                    if (!isTyped) {
                        return false;
                    }
                } else {
                    for (int i = cur.operandCount() - 1; i >= 0; i--) {
                        final ExpressionNode op = cur.operandAt(i);
                        if (op != null) {
                            workStack.add(op);
                        }
                    }
                }
            }
            return true;
        } finally {
            workStack.setPos(base);
        }
    }

    private int branchStart(int branch) {
        return branch == 0 ? 0 : branchEnds.getQuick(branch - 1);
    }

    /**
     * Whether a term can move out of its branch: it calls no volatile function and holds no sub-query and no window.
     */
    private boolean canMove(ExpressionNode node) {
        if (node == null) {
            return true;
        }
        final int base = workStack.size();
        workStack.add(node);
        try {
            while (workStack.size() > base) {
                final ExpressionNode cur = workStack.getQuick(workStack.size() - 1);
                workStack.setPos(workStack.size() - 1);
                if (cur == null) {
                    continue;
                }
                if (cur.type == ExpressionNode.QUERY || cur.windowExpression != null
                        || (cur.type == ExpressionNode.FUNCTION || cur.type == ExpressionNode.OPERATION) && ctx.functionFactoryCache.isVolatile(cur.token)) {
                    return false;
                }
                for (int i = cur.operandCount() - 1; i >= 0; i--) {
                    final ExpressionNode op = cur.operandAt(i);
                    if (op != null) {
                        workStack.add(op);
                    }
                }
            }
            return true;
        } finally {
            workStack.setPos(base);
        }
    }

    private void clearBranches() {
        branchTerms.clear();
        branchEnds.clear();
        branchRest.clear();
        common.clear();
        factoredTerms.clear();
        implied.clear();
        restBranches.clear();
        workStack.clear();
    }

    private void collectBranches(ExpressionNode node) {
        final int base = workStack.size();
        workStack.add(node);
        while (workStack.size() > base) {
            final ExpressionNode cur = workStack.getQuick(workStack.size() - 1);
            workStack.setPos(workStack.size() - 1);
            if (isOr(cur)) {
                workStack.add(cur.rhs);
                workStack.add(cur.lhs);
            } else {
                collectConjuncts(cur, branchTerms);
                branchEnds.add(branchTerms.size());
            }
        }
    }

    /**
     * The conjunction that the disjunction {@code disjunction} factors into, or null when it factors into nothing but
     * itself. It builds nodes only for a disjunction that factors.
     */
    private @Nullable ExpressionNode factor(ExpressionNode disjunction, JoinPlan join, CharSequence inputAlias, SqlExecutionContext executionContext) {
        clearBranches();
        collectBranches(disjunction);
        for (int i = 0, n = branchEnds.getQuick(0); i < n; i++) {
            final ExpressionNode term = branchTerms.getQuick(i);
            if (canMove(term) && !isPresent(common, 0, common.size(), term) && isInEveryBranch(term)) {
                common.add(term);
            }
        }
        if (common.size() == 0) {
            return null;
        }
        keepGuards(join, inputAlias, executionContext);
        factoredTerms.clear();
        // C OR (C AND B) is C: the disjunction stays whole after its factors, which still bind B
        final boolean isWhole = common.size() == 0 || hasCommonBranch();
        for (int i = 0, n = common.size(); i < n; i++) {
            final ExpressionNode term = common.getQuick(i);
            factoredTerms.add(isWhole ? ExpressionNode.deepClone(ctx.bindingExpressions, term) : term);
        }
        for (int i = 0, n = implied.size(); i < n; i++) {
            factoredTerms.add(ExpressionNode.deepClone(ctx.bindingExpressions, implied.getQuick(i)));
        }
        if (factoredTerms.size() == 0) {
            return null;
        }
        factoredTerms.add(isWhole ? disjunction : rest(disjunction));
        return ctx.combinePredicates(factoredTerms, 0);
    }

    /**
     * Whether a branch of the disjunction holds only common terms.
     */
    private boolean hasCommonBranch() {
        for (int b = 0, n = branchEnds.size(); b < n; b++) {
            boolean isCommon = true;
            for (int i = branchStart(b), end = branchEnds.getQuick(b); i < end && isCommon; i++) {
                isCommon = isPresent(common, 0, common.size(), branchTerms.getQuick(i));
            }
            if (isCommon) {
                return true;
            }
        }
        return false;
    }

    private boolean isInEveryBranch(ExpressionNode term) {
        for (int b = 1, n = branchEnds.size(); b < n; b++) {
            if (!isPresent(branchTerms, branchStart(b), branchEnds.getQuick(b), term)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether common term {@code index} stands at the same place in every branch, after {@code index} other common ones.
     */
    private boolean isLeading(int index) {
        for (int b = 0, n = branchEnds.size(); b < n; b++) {
            if (!ExpressionNode.compareNodesExact(branchTerms.getQuick(branchStart(b) + index), common.getQuick(index))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Leaves in {@link #common} only the terms that lead every branch, and moves those of the others that can key the
     * join to {@link #implied}, when a term of the disjunction may fail and others stand between the common ones.
     */
    private void keepGuards(JoinPlan join, CharSequence inputAlias, SqlExecutionContext executionContext) {
        int leading = 0;
        while (leading < common.size() && isLeading(leading)) {
            leading++;
        }
        if (leading == common.size()) {
            return;
        }
        boolean isInfallible = true;
        for (int i = 0, n = branchTerms.size(); i < n && isInfallible; i++) {
            isInfallible = !mayFail(branchTerms.getQuick(i), join, inputAlias, executionContext);
        }
        if (isInfallible) {
            return;
        }
        for (int i = leading, n = common.size(); i < n; i++) {
            if (joinBinder.isInputEquality(common.getQuick(i), join)) {
                implied.add(common.getQuick(i));
            }
        }
        common.setPos(leading);
    }

    /**
     * Whether evaluating the term may fail on a row, which its types decide, so the term binds to tell. Binding a term
     * with a sub-query or a bind variable without a type would change how the clause binds, so such a term counts as one
     * that may fail, as does one that does not bind, whose error binding the clause reports.
     */
    private boolean mayFail(ExpressionNode term, JoinPlan join, CharSequence inputAlias, SqlExecutionContext executionContext) {
        try {
            return !canMove(term) || !hasTypedVariables(term, executionContext.getBindVariableService())
                    || Fallibility.mayFailOnColumnValue(ctx.functionBinder.bind(term, join.getOutput(), inputAlias, executionContext));
        } catch (SqlException e) {
            return true;
        }
    }

    private ExpressionNode combineDisjunction(ObjList<ExpressionNode> branches, int lo, int hi, ExpressionNode template) {
        if (hi - lo > MAX_DISJUNCTION_CHAIN) {
            final int mid = (lo + hi) >>> 1;
            final ExpressionNode left = combineDisjunction(branches, lo, mid, template);
            final ExpressionNode right = combineDisjunction(branches, mid, hi, template);
            return ctx.binaryNode(ExpressionNode.OPERATION, template.token, template.precedence, left, right, template.position);
        }
        ExpressionNode chain = branches.getQuick(lo);
        for (int i = lo + 1; i < hi; i++) {
            chain = ctx.binaryNode(ExpressionNode.OPERATION, template.token, template.precedence, chain, branches.getQuick(i), template.position);
        }
        return chain;
    }

    /**
     * The disjunction of the terms of each branch that are not common, balanced to O(log n) depth.
     */
    private ExpressionNode rest(ExpressionNode disjunction) {
        restBranches.clear();
        for (int b = 0, n = branchEnds.size(); b < n; b++) {
            branchRest.clear();
            for (int i = branchStart(b), end = branchEnds.getQuick(b); i < end; i++) {
                final ExpressionNode term = branchTerms.getQuick(i);
                if (!isPresent(common, 0, common.size(), term)) {
                    branchRest.add(term);
                }
            }
            restBranches.add(ctx.combinePredicates(branchRest, 0));
        }
        return combineDisjunction(restBranches, 0, restBranches.size(), disjunction);
    }
}
