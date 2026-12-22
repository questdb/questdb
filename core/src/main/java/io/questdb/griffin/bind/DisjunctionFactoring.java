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
    // the end of the terms of each branch in branchTerms
    private final IntList branchEnds = new IntList();
    // the terms of each branch of the disjunction being factored, branch after branch
    private final ObjList<ExpressionNode> branchTerms = new ObjList<>();
    // the conjuncts every branch holds
    private final ObjList<ExpressionNode> common = new ObjList<>();
    // the conjuncts of the WHERE clause being rewritten
    private final ObjList<ExpressionNode> conjuncts = new ObjList<>();
    private final BindContext ctx;
    // the common conjuncts that key the join while the branches keep them
    private final ObjList<ExpressionNode> implied = new ObjList<>();
    private final JoinBinder joinBinder;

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
            ExpressionNode rewritten = null;
            boolean isChanged = false;
            for (int i = 0, n = conjuncts.size(); i < n; i++) {
                final ExpressionNode conjunct = conjuncts.getQuick(i);
                final ExpressionNode factored = isOr(conjunct) ? factor(conjunct, join, inputAlias, executionContext) : null;
                isChanged |= factored != null;
                rewritten = ctx.combinePredicates(rewritten, factored != null ? factored : conjunct);
            }
            return isChanged ? rewritten : where;
        } finally {
            conjuncts.clear();
            clearBranches();
        }
    }

    private static void collectConjuncts(ExpressionNode node, ObjList<ExpressionNode> conjuncts) {
        if (node.isAnd()) {
            collectConjuncts(node.lhs, conjuncts);
            collectConjuncts(node.rhs, conjuncts);
        } else {
            conjuncts.add(node);
        }
    }

    /**
     * Whether every bind variable {@code node} reads has a type, so that binding the node gives none of them one.
     */
    private static boolean hasTypedVariables(ExpressionNode node, @Nullable BindVariableService variables) throws SqlException {
        if (node == null) {
            return true;
        }
        if (node.type == ExpressionNode.BIND_VARIABLE) {
            return variables != null && (node.token.charAt(0) == ':' ? variables.getFunction(node.token)
                    : variables.getFunction(FunctionResolver.bindVariableIndex(node.position, node.token))) != null;
        }
        for (int i = 0, n = node.operandCount(); i < n; i++) {
            if (!hasTypedVariables(node.operandAt(i), variables)) {
                return false;
            }
        }
        return true;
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
        if (node.type == ExpressionNode.QUERY || node.windowExpression != null
                || (node.type == ExpressionNode.FUNCTION || node.type == ExpressionNode.OPERATION) && ctx.functionFactoryCache.isVolatile(node.token)) {
            return false;
        }
        for (int i = 0, n = node.operandCount(); i < n; i++) {
            if (!canMove(node.operandAt(i))) {
                return false;
            }
        }
        return true;
    }

    private void clearBranches() {
        branchTerms.clear();
        branchEnds.clear();
        common.clear();
        implied.clear();
    }

    private void collectBranches(ExpressionNode node) {
        if (isOr(node)) {
            collectBranches(node.lhs);
            collectBranches(node.rhs);
        } else {
            collectConjuncts(node, branchTerms);
            branchEnds.add(branchTerms.size());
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
        ExpressionNode factored = null;
        // C OR (C AND B) is C: the disjunction stays whole after its factors, which still bind B
        final boolean isWhole = common.size() == 0 || hasCommonBranch();
        for (int i = 0, n = common.size(); i < n; i++) {
            final ExpressionNode term = common.getQuick(i);
            factored = ctx.combinePredicates(factored, isWhole ? ExpressionNode.deepClone(ctx.bindingExpressions, term) : term);
        }
        for (int i = 0, n = implied.size(); i < n; i++) {
            factored = ctx.combinePredicates(factored, ExpressionNode.deepClone(ctx.bindingExpressions, implied.getQuick(i)));
        }
        return factored == null ? null : ctx.combinePredicates(factored, isWhole ? disjunction : rest(disjunction));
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

    /**
     * The disjunction of the terms of each branch that are not common.
     */
    private ExpressionNode rest(ExpressionNode disjunction) {
        ExpressionNode rest = null;
        for (int b = 0, n = branchEnds.size(); b < n; b++) {
            ExpressionNode conjunction = null;
            for (int i = branchStart(b), end = branchEnds.getQuick(b); i < end; i++) {
                final ExpressionNode term = branchTerms.getQuick(i);
                if (!isPresent(common, 0, common.size(), term)) {
                    conjunction = ctx.combinePredicates(conjunction, term);
                }
            }
            rest = rest == null ? conjunction
                    : ctx.binaryNode(ExpressionNode.OPERATION, disjunction.token, disjunction.precedence, rest, conjunction, disjunction.position);
        }
        return rest;
    }
}
