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

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.ComparisonOperator;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.Fallibility;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanExpressionVisitor;
import io.questdb.griffin.plan.logical.PlanRewriter;
import io.questdb.std.IntIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.Uuid;

/**
 * Merges the tests of one value against constants into one list, for the batch engine: {@code k = 1 OR k = 2 OR
 * k IN (3, 4)} into {@code k IN (1, 2, 3, 4)}, and {@code k != 1 AND k != 2} into {@code k NOT IN (1, 2)}. A list costs
 * one look-up however many constants it has, evaluates its value once, and the planning of access paths reads it as one
 * condition. The list takes the place of the first of its tests; the other terms keep their order.
 * <p>
 * Only tests that a list decides alike merge, see {@link #isListed}. Those of a DOUBLE compare within a tolerance and
 * those of a timestamp read a text as an interval, so they stay, as do those of a function that takes the place of the
 * server's own comparison.
 */
final class ValueListMerge implements OptimiserPass, PlanExpressionVisitor {
    private static final int NONE = -1;
    // The columns that the expressions of a plan with several inputs read.
    private final OutputSchema columns = new OutputSchema();
    private final OptimiserContext context;
    // The first test so far of each value, by the hash of the value.
    private final IntIntHashMap heads = new IntIntHashMap();
    // By term, the next test of the same value, or NONE.
    private final IntList next = new IntList();
    private final PlanRewriter plans = this::mergeReads;
    // Rebuilt conjuncts for a single n-ary AND chain, cleared immediately after replaceConjuncts().
    private final ObjList<BoundExpression> rebuiltConjuncts = new ObjList<>();
    private final BoundExpressionRewriter.CallRule rule = this::merge;
    // The terms of the chains being merged, an inner chain above those around it. A term merged into another is null.
    private final ObjList<BoundExpression> terms = new ObjList<>();
    // The error of a binding, which a visit cannot throw.
    private SqlException error;
    // The plan whose expressions the pass visits.
    private LogicalPlan plan;
    private int termIndex;

    ValueListMerge(OptimiserContext context) {
        this.context = context;
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan) throws SqlException {
        return context.isBatch() ? plan.rewriteBottomUp(plans) : plan;
    }

    @Override
    public void clear() {
        columns.clear();
        error = null;
        heads.clear();
        rebuiltConjuncts.clear();
        next.clear();
        plan = null;
        terms.clear();
    }

    @Override
    public String getName() {
        return "value list merge";
    }

    @Override
    public int visitColumnId(int columnId, int position) {
        return columnId;
    }

    @Override
    public BoundExpression visitExpression(BoundExpression expression) {
        return context.getRewriter().replaceCalls(expression, rule);
    }

    /**
     * Whether {@code =} and IN decide alike whether the value {@code key} is the constant.
     */
    private static boolean isListed(BoundExpression key, BoundExpression value) {
        if (!(value instanceof ConstantExpression constant)) {
            return false;
        }
        final short type = ColumnType.tagOf(constant.getDataType());
        return switch (ColumnType.tagOf(key.getDataType())) {
            case ColumnType.BYTE, ColumnType.SHORT -> LogicalPlans.isInteger(type);
            case ColumnType.INT, ColumnType.LONG -> LogicalPlans.isInteger(type) || type == ColumnType.NULL;
            case ColumnType.CHAR -> type == ColumnType.CHAR;
            case ColumnType.IPv4 -> type == ColumnType.IPv4 || ColumnType.isVarcharOrString(type);
            case ColumnType.LONG256 -> type == ColumnType.LONG256;
            case ColumnType.STRING, ColumnType.SYMBOL, ColumnType.VARCHAR -> type == ColumnType.NULL
                    || ColumnType.isSymbolOrStringOrVarchar(type)
                    || type == ColumnType.CHAR && constant.getCharValue() != 0;
            // a text that is no UUID is equal to none, so that its test is false already
            case ColumnType.UUID -> ColumnType.isVarcharOrString(type)
                    || type == ColumnType.UUID && !Uuid.isNull(constant.getLong128Lo(), constant.getLong128Hi());
            default -> false;
        };
    }

    /**
     * The value that the term of a chain of ORs, or of ANDs when {@code isAnd}, tests against constants alone, or null
     * when it does something else or another function than the server's computes it.
     */
    private static BoundExpression keyOf(BoundExpression term, boolean isAnd) {
        if (!(term instanceof FunctionExpression call) || call.isPolicyPredicate() || call.getIntrinsicName().isEmpty()) {
            return null;
        }
        final BoundExpression key;
        if (call.getComparisonOperator() == (isAnd ? ComparisonOperator.NOT_EQUAL : ComparisonOperator.EQUAL)) {
            final int keyIndex = call.argumentAt(0) instanceof ConstantExpression ? 1 : 0;
            key = call.argumentAt(keyIndex);
            if (!isListed(key, call.argumentAt(1 - keyIndex))) {
                return null;
            }
        } else {
            final FunctionExpression list = listOf(call, isAnd);
            if (list == null) {
                return null;
            }
            key = list.argumentAt(0);
            for (int i = 1, n = list.getArgumentCount(); i < n; i++) {
                if (!isListed(key, list.argumentAt(i))) {
                    return null;
                }
            }
        }
        return key instanceof ConstantExpression || key.isVolatile() || SqlExecutionRequirements.isObserved(key) ? null : key;
    }

    /**
     * The IN that the call is, or that it negates when {@code isNegated}, or null.
     */
    private static FunctionExpression listOf(FunctionExpression call, boolean isNegated) {
        if (!isNegated) {
            return call.isMembershipTest() ? call : null;
        }
        return call.isNot() && call.argumentAt(0) instanceof FunctionExpression list
                && list.isMembershipTest() && !list.isPolicyPredicate() && !list.getIntrinsicName().isEmpty() ? list : null;
    }

    /**
     * Adds the constants that the term tests its value against to the arguments of the list.
     */
    private void addValues(FunctionExpression term, boolean isAnd) {
        final ObjList<BoundExpression> arguments = context.getCallArguments();
        if (term.getComparisonOperator() != null) {
            arguments.add(term.argumentAt(term.argumentAt(0) instanceof ConstantExpression ? 0 : 1));
            return;
        }
        final FunctionExpression list = listOf(term, isAnd);
        for (int i = 1, n = list.getArgumentCount(); i < n; i++) {
            arguments.add(list.argumentAt(i));
        }
    }

    private void collectTerms(FunctionExpression chain, boolean isAnd) {
        for (int i = 0, n = chain.getArgumentCount(); i < n; i++) {
            if (chain.argumentAt(i) instanceof FunctionExpression call && (isAnd ? call.isAnd() : call.isOr())) {
                collectTerms(call, isAnd);
            } else {
                terms.add(chain.argumentAt(i));
            }
        }
    }

    /**
     * The columns that the expressions of the plan read. The output of a join lacks those that only its steps read.
     */
    private OutputSchema inputColumns() {
        columns.clear();
        if (plan instanceof JoinPlan join) {
            final ObjList<JoinInput> steps = join.getOrderedInputs();
            for (int i = 0, n = steps.size(); i < n; i++) {
                columns.addColumnsFrom(steps.getQuick(i).getSourceOutput());
            }
            return columns;
        }
        final int inputCount = plan.inputCount();
        if (inputCount == 1) {
            return plan.inputAt(0).getOutput();
        }
        columns.addColumnsFrom(plan.getOutput());
        for (int i = 0; i < inputCount; i++) {
            columns.addMissingColumnsFrom(plan.inputAt(i).getOutput());
        }
        return columns;
    }

    /**
     * Links the terms from {@code base} on that test the same value, and returns whether there are any. Of two values
     * with the same hash the later one gives up its merge, which costs speed alone.
     */
    private boolean linkTerms(int base, boolean isAnd) {
        final int count = terms.size() - base;
        next.setAll(count, NONE);
        heads.clear();
        boolean isLinked = false;
        for (int i = count - 1; i >= 0; i--) {
            final BoundExpression term = terms.getQuick(base + i);
            if (SqlExecutionRequirements.isObserved(term) || term.isVolatile()) {
                // a later test must not move ahead of a term that observes evaluation or varies per call
                heads.clear();
                continue;
            }
            final BoundExpression key = keyOf(term, isAnd);
            if (Fallibility.mayFailOnColumnValue(term)) {
                // a non-adjacent test must not move ahead of a fallible term; adjacent tests of the same key evaluate it anyway
                if (key != null && i + 1 < count) {
                    final BoundExpression nextTerm = terms.getQuick(base + i + 1);
                    final BoundExpression nextKey = !SqlExecutionRequirements.isObserved(nextTerm) && !nextTerm.isVolatile()
                            ? keyOf(nextTerm, isAnd) : null;
                    if (nextKey != null && LogicalPlans.isSameExpression(key, nextKey)) {
                        next.setQuick(i, i + 1);
                        isLinked = true;
                    }
                }
                heads.clear();
                continue;
            }
            if (key == null) {
                continue;
            }
            final int hash = LogicalPlans.hashOf(key) & Integer.MAX_VALUE;
            final int head = heads.get(hash);
            if (head != NONE && LogicalPlans.isSameExpression(key, keyOf(terms.getQuick(base + head), isAnd))) {
                next.setQuick(i, head);
                isLinked = true;
            }
            heads.put(hash, i);
        }
        return isLinked;
    }

    private BoundExpression merge(FunctionExpression call) {
        if (error != null) {
            return call;
        }
        if (!call.isAnd() && !call.isOr()) {
            return null;
        }
        final int base = terms.size();
        try {
            return mergeChain(call, call.isAnd(), base);
        } catch (SqlException e) {
            error = e;
            return call;
        } finally {
            terms.setPos(base);
        }
    }

    private BoundExpression mergeChain(FunctionExpression chain, boolean isAnd, int base) throws SqlException {
        collectTerms(chain, isAnd);
        final int limit = terms.size();
        boolean isChanged = false;
        for (int i = base; i < limit; i++) {
            final BoundExpression original = terms.getQuick(i);
            final BoundExpression visited = visitExpression(original);
            terms.setQuick(i, visited);
            isChanged |= visited != original;
        }
        if (linkTerms(base, isAnd)) {
            for (int i = 0, n = limit - base; i < n; i++) {
                if (terms.getQuick(base + i) != null && next.getQuick(i) != NONE) {
                    terms.setQuick(base + i, newList(base, i, isAnd));
                    isChanged = true;
                }
            }
        }
        if (isAnd) {
            if (!isChanged) {
                return chain;
            }
            rebuiltConjuncts.clear();
            try {
                for (int i = base; i < limit; i++) {
                    rebuiltConjuncts.add(terms.getQuick(i));
                }
                return context.getRewriter().replaceConjuncts(chain, rebuiltConjuncts);
            } finally {
                rebuiltConjuncts.clear();
            }
        }
        termIndex = base;
        return rebuildDisjunction(chain);
    }

    private LogicalPlan mergeReads(LogicalPlan plan) throws SqlException {
        this.plan = plan;
        plan.visitReads(this);
        if (error != null) {
            throw error;
        }
        return plan;
    }

    /**
     * The list of the constants of the term at {@code index} and of those linked to it, which it takes out.
     */
    private BoundExpression newList(int base, int index, boolean isAnd) throws SqlException {
        final ObjList<BoundExpression> arguments = context.getCallArguments();
        final int argumentBase = arguments.size();
        final FunctionExpression first = (FunctionExpression) terms.getQuick(base + index);
        arguments.add(keyOf(first, isAnd));
        addValues(first, isAnd);
        for (int i = next.getQuick(index); i != NONE; i = next.getQuick(i)) {
            addValues((FunctionExpression) terms.getQuick(base + i), isAnd);
            terms.setQuick(base + i, null);
        }
        final OutputSchema input = inputColumns();
        final BoundExpression list = context.bindCall("in", first.getPosition(), argumentBase, input);
        if (!isAnd) {
            return list;
        }
        arguments.add(list);
        return context.bindCall("not", first.getPosition(), argumentBase, input);
    }

    /**
     * The OR chain, in its tree shape, over the terms from {@link #termIndex} on, or null when none of them is left.
     */
    private BoundExpression rebuildDisjunction(BoundExpression chain) {
        if (!(chain instanceof FunctionExpression call) || !call.isOr()) {
            return terms.getQuick(termIndex++);
        }
        final BoundExpression left = rebuildDisjunction(call.argumentAt(0));
        final BoundExpression right = rebuildDisjunction(call.argumentAt(1));
        if (left == null || right == null) {
            return left == null ? right : left;
        }
        return left == call.argumentAt(0) && right == call.argumentAt(1) ? call : context.getRewriter().newDisjunction(call, left, right);
    }
}
