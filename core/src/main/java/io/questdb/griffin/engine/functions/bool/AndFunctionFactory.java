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

package io.questdb.griffin.engine.functions.bool;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.ResultTypes;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.MultiArgFunction;
import io.questdb.griffin.engine.functions.QuaternaryFunction;
import io.questdb.griffin.engine.functions.TernaryFunction;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;

/**
 * AND, over the two arguments a statement gives it, or over every conjunct of a conjunction, which the planner passes
 * as the arguments of one call, see {@link io.questdb.griffin.plan.logical.FunctionExpression#ofConjunction}.
 */
public class AndFunctionFactory implements FunctionFactory {

    /**
     * Appends the conjuncts of {@code filter} to {@code sink} in written order: the operands, at any depth, of the AND
     * functions {@link #newInstance} builds, and {@code filter} itself when it is no such function. An operand that
     * folds to a constant leaves no conjunct, see {@link #newInstance}.
     */
    public static void collectConjuncts(Function filter, ObjList<Function> sink) {
        switch (filter) {
            case AndBooleanFunction and -> {
                collectConjuncts(and.left, sink);
                collectConjuncts(and.right, sink);
            }
            case TernaryAndBooleanFunction and -> {
                collectConjuncts(and.left, sink);
                collectConjuncts(and.center, sink);
                collectConjuncts(and.right, sink);
            }
            case QuaternaryAndBooleanFunction and -> {
                collectConjuncts(and.func0, sink);
                collectConjuncts(and.func1, sink);
                collectConjuncts(and.func2, sink);
                collectConjuncts(and.func3, sink);
            }
            case MultiAndBooleanFunction and -> {
                for (int i = 0, n = and.conjuncts.size(); i < n; i++) {
                    collectConjuncts(and.conjuncts.getQuick(i), sink);
                }
            }
            default -> sink.add(filter);
        }
    }

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) {
        final BoundExpression left = args.getQuick(0);
        final BoundExpression right = args.getQuick(1);
        if (left instanceof ConstantExpression leftConst) {
            if (leftConst.getBooleanValue()) {
                if (right instanceof ConstantExpression rightConst) {
                    if (leftConst.isInAllFolded() && !rightConst.isInAllFolded()) {
                        if (!rightConst.getBooleanValue()) {
                            return right;
                        }
                        bindContext.markInAllFoldedDecision();
                        return left;
                    }
                    if (rightConst.getBooleanValue() && leftConst.isInAllFolded() && rightConst.isInAllFolded()
                            && leftConst.getInAllFoldedColumnCount() >= rightConst.getInAllFoldedColumnCount()) {
                        if (rightConst.hasInAllFoldedColumns()) {
                            bindContext.markInAllFoldedDecision();
                        }
                        return left;
                    }
                }
                if (leftConst.hasInAllFoldedColumns()
                        && !(right instanceof ConstantExpression rightConst && !rightConst.getBooleanValue() && !rightConst.isInAllFolded())) {
                    bindContext.markInAllFoldedDecision();
                }
                return right;
            }
            if (right instanceof ConstantExpression rightConst && !rightConst.getBooleanValue() && !rightConst.isInAllFolded()) {
                return bindContext.nextConstant().ofBoolean(false, position);
            }
            if (leftConst.isInAllFolded() && leftConst.getDataType() == ColumnType.BOOLEAN) {
                bindContext.markInAllFoldedDecision();
                if (right instanceof ConstantExpression rightConst
                        && !rightConst.getBooleanValue()
                        && rightConst.isInAllFolded()
                        && rightConst.getDataType() == ColumnType.BOOLEAN
                        && rightConst.getInAllFoldedColumnCount() > leftConst.getInAllFoldedColumnCount()) {
                    return right;
                }
                return left;
            }
            final ConstantExpression result = bindContext.nextConstant().ofBoolean(false, position);
            return leftConst.isInAllFolded() ? result.markInAllFolded() : result;
        }
        if (right instanceof ConstantExpression rightConst) {
            if (rightConst.getBooleanValue()) {
                if (rightConst.hasInAllFoldedColumns()) {
                    bindContext.markInAllFoldedDecision();
                }
                return left;
            }
            if (rightConst.isInAllFolded() && rightConst.getDataType() == ColumnType.BOOLEAN) {
                bindContext.markInAllFoldedDecision();
                return right;
            }
            final ConstantExpression result = bindContext.nextConstant().ofBoolean(false, position);
            return rightConst.isInAllFolded() ? result.markInAllFolded() : result;
        }
        return null;
    }

    /**
     * The conjunction of the arguments, see {@link NullValue#and}.
     */
    @Override
    public int getNullArgumentValue(@Transient ObjList<BoundExpression> args, @Transient IntList argValues) {
        int value = argValues.getQuick(0);
        for (int i = 1, n = argValues.size(); i < n; i++) {
            value = NullValue.and(value, argValues.getQuick(i));
        }
        return value;
    }

    @Override
    public int getResultType(IntList argTypes) {
        int type = argTypes.getQuick(0);
        for (int i = 1, n = argTypes.size(); i < n; i++) {
            type = ResultTypes.booleanConnective(type, argTypes.getQuick(i));
        }
        return type;
    }

    @Override
    public String getSignature() {
        return "and(TT)";
    }

    @Override
    public boolean isInAllFoldedManaged() {
        return true;
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) {
        if (args.size() > 2) {
            return newConjunction(args);
        }
        Function leftFunc = args.getQuick(0);
        Function rightFunc = args.getQuick(1);
        if (leftFunc.isConstant()) {
            try (Function ignore = leftFunc) {
                if (leftFunc.getBool(null)) {
                    return rightFunc;
                }
                Misc.free(rightFunc);
                return BooleanConstant.FALSE;
            }
        }

        if (rightFunc.isConstant()) {
            try (Function ignore = rightFunc) {
                if (rightFunc.getBool(null)) {
                    return leftFunc;
                }
                Misc.free(leftFunc);
                return BooleanConstant.FALSE;
            }
        }

        if (leftFunc instanceof AndBooleanFunction leftAndFunc) {
            return new TernaryAndBooleanFunction(
                    leftAndFunc.left,
                    leftAndFunc.right,
                    rightFunc,
                    Function.addComplexity(leftAndFunc.complexity, rightFunc.getComplexity()),
                    leftAndFunc.isRuntimeConstant && rightFunc.isRuntimeConstant()
            );
        }

        if (leftFunc instanceof TernaryAndBooleanFunction leftAndFunc) {
            return new QuaternaryAndBooleanFunction(
                    leftAndFunc.left,
                    leftAndFunc.center,
                    leftAndFunc.right,
                    rightFunc,
                    Function.addComplexity(leftAndFunc.complexity, rightFunc.getComplexity()),
                    leftAndFunc.isRuntimeConstant && rightFunc.isRuntimeConstant()
            );
        }

        return new AndBooleanFunction(leftFunc, rightFunc);
    }

    /**
     * Prints the conjuncts of the conjunction as one list, however its functions group them.
     */
    private static void conjunctsToPlan(Function conjunction, PlanSink sink) {
        final ObjList<Function> conjuncts = new ObjList<>();
        collectConjuncts(conjunction, conjuncts);
        sink.val('(');
        for (int i = 0, n = conjuncts.size(); i < n; i++) {
            if (i > 0) {
                sink.val(" and ");
            }
            sink.val(conjuncts.getQuick(i));
        }
        sink.val(')');
    }

    /**
     * The function that joins the one to six conjuncts from {@code lo} to {@code hi}. Past four, it reads the first
     * four through a function of their own, which costs fewer calls per row than {@link MultiAndBooleanFunction}.
     */
    private static Function join(ObjList<Function> conjuncts, int lo, int hi) {
        assert hi > lo && hi - lo < 7;
        int complexity = 0;
        boolean isRuntimeConstant = true;
        for (int i = lo; i < hi; i++) {
            final Function conjunct = conjuncts.getQuick(i);
            complexity = Function.addComplexity(complexity, conjunct.getComplexity());
            isRuntimeConstant &= conjunct.isRuntimeConstant();
        }
        final Function first = conjuncts.getQuick(lo);
        return switch (hi - lo) {
            case 1 -> first;
            case 2 -> new AndBooleanFunction(first, conjuncts.getQuick(lo + 1));
            case 3 ->
                    new TernaryAndBooleanFunction(first, conjuncts.getQuick(lo + 1), conjuncts.getQuick(lo + 2), complexity, isRuntimeConstant);
            case 4 -> new QuaternaryAndBooleanFunction(first, conjuncts.getQuick(lo + 1), conjuncts.getQuick(lo + 2),
                    conjuncts.getQuick(lo + 3), complexity, isRuntimeConstant);
            case 5 -> new AndBooleanFunction(join(conjuncts, lo, lo + 4), conjuncts.getQuick(lo + 4));
            default -> new TernaryAndBooleanFunction(join(conjuncts, lo, lo + 4), conjuncts.getQuick(lo + 4),
                    conjuncts.getQuick(lo + 5), complexity, isRuntimeConstant);
        };
    }

    /**
     * The conjunction of the arguments, which it owns: FALSE when one is constant false, else the conjunction of those
     * that are not constant, TRUE for none. The conjuncts of an argument that is itself a conjunction join the others.
     */
    private static Function newConjunction(ObjList<Function> args) {
        final ObjList<Function> conjuncts = new ObjList<>(args.size());
        for (int i = 0, n = args.size(); i < n; i++) {
            final Function arg = args.getQuick(i);
            if (!arg.isConstant()) {
                collectConjuncts(arg, conjuncts);
            } else if (!arg.getBool(null)) {
                Misc.freeObjList(args);
                return BooleanConstant.FALSE;
            }
        }
        for (int i = 0, n = args.size(); i < n; i++) {
            if (args.getQuick(i).isConstant()) {
                args.setQuick(i, Misc.free(args.getQuick(i)));
            }
        }
        return switch (conjuncts.size()) {
            case 0 -> BooleanConstant.TRUE;
            case 1, 2, 3, 4, 5, 6 -> join(conjuncts, 0, conjuncts.size());
            default -> new MultiAndBooleanFunction(conjuncts);
        };
    }

    private static class AndBooleanFunction extends BooleanFunction implements BinaryFunction {
        final int complexity;
        final boolean isRuntimeConstant;
        final Function left;
        final Function right;

        public AndBooleanFunction(Function left, Function right) {
            this.left = left;
            this.right = right;
            // newInstance() folds constant operands before constructing this node, so neither
            // child is constant; caching complexity and runtime-constness keeps deep AND chains O(N).
            this.complexity = Function.addComplexity(left.getComplexity(), right.getComplexity());
            this.isRuntimeConstant = left.isRuntimeConstant() && right.isRuntimeConstant();
        }

        @Override
        public boolean getBool(Record rec) {
            return left.getBool(rec) && right.getBool(rec);
        }

        @Override
        public int getComplexity() {
            return complexity;
        }

        @Override
        public int getOwnComplexity() {
            return COMPLEXITY_NONE;
        }

        @Override
        public Function getLeft() {
            return left;
        }

        @Override
        public Function getRight() {
            return right;
        }

        // newInstance() folds a constant operand away, so no operand is constant.
        @Override
        public boolean isConstant() {
            return false;
        }

        @Override
        public boolean isRuntimeConstant() {
            return isRuntimeConstant;
        }

        @Override
        public void toPlan(PlanSink sink) {
            conjunctsToPlan(this, sink);
        }
    }

    /**
     * Some conjuncts of a {@link MultiAndBooleanFunction}, which owns them.
     */
    private abstract static class ConjunctGroup {
        abstract boolean getBool(Record rec);
    }

    /**
     * AND of more than six conjuncts. It reads them in groups of three or four, the first groups through fields: the JVM
     * inlines such calls, but not those of a loop, nor those of a function that nests in another of its class. The
     * groups have classes of their own, as the JVM also stops inlining the calls of a class that filters of few
     * conjuncts share, once those have read other functions through it.
     */
    private static class MultiAndBooleanFunction extends BooleanFunction implements MultiArgFunction {
        private static final int MAX_GROUP_SIZE = 4;
        private final int complexity;
        private final ObjList<Function> conjuncts;
        private final ConjunctGroup group0;
        private final ConjunctGroup group1;
        // null for none, as is the fourth
        private final ConjunctGroup group2;
        private final ConjunctGroup group3;
        private final boolean isRuntimeConstant;
        // the groups past the fourth, null for none
        private final ObjList<ConjunctGroup> moreGroups;

        private MultiAndBooleanFunction(ObjList<Function> conjuncts) {
            this.conjuncts = conjuncts;
            final int groupCount = (conjuncts.size() + MAX_GROUP_SIZE - 1) / MAX_GROUP_SIZE;
            this.group0 = groupAt(conjuncts, 0, groupCount);
            this.group1 = groupAt(conjuncts, 1, groupCount);
            this.group2 = groupCount > 2 ? groupAt(conjuncts, 2, groupCount) : null;
            this.group3 = groupCount > 3 ? groupAt(conjuncts, 3, groupCount) : null;
            this.moreGroups = groupCount > 4 ? new ObjList<>(groupCount - 4) : null;
            for (int i = 4; i < groupCount; i++) {
                moreGroups.add(groupAt(conjuncts, i, groupCount));
            }
            int complexity = 0;
            boolean isRuntimeConstant = true;
            for (int i = 0, n = conjuncts.size(); i < n; i++) {
                final Function conjunct = conjuncts.getQuick(i);
                complexity = Function.addComplexity(complexity, conjunct.getComplexity());
                isRuntimeConstant &= conjunct.isRuntimeConstant();
            }
            this.complexity = complexity;
            this.isRuntimeConstant = isRuntimeConstant;
        }

        @Override
        public ObjList<Function> args() {
            return conjuncts;
        }

        @Override
        public boolean getBool(Record rec) {
            return group0.getBool(rec) && group1.getBool(rec)
                    && (group2 == null || group2.getBool(rec))
                    && (group3 == null || group3.getBool(rec))
                    && (moreGroups == null || areMoreGroupsTrue(rec));
        }

        @Override
        public int getComplexity() {
            return complexity;
        }

        @Override
        public int getOwnComplexity() {
            return COMPLEXITY_NONE;
        }

        @Override
        public boolean isConstant() {
            return false;
        }

        @Override
        public boolean isRuntimeConstant() {
            return isRuntimeConstant;
        }

        @Override
        public void toPlan(PlanSink sink) {
            conjunctsToPlan(this, sink);
        }

        private static ConjunctGroup groupAt(ObjList<Function> conjuncts, int index, int groupCount) {
            final int lo = (int) ((long) conjuncts.size() * index / groupCount);
            final int hi = (int) ((long) conjuncts.size() * (index + 1) / groupCount);
            assert hi - lo == 3 || hi - lo == 4;
            return hi - lo == 3
                    ? new TernaryGroup(conjuncts.getQuick(lo), conjuncts.getQuick(lo + 1), conjuncts.getQuick(lo + 2))
                    : new QuaternaryGroup(conjuncts.getQuick(lo), conjuncts.getQuick(lo + 1), conjuncts.getQuick(lo + 2), conjuncts.getQuick(lo + 3));
        }

        private boolean areMoreGroupsTrue(Record rec) {
            for (int i = 0, n = moreGroups.size(); i < n; i++) {
                if (!moreGroups.getQuick(i).getBool(rec)) {
                    return false;
                }
            }
            return true;
        }
    }

    private static class QuaternaryAndBooleanFunction extends BooleanFunction implements QuaternaryFunction {
        final int complexity;
        final Function func0;
        final Function func1;
        final Function func2;
        final Function func3;
        final boolean isRuntimeConstant;

        public QuaternaryAndBooleanFunction(
                Function func0,
                Function func1,
                Function func2,
                Function func3,
                int complexity,
                boolean isRuntimeConstant
        ) {
            this.func0 = func0;
            this.func1 = func1;
            this.func2 = func2;
            this.func3 = func3;
            this.complexity = complexity;
            this.isRuntimeConstant = isRuntimeConstant;
        }

        @Override
        public boolean getBool(Record rec) {
            return func0.getBool(rec) && func1.getBool(rec) && func2.getBool(rec) && func3.getBool(rec);
        }

        @Override
        public int getComplexity() {
            return complexity;
        }

        @Override
        public int getOwnComplexity() {
            return COMPLEXITY_NONE;
        }

        @Override
        public Function getFunc0() {
            return func0;
        }

        @Override
        public Function getFunc1() {
            return func1;
        }

        @Override
        public Function getFunc2() {
            return func2;
        }

        @Override
        public Function getFunc3() {
            return func3;
        }

        @Override
        public boolean isConstant() {
            return false;
        }

        @Override
        public boolean isRuntimeConstant() {
            return isRuntimeConstant;
        }

        @Override
        public void toPlan(PlanSink sink) {
            conjunctsToPlan(this, sink);
        }
    }

    private static class QuaternaryGroup extends ConjunctGroup {
        private final Function func0;
        private final Function func1;
        private final Function func2;
        private final Function func3;

        private QuaternaryGroup(Function func0, Function func1, Function func2, Function func3) {
            this.func0 = func0;
            this.func1 = func1;
            this.func2 = func2;
            this.func3 = func3;
        }

        @Override
        boolean getBool(Record rec) {
            return func0.getBool(rec) && func1.getBool(rec) && func2.getBool(rec) && func3.getBool(rec);
        }
    }

    private static class TernaryAndBooleanFunction extends BooleanFunction implements TernaryFunction {
        final Function center;
        final int complexity;
        final boolean isRuntimeConstant;
        final Function left;
        final Function right;

        public TernaryAndBooleanFunction(
                Function left,
                Function center,
                Function right,
                int complexity,
                boolean isRuntimeConstant
        ) {
            this.left = left;
            this.center = center;
            this.right = right;
            this.complexity = complexity;
            this.isRuntimeConstant = isRuntimeConstant;
        }

        @Override
        public boolean getBool(Record rec) {
            return left.getBool(rec) && center.getBool(rec) && right.getBool(rec);
        }

        @Override
        public Function getCenter() {
            return center;
        }

        @Override
        public int getComplexity() {
            return complexity;
        }

        @Override
        public int getOwnComplexity() {
            return COMPLEXITY_NONE;
        }

        @Override
        public Function getLeft() {
            return left;
        }

        @Override
        public Function getRight() {
            return right;
        }

        @Override
        public boolean isConstant() {
            return false;
        }

        @Override
        public boolean isRuntimeConstant() {
            return isRuntimeConstant;
        }

        @Override
        public void toPlan(PlanSink sink) {
            conjunctsToPlan(this, sink);
        }
    }

    private static class TernaryGroup extends ConjunctGroup {
        private final Function center;
        private final Function left;
        private final Function right;

        private TernaryGroup(Function left, Function center, Function right) {
            this.left = left;
            this.center = center;
            this.right = right;
        }

        @Override
        boolean getBool(Record rec) {
            return left.getBool(rec) && center.getBool(rec) && right.getBool(rec);
        }
    }
}
