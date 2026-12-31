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
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;

public class OrFunctionFactory implements FunctionFactory {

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
                if (right instanceof ConstantExpression rightConst && rightConst.getBooleanValue() && !rightConst.isInAllFolded()) {
                    return bindContext.nextConstant().ofBoolean(true, position);
                }
                if (leftConst.isInAllFolded()) {
                    bindContext.markInAllFoldedDecision();
                    if (right instanceof ConstantExpression rightConst
                            && rightConst.getBooleanValue()
                            && rightConst.isInAllFolded()
                            && rightConst.getInAllFoldedColumnCount() > leftConst.getInAllFoldedColumnCount()) {
                        return right;
                    }
                    return left;
                }
                return bindContext.nextConstant().ofBoolean(true, position);
            }
            if (right instanceof ConstantExpression rightConst) {
                if (leftConst.isInAllFolded() && !rightConst.isInAllFolded()) {
                    if (rightConst.getBooleanValue()) {
                        return right;
                    }
                    if (leftConst.getDataType() == ColumnType.BOOLEAN) {
                        bindContext.markInAllFoldedDecision();
                        return left;
                    }
                    return bindContext.nextConstant().ofBoolean(false, position).markInAllFolded();
                }
                if (!rightConst.getBooleanValue() && leftConst.isInAllFolded() && rightConst.isInAllFolded()
                        && leftConst.getInAllFoldedColumnCount() >= rightConst.getInAllFoldedColumnCount()) {
                    if (rightConst.hasInAllFoldedColumns()) {
                        bindContext.markInAllFoldedDecision();
                    }
                    return left;
                }
            }
            if (leftConst.hasInAllFoldedColumns()
                    && !(right instanceof ConstantExpression rightConst && rightConst.getBooleanValue() && !rightConst.isInAllFolded())) {
                bindContext.markInAllFoldedDecision();
            }
            return right;
        }
        if (right instanceof ConstantExpression rightConst) {
            if (rightConst.getBooleanValue()) {
                if (rightConst.isInAllFolded()) {
                    bindContext.markInAllFoldedDecision();
                    return right;
                }
                return bindContext.nextConstant().ofBoolean(true, position);
            }
            if (rightConst.hasInAllFoldedColumns()) {
                bindContext.markInAllFoldedDecision();
            }
            return left;
        }
        return null;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ResultTypes.booleanConnective(argTypes.getQuick(0), argTypes.getQuick(1));
    }

    /**
     * The disjunction of the arguments, see {@link NullValue#or}.
     */
    @Override
    public int getNullArgumentValue(@Transient ObjList<BoundExpression> args, @Transient IntList argValues) {
        return NullValue.or(argValues.getQuick(0), argValues.getQuick(1));
    }

    @Override
    public String getSignature() {
        return "or(TT)";
    }

    @Override
    public boolean isInAllFoldedManaged() {
        return true;
    }

    @Override
    public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) {
        final Function leftFunc = args.getQuick(0);
        final Function rightFunc = args.getQuick(1);
        if (leftFunc.isConstant()) {
            try {
                if (leftFunc.getBool(null)) {
                    Misc.free(rightFunc);
                    return BooleanConstant.TRUE;
                }
                return rightFunc;
            } finally {
                leftFunc.close();
            }
        }

        if (rightFunc.isConstant()) {
            try {
                if (rightFunc.getBool(null)) {
                    Misc.free(leftFunc);
                    return BooleanConstant.TRUE;
                }
                return leftFunc;
            } finally {
                Misc.free(rightFunc);
            }
        }
        return new MyBooleanFunction(leftFunc, rightFunc);
    }

    private static class MyBooleanFunction extends BooleanFunction implements BinaryFunction {
        private final int complexity;
        private final boolean isRuntimeConstant;
        private final Function left;
        private final Function right;

        public MyBooleanFunction(Function left, Function right) {
            this.left = left;
            this.right = right;
            // newInstance() folds constant operands before constructing this node, so neither
            // child is constant; caching complexity and runtime-constness keeps deep OR chains
            // O(N) during parsing and DIRECT scan-filter pruning.
            this.complexity = Function.addComplexity(left.getComplexity(), right.getComplexity());
            this.isRuntimeConstant = left.isRuntimeConstant() && right.isRuntimeConstant();
        }

        @Override
        public boolean getBool(Record rec) {
            return left.getBool(rec) || right.getBool(rec);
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
            sink.val('(').val(left).val(" or ").val(right).val(')');
        }
    }
}
