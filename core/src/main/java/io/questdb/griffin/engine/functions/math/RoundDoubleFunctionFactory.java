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

package io.questdb.griffin.engine.functions.math;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.DoubleFunction;
import io.questdb.griffin.engine.functions.constants.DoubleConstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;

public class RoundDoubleFunctionFactory implements FunctionFactory {
    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) {
        if (args.getQuick(1) instanceof ConstantExpression scale) {
            final int scaleValue = scale.getDataType() == ColumnType.NULL ? Numbers.INT_NULL : scale.getIntValue();
            if (isNullScale(scaleValue)) {
                return bindContext.nullConstant(ColumnType.DOUBLE, position);
            }
        }
        return null;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.DOUBLE;
    }

    @Override
    public String getSignature() {
        return "round(DI)";
    }

    @Override
    public boolean isConstructionDeferrable(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration) {
        return !isNullScale(args.getQuick(1));
    }

    @Override
    public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) {
        final Function arg = args.getQuick(0);
        final Function scale = args.getQuick(1);
        if (isNullScale(scale)) {
            Misc.free(arg);
            Misc.free(scale);
            return DoubleConstant.NULL;
        }
        if (scale.isConstant()) {
            final int scaleValue = scale.getInt(null);
            Misc.free(scale);
            if (scaleValue == 0) {
                return new RoundDoubleZeroScaleFunctionFactory.RoundDoubleZeroScaleFunction(arg);
            }
            return scaleValue > 0 ? new FuncPosConst(arg, scaleValue) : new FuncNegConst(arg, -scaleValue);
        }
        return new Func(arg, args.getQuick(1));
    }

    private static boolean isNullScale(int scaleValue) {
        return scaleValue == Numbers.INT_NULL || (scaleValue > -1 ? scaleValue + 2 >= Numbers.pow10max : scaleValue <= -Numbers.pow10max);
    }

    /**
     * Whether the scale is a constant NULL or out of the supported range, which makes the call a NULL constant.
     */
    private static boolean isNullScale(Function scale) {
        return scale.isConstant() && isNullScale(scale.getInt(null));
    }

    private static class Func extends DoubleFunction implements ArithmeticBinaryFunction {
        private final Function left;
        private final Function right;

        public Func(Function left, Function right) {
            this.left = left;
            this.right = right;
        }

        @Override
        public double getDouble(Record rec) {
            final double l = left.getDouble(rec);
            if (Numbers.isNull(l)) {
                return l;
            }

            final int r = right.getInt(rec);
            if (r == Numbers.INT_NULL) {
                return Double.NaN;
            }

            try {
                return Numbers.roundHalfUp(l, r);
            } catch (NumericException e) {
                return Double.NaN;
            }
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
        public void toPlan(PlanSink sink) {
            sink.val("round(").val(left).val(',').val(right).val(')');
        }
    }

    private static class FuncNegConst extends DoubleFunction implements ArithmeticUnaryFunction {
        private final Function arg;
        private final int scale;

        public FuncNegConst(Function arg, int r) {
            this.arg = arg;
            this.scale = r;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public double getDouble(Record rec) {
            final double l = arg.getDouble(rec);
            if (Numbers.isNull(l)) {
                return l;
            }

            return Numbers.roundHalfUpNegScale(l, scale);
        }

        @Override
        public void toPlan(PlanSink sink) {
            int i = -scale;
            sink.val("round(").val(arg).val(',').val(i).val(')');
        }
    }

    private static class FuncPosConst extends DoubleFunction implements ArithmeticUnaryFunction {
        private final Function arg;
        private final int scale;

        public FuncPosConst(Function arg, int r) {
            this.arg = arg;
            this.scale = r;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public double getDouble(Record rec) {
            final double l = arg.getDouble(rec);
            if (Numbers.isNull(l)) {
                return l;
            }

            return Numbers.roundHalfUpPosScale(l, scale);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("round(").val(arg).val(',').val(scale).val(')');
        }
    }
}
