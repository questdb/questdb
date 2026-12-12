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

package io.questdb.griffin.engine.functions.eq;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.griffin.engine.functions.NegatableBooleanFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;

public class EqIPv4StrFunctionFactory implements FunctionFactory {
    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        final BoundExpression strExpr = args.getQuick(1);
        if (strExpr instanceof ConstantExpression constant) {
            switch (ColumnType.tagOf(constant.getDataType())) {
                case ColumnType.NULL -> {
                }
                case ColumnType.VARCHAR -> SqlUtil.implicitCastStrAsIPv4(constant.getVarcharValue());
                default -> SqlUtil.implicitCastStrAsIPv4(constant.getStr());
            }
            return null;
        }
        if (strExpr.isRuntimeConstant()) {
            return null;
        }
        throw SqlException.$(argPositions.getQuick(1), "STRING constant expected");
    }

    /**
     * A NULL address equals the text of a constant that spells the NULL address, such as the empty text, and no
     * other address.
     */
    @Override
    public int getNullArgumentValue(@Transient ObjList<BoundExpression> args, @Transient IntList argValues) {
        if (argValues.getQuick(0) != NullValue.NULL || !(args.getQuick(1) instanceof ConstantExpression text)) {
            return NullValue.UNKNOWN;
        }
        try {
            return text.getIPv4() == Numbers.IPv4_NULL ? NullValue.TRUE : NullValue.FALSE;
        } catch (ImplicitCastException e) {
            return NullValue.UNKNOWN;
        }
    }

    @Override
    public String getSignature() {
        return "=(XS)";
    }

    @Override
    public boolean isBoolean() {
        return true;
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        Function ipv4Func = args.getQuick(0);
        int strFuncPosition = argPositions.getQuick(1);
        Function strFunc = args.getQuick(1);
        final int ipv4 = constantIPv4(strFunc, strFuncPosition);
        if (strFunc.isConstant()) {
            Misc.free(strFunc);
            return new ConstStrFunc(ipv4, ipv4Func);
        }
        return new RuntimeConstStrFunc(strFunc, ipv4Func);
    }

    @Override
    public boolean supportImplicitCastCharToStr() {
        return false;
    }

    /**
     * The address a constant text operand spells, 0 for a bind variable; raises the errors for text that is no
     * address and for an operand that is neither.
     */
    private static int constantIPv4(Function strFunc, int strFuncPosition) throws SqlException {
        if (strFunc.isConstant()) {
            return strFunc.getIPv4(null);
        }
        if (strFunc.isRuntimeConstant()) {
            return 0;
        }
        throw SqlException.$(strFuncPosition, "STRING constant expected");
    }

    /**
     * The string function is constant and the IPv4 function is not constant.
     */
    private static class ConstStrFunc extends NegatableBooleanFunction implements UnaryFunction {
        private final int constIPv4;
        private final Function ipv4Func;

        private ConstStrFunc(int constIPv4, Function ipv4Func) {
            this.constIPv4 = constIPv4;
            this.ipv4Func = ipv4Func;
        }

        @Override
        public Function getArg() {
            return ipv4Func;
        }

        @Override
        public boolean getBool(Record rec) {
            return negated != (constIPv4 == ipv4Func.getIPv4(rec));
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(ipv4Func);
            if (negated) {
                sink.val('!');
            }
            sink.val("='").valIPv4(constIPv4).val('\'');
        }
    }

    /**
     * The string function is runtime constant and the IPv4 function is not constant.
     */
    private static class RuntimeConstStrFunc extends NegatableBooleanFunction implements BinaryFunction {
        private final Function ipv4Func;
        private final Function strFunc;
        private int constIPv4;

        private RuntimeConstStrFunc(Function strFunc, Function ipv4Func) {
            this.strFunc = strFunc;
            this.ipv4Func = ipv4Func;
        }

        @Override
        public boolean getBool(Record rec) {
            return negated != (constIPv4 == ipv4Func.getIPv4(rec));
        }

        @Override
        public Function getLeft() {
            return ipv4Func;
        }

        @Override
        public Function getRight() {
            return strFunc;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            BinaryFunction.super.init(symbolTableSource, executionContext);
            constIPv4 = strFunc.getIPv4(null);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(ipv4Func);
            if (negated) {
                sink.val('!');
            }
            sink.val("='").val(strFunc).val('\'');
        }
    }
}
