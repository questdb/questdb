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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.Nullable;

import static io.questdb.std.Numbers.IPv4_NULL;
import static io.questdb.std.Numbers.getIPv4Subnet;

public class ContainsEqIPv4Utils {

    private ContainsEqIPv4Utils() {
    }

    public static @Nullable BoundExpression bindContainsIPv4(
            int position,
            BoundExpression textExpr,
            int textPos,
            BindCallContext bindContext
    ) throws SqlException {
        if (textExpr instanceof ConstantExpression constant) {
            final CharSequence constValue = getText(constant);
            if (constValue == null) {
                return bindContext.nextConstant().ofBoolean(false, position);
            }
            try {
                getIPv4Subnet(constValue);
            } catch (NumericException ne) {
                throw SqlException.$(textPos, "invalid argument: ").put(constValue);
            }
        }
        return null;
    }

    public static Function containsIPv4Str(Function ipv4Func, Function strFunc, int strFuncPosition) throws SqlException {
        if (strFunc.isConstant()) {
            final CharSequence constValue = strFunc.getStrA(null);
            if (constValue == null) {
                Misc.free(ipv4Func);
                Misc.free(strFunc);
                return BooleanConstant.FALSE;
            }

            try {
                long subnetAndNetmask = getIPv4Subnet(constValue);
                int subnet = (int) (subnetAndNetmask >> 32);
                int netmask = (int) subnetAndNetmask;
                Misc.free(strFunc);
                return new ConstStrFunc(ipv4Func, subnet & netmask, netmask);
            } catch (NumericException ne) {
                throw SqlException.$(strFuncPosition, "invalid argument: ").put(constValue);
            }
        } else if (strFunc.isRuntimeConstant()) {
            return new RuntimeConstStrFunc(ipv4Func, strFunc, strFuncPosition);
        }
        return new StrFunc(ipv4Func, strFunc);
    }

    public static Function containsIPv4Varchar(Function ipv4Func, Function varcharFunc, int varcharFuncPosition) throws SqlException {
        if (varcharFunc.isConstant()) {
            final CharSequence constValue = varcharFunc.getStrA(null);
            if (constValue == null) {
                Misc.free(ipv4Func);
                Misc.free(varcharFunc);
                return BooleanConstant.FALSE;
            }

            try {
                long subnetAndNetmask = getIPv4Subnet(constValue);
                int subnet = (int) (subnetAndNetmask >> 32);
                int netmask = (int) subnetAndNetmask;
                Misc.free(varcharFunc);
                return new ConstStrFunc(ipv4Func, subnet & netmask, netmask);
            } catch (NumericException ne) {
                throw SqlException.$(varcharFuncPosition, "invalid argument: ").put(constValue);
            }
        } else if (varcharFunc.isRuntimeConstant()) {
            return new RuntimeConstStrFunc(ipv4Func, varcharFunc, varcharFuncPosition);
        }
        return new VarcharFunc(ipv4Func, varcharFunc);
    }

    /**
     * The value of a containment of the address at {@code addressIndex} in the subnet that the text of the other
     * argument spells, over arguments of the {@link NullValue} values, see
     * {@link io.questdb.griffin.FunctionFactory#getNullArgumentValue}. NULL text holds no address, so the call is
     * false. The function reads the NULL address as 0.0.0.0, so over constant text the call takes the value it has
     * for that address: true when the network bits of the subnet are zero, unless {@code isStrict} and the subnet is
     * a single host, which strictly holds no address, and false otherwise. Over other text the value depends on the
     * text.
     */
    public static int getNullArgumentValue(
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argValues,
            int addressIndex,
            boolean isStrict
    ) {
        final int textIndex = 1 - addressIndex;
        if (argValues.getQuick(textIndex) == NullValue.NULL) {
            return NullValue.FALSE;
        }
        if (argValues.getQuick(addressIndex) != NullValue.NULL
                || !(args.getQuick(textIndex) instanceof ConstantExpression constant)) {
            return NullValue.UNKNOWN;
        }
        final CharSequence text = getText(constant);
        if (text == null) {
            return NullValue.FALSE;
        }
        try {
            final long subnetAndNetmask = getIPv4Subnet(text);
            final int netmask = (int) subnetAndNetmask;
            if (isStrict && netmask == -1) {
                return NullValue.FALSE;
            }
            return ((int) (subnetAndNetmask >> 32) & netmask) == IPv4_NULL ? NullValue.TRUE : NullValue.FALSE;
        } catch (NumericException e) {
            return NullValue.UNKNOWN;
        }
    }

    private static @Nullable CharSequence getText(ConstantExpression constant) {
        return ColumnType.tagOf(constant.getDataType()) == ColumnType.CHAR
                ? (constant.getCharValue() != 0 ? constant.getChars() : null)
                : constant.getStr();
    }

    private static class ConstStrFunc extends BooleanFunction implements UnaryFunction {
        private final Function arg;
        private final int netmask;
        private final int subnet;

        public ConstStrFunc(Function arg, int subnet, int netmask) {
            this.arg = arg;
            this.subnet = subnet;
            this.netmask = netmask;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public boolean getBool(Record rec) {
            return (arg.getIPv4(rec) & netmask) == subnet;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(arg);
            sink.val("<<=").val(subnet).val('\'');
        }
    }

    private static class RuntimeConstStrFunc extends BooleanFunction implements BinaryFunction {
        private final Function ipv4Func;
        private final Function strFunc;
        private final int strFuncPosition;
        private boolean isNullText;
        private int netmask;
        private int subnet;

        public RuntimeConstStrFunc(Function ipv4Func, Function strFunc, int strFuncPosition) {
            this.ipv4Func = ipv4Func;
            this.strFunc = strFunc;
            this.strFuncPosition = strFuncPosition;
        }

        @Override
        public boolean getBool(Record rec) {
            return !isNullText && (ipv4Func.getIPv4(rec) & netmask) == subnet;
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

            final CharSequence value = strFunc.getStrA(null);
            isNullText = value == null;
            if (!isNullText) {
                try {
                    long subnetAndNetmask = getIPv4Subnet(value);
                    subnet = (int) (subnetAndNetmask >> 32);
                    netmask = (int) subnetAndNetmask;
                    subnet = subnet & netmask;
                } catch (NumericException ne) {
                    throw SqlException.$(strFuncPosition, "invalid argument: ").put(value);
                }
            }
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(ipv4Func);
            sink.val("<<=").val(strFunc).val('\'');
        }
    }

    private static class StrFunc extends BooleanFunction implements BinaryFunction {
        private final Function ipv4Func;
        private final Function strFunc;

        public StrFunc(Function ipv4Func, Function strFunc) {
            this.ipv4Func = ipv4Func;
            this.strFunc = strFunc;
        }

        @Override
        public boolean getBool(Record rec) {
            final CharSequence value = strFunc.getStrA(rec);
            if (value == null) {
                return false;
            }

            int subnet;
            int netmask;
            try {
                long subnetAndNetmask = getIPv4Subnet(value);
                subnet = (int) (subnetAndNetmask >> 32);
                netmask = (int) subnetAndNetmask;
                subnet = subnet & netmask;
            } catch (NumericException ne) {
                return false;
            }

            return (ipv4Func.getIPv4(rec) & netmask) == subnet;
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
        public void toPlan(PlanSink sink) {
            sink.val(ipv4Func);
            sink.val("<<=").val(strFunc).val('\'');
        }
    }

    private static class VarcharFunc extends BooleanFunction implements BinaryFunction {
        private final Function ipv4Func;
        private final Function varcharFunc;

        public VarcharFunc(Function ipv4Func, Function varcharFunc) {
            this.ipv4Func = ipv4Func;
            this.varcharFunc = varcharFunc;
        }

        @Override
        public boolean getBool(Record rec) {
            final Utf8Sequence value = varcharFunc.getVarcharA(rec);
            if (value == null) {
                return false;
            }

            int subnet;
            int netmask;
            try {
                long subnetAndNetmask = getIPv4Subnet(value.asAsciiCharSequence());
                subnet = (int) (subnetAndNetmask >> 32);
                netmask = (int) subnetAndNetmask;
                subnet = subnet & netmask;
            } catch (NumericException ne) {
                return false;
            }

            return (ipv4Func.getIPv4(rec) & netmask) == subnet;
        }

        @Override
        public Function getLeft() {
            return ipv4Func;
        }

        @Override
        public Function getRight() {
            return varcharFunc;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(ipv4Func);
            sink.val("<<=").val(varcharFunc).val('\'');
        }
    }
}
