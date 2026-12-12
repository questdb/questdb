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
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.NegatableBooleanFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.constants.ConstantFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;

public class EqStrCharFunctionFactory implements FunctionFactory {

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) {
        final BoundExpression strExpr = args.getQuick(0);
        final BoundExpression charExpr = args.getQuick(1);
        if (ColumnType.isNull(strExpr.getDataType()) || ColumnType.isNull(charExpr.getDataType())) {
            return null;
        }
        if (strExpr instanceof ConstantExpression strConst && !(charExpr instanceof ConstantExpression)) {
            final CharSequence str = ColumnType.tagOf(strConst.getDataType()) == ColumnType.CHAR
                    ? (strConst.getCharValue() != 0 ? strConst.getChars() : null)
                    : strConst.getStr();
            if (str != null && str.length() != 1) {
                return bindContext.nextConstant().ofBoolean(false, position);
            }
        }
        return null;
    }

    /**
     * NULL text equals only the character zero, whose value is unknown, see NullValue.of(), and no other character.
     */
    @Override
    public int getNullArgumentValue(@Transient ObjList<BoundExpression> args, @Transient IntList argValues) {
        return NullValue.equality(argValues);
    }

    @Override
    public String getSignature() {
        return "=(SA)";
    }

    @Override
    public boolean isBoolean() {
        return true;
    }

    @Override
    public Function newInstance(
            int position,
            @Transient ObjList<Function> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) {
        // there are optimisation opportunities
        // 1. when one of args is constant null comparison can boil down to checking
        //    length of non-constant (must be -1)
        // 2. when one of arguments is constant, save method call and use a field

        Function strFunc = args.getQuick(0);
        Function charFunc = args.getQuick(1);

        if (ColumnType.isNull(strFunc.getType()) || ColumnType.isNull(charFunc.getType())) {
            return new Func(strFunc, charFunc);
        }

        if (strFunc.isConstant() && !charFunc.isConstant()) {
            CharSequence str = strFunc.getStrA(null);
            if (str == null) {
                // CHAR(0) routed here through the supportImplicitCastCharToStr
                // exact-match overload arrives as a null string. Keep parity with
                // Chars.equalsNc, which treats a null string as equal to CHAR(0).
                Misc.free(strFunc);
                return new ConstStrFunc(charFunc, (char) 0);
            }
            if (str.length() != 1) {
                Misc.freeObjList(args);
                return new NegatedAwareBooleanConstantFunc();
            }
            final char chrConst = str.charAt(0);
            Misc.free(strFunc);
            return new ConstStrFunc(charFunc, chrConst);
        }

        if (!strFunc.isConstant() && charFunc.isConstant()) {
            final char chrConst = charFunc.getChar(null);
            Misc.free(charFunc);
            return new ConstChrFunc(strFunc, chrConst);
        }

        if (strFunc.isConstant() && charFunc.isConstant()) {
            final boolean equals = Chars.equalsNc(strFunc.getStrA(null), charFunc.getChar(null));
            Misc.freeObjList(args);
            return new ConstStrConstChrFunc(equals);
        }

        return new Func(strFunc, charFunc);
    }

    private static class ConstChrFunc extends NegatableBooleanFunction implements UnaryFunction {
        private final char chrConst;
        private final Function strFunc;

        public ConstChrFunc(Function strFunc, char chrConst) {
            this.strFunc = strFunc;
            this.chrConst = chrConst;
        }

        @Override
        public Function getArg() {
            return strFunc;
        }

        @Override
        public boolean getBool(Record rec) {
            return negated != Chars.equalsNc(strFunc.getStrA(rec), chrConst);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(strFunc);
            if (negated) {
                sink.val('!');
            }
            sink.val("='");
            sink.val(chrConst).val("'");
        }
    }

    private static class ConstStrConstChrFunc extends NegatableBooleanFunction implements ConstantFunction {
        private final boolean equals;

        public ConstStrConstChrFunc(boolean equals) {
            this.equals = equals;
        }

        @Override
        public boolean getBool(Record rec) {
            return negated != equals;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getBool(null));
        }
    }

    private static class ConstStrFunc extends NegatableBooleanFunction implements UnaryFunction {
        private final char chrConst;
        private final Function chrFunc;

        public ConstStrFunc(Function chrFunc, char chrConst) {
            this.chrFunc = chrFunc;
            this.chrConst = chrConst;
        }

        @Override
        public Function getArg() {
            return chrFunc;
        }

        @Override
        public boolean getBool(Record rec) {
            return negated != (chrFunc.getChar(rec) == chrConst);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(chrFunc);
            if (negated) {
                sink.val('!');
            }
            sink.val('=');
            sink.val(chrConst);
        }
    }

    private static class Func extends AbstractEqBinaryFunction {
        public Func(Function strFunc, Function chrFunc) {
            super(strFunc, chrFunc);
        }

        @Override
        public boolean getBool(Record rec) {
            return negated != (Chars.equalsNc(left.getStrA(rec), right.getChar(rec)));
        }
    }

    private static class NegatedAwareBooleanConstantFunc extends NegatableBooleanFunction implements ConstantFunction {

        @Override
        public boolean getBool(Record rec) {
            return negated;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getBool(null));
        }
    }
}
