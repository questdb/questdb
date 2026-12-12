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
import io.questdb.cairo.sql.FunctionExtension;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.cast.CastStrToStrArrayFunctionFactory;
import io.questdb.griffin.engine.functions.catalogue.StringToStringArrayFunction;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.std.CharSequenceHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

public class AllNotEqStrFunctionFactory implements FunctionFactory {

    static @Nullable BoundExpression bindEmptyArray(
            int position,
            ObjList<BoundExpression> args,
            BindCallContext bindContext
    ) throws SqlException {
        if (args.getQuick(1) instanceof FunctionExpression arrayCall
                && arrayCall.getOverload().getFactory() instanceof CastStrToStrArrayFunctionFactory
                && arrayCall.getArgumentCount() >= 1
                && arrayCall.argumentAt(0) instanceof ConstantExpression arrayText
                && StringToStringArrayFunction.validate(arrayText.getPosition(), arrayText.getStr()) == 0) {
            return bindContext.nextConstant().ofBoolean(true, position);
        }
        return null;
    }

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            ObjList<BoundExpression> args,
            IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        return bindEmptyArray(position, args, bindContext);
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.BOOLEAN;
    }

    @Override
    public String getSignature() {
        return "<>all(Sw)";
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) {
        FunctionExtension arrayFunction = args.getQuick(1).extendedOps();
        int arraySize = arrayFunction.getArrayLength();
        if (arraySize == 0) {
            Misc.freeObjList(args);
            return BooleanConstant.TRUE;
        }

        CharSequenceHashSet set = new CharSequenceHashSet();
        for (int i = 0; i < arraySize; i++) {
            set.add(arrayFunction.getStrA(null, i));
        }

        Function var = args.getQuick(0);
        if (var.isConstant()) {
            CharSequence str = var.getStrA(null);
            return BooleanConstant.of(str != null && set.excludes(str));
        }

        return new AllNotEqualStrFunction(var, set);
    }

    private static class AllNotEqualStrFunction extends BooleanFunction implements UnaryFunction {
        private final Function arg;
        private final CharSequenceHashSet set;

        private AllNotEqualStrFunction(Function arg, CharSequenceHashSet set) {
            this.arg = arg;
            this.set = set;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public boolean getBool(Record rec) {
            CharSequence str = arg.getStrA(rec);
            return str != null && set.excludes(str);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(arg).val(" <> all ").val(set);
        }
    }
}
