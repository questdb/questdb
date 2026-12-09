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

package io.questdb.griffin.engine.functions.str;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.VarcharFunction;
import io.questdb.griffin.engine.functions.constants.VarcharConstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.Nullable;

public class RightVarcharFunctionFactory implements FunctionFactory {

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            ObjList<BoundExpression> args,
            IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) {
        if (args.getQuick(1) instanceof ConstantExpression c && c.getIntValue() == Numbers.INT_NULL) {
            return bindContext.nullConstant(ColumnType.VARCHAR, position);
        }
        return null;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.VARCHAR;
    }

    @Override
    public String getSignature() {
        return "right(ØI)";
    }

    @Override
    public boolean isConstructionDeferrable(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration) {
        return !isNullCount(args.getQuick(1));
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) {
        final Function varcharFunc = args.getQuick(0);
        final Function countFunc = args.getQuick(1);
        if (isNullCount(countFunc)) {
            CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(null, args));
            return VarcharConstant.NULL;
        }
        if (countFunc.isConstant()) {
            final int count = countFunc.getInt(null);
            Misc.free(countFunc);
            return new ConstCountFunc(varcharFunc, count);
        }
        return new Func(varcharFunc, countFunc);
    }

    private static int getCharPos(int len, int count) {
        return count > -1 ? Math.min(len, Math.max(0, len - count)) : Math.min(len, -count);
    }

    /**
     * Whether the count is a constant NULL, which makes the call a NULL constant.
     */
    private static boolean isNullCount(Function countFunc) {
        return countFunc.isConstant() && countFunc.getInt(null) == Numbers.INT_NULL;
    }

    private static class ConstCountFunc extends VarcharFunction implements UnaryFunction {
        private final int count;
        private final Utf8StringSink sinkA = new Utf8StringSink();
        private final Utf8StringSink sinkB = new Utf8StringSink();
        private final Function varcharFunc;

        public ConstCountFunc(Function varcharFunc, int count) {
            this.varcharFunc = varcharFunc;
            this.count = count;
        }

        @Override
        public Function getArg() {
            return varcharFunc;
        }

        @Override
        public @Nullable Utf8Sequence getVarcharA(Record rec) {
            return getVarchar0(rec, sinkA);
        }

        @Override
        public @Nullable Utf8Sequence getVarcharB(Record rec) {
            return getVarchar0(rec, sinkB);
        }

        @Override
        public boolean isThreadSafe() {
            return false;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("right(").val(varcharFunc).val(',').val(count).val(')');
        }

        private int getCharPos(int len) {
            return RightVarcharFunctionFactory.getCharPos(len, count);
        }

        @Nullable
        private Utf8StringSink getVarchar0(Record rec, Utf8StringSink sink) {
            Utf8Sequence value = varcharFunc.getVarcharA(rec);
            if (value != null) {
                final int len = Utf8s.validateUtf8(value);
                if (len == -1) {
                    // Invalid UTF-8.
                    return null;
                }
                final int charLo = getCharPos(len);
                sink.clear();
                Utf8s.strCpy(value, charLo, len, sink);
                return sink;
            }
            return null;
        }
    }

    private static class Func extends VarcharFunction implements BinaryFunction {
        private final Function countFunc;
        private final Utf8StringSink sinkA = new Utf8StringSink();
        private final Utf8StringSink sinkB = new Utf8StringSink();
        private final Function varcharFunc;

        public Func(Function varcharFunc, Function countFunc) {
            this.varcharFunc = varcharFunc;
            this.countFunc = countFunc;
        }

        @Override
        public Function getLeft() {
            return varcharFunc;
        }

        @Override
        public String getName() {
            return "right";
        }

        @Override
        public Function getRight() {
            return countFunc;
        }

        @Override
        public @Nullable Utf8Sequence getVarcharA(Record rec) {
            return getVarchar0(rec, sinkA);
        }

        @Override
        public @Nullable Utf8Sequence getVarcharB(Record rec) {
            return getVarchar0(rec, sinkB);
        }

        @Override
        public boolean isThreadSafe() {
            return false;
        }

        @Nullable
        private Utf8StringSink getVarchar0(Record rec, Utf8StringSink sink) {
            final Utf8Sequence value = varcharFunc.getVarcharA(rec);
            final int count = countFunc.getInt(rec);
            if (value != null && count != Numbers.INT_NULL) {
                final int len = Utf8s.validateUtf8(value);
                if (len == -1) {
                    // Invalid UTF-8.
                    return null;
                }
                final int charLo = getCharPos(len, count);
                sink.clear();
                Utf8s.strCpy(value, charLo, len, sink);
                return sink;
            }
            return null;
        }
    }
}
