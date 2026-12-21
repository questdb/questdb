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

package io.questdb.griffin.engine.functions.cast;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.DoubleArrayParser;
import io.questdb.cairo.sql.ArrayFunction;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.ResultTypes;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.constants.ArrayConstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;

public class CastStrToDoubleArrayFunctionFactory implements FunctionFactory {

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        if (ColumnType.decodeWeakArrayDimensionality(args.getQuick(1).getDataType()) == -1) {
            throw SqlException.$(argPositions.getQuick(1), "cannot cast string to array with unknown number of dimensions");
        }
        return null;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ResultTypes.castTarget(argTypes);
    }

    @Override
    public String getSignature() {
        return "cast(Sd[])";
    }

    @Override
    public Function newInstance(
            int position,
            @Transient ObjList<Function> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        final Function typeFunc = args.getQuick(1);
        final int type = typeFunc.getType();
        if (ColumnType.decodeWeakArrayDimensionality(type) == -1) {
            throw SqlException.$(argPositions.getQuick(1), "cannot cast string to array with unknown number of dimensions");
        }
        final Function result = new Func(args.getQuick(0), type);
        Misc.free(typeFunc);
        return result;
    }

    public static class Func extends ArrayFunction implements UnaryFunction {
        private final Function arg;
        private final int dims;
        private final DoubleArrayParser parser = new DoubleArrayParser();

        public Func(Function arg, int type) {
            this.type = type;
            this.dims = ColumnType.decodeWeakArrayDimensionality(type);
            assert dims > 0;
            this.arg = arg;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public ArrayView getArray(Record rec) {
            CharSequence str = arg.getStrA(rec);
            if (str == null || str.length() == 0) {
                return ArrayConstant.NULL;
            }
            try {
                parser.of(str, dims);
            } catch (IllegalArgumentException e) {
                parser.of(null);
            }
            return parser;
        }

        @Override
        public boolean isThreadSafe() {
            return false;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getArg()).val("::DOUBLE");
            for (int i = 0; i < dims; i++) {
                sink.val("[]");
            }
        }
    }
}
