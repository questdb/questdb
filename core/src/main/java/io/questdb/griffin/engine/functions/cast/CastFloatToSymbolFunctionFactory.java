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
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.constants.SymbolConstant;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import io.questdb.std.str.StringSink;

public class CastFloatToSymbolFunctionFactory implements FunctionFactory {
    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.SYMBOL;
    }

    @Override
    public String getSignature() {
        return "cast(Fk)";
    }

    @Override
    public Function newInstance(
            int position,
            @Transient ObjList<Function> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) {
        final Function arg = args.getQuick(0);
        if (arg.isConstant()) {
            if (Numbers.isNull(arg.getFloat(null))) {
                Misc.freeObjList(args);
                return SymbolConstant.NULL;
            }
            final StringSink sink = Misc.getThreadLocalSink();
            sink.put(arg.getFloat(null));
            final Function result = SymbolConstant.newInstance(sink);
            Misc.freeObjList(args);
            return result;
        }
        Misc.free(args.getQuick(1));
        return new Func(arg, position);
    }

    public static class Func extends AbstractCastToSymbolFunction {

        public Func(Function arg) {
            this(arg, 0);
        }

        public Func(Function arg, int position) {
            super(arg, position);
        }

        private static long keyOf(float value) {
            return Numbers.isNull(value) ? Numbers.LONG_NULL : Float.floatToIntBits(value);
        }

        public int intern(float value) {
            return internKey(keyOf(value));
        }

        public CharSequence text(float value, boolean secondary) {
            return keyText(keyOf(value), secondary);
        }

        @Override
        protected void formatKey(long key, StringSink sink) {
            sink.put(Float.intBitsToFloat((int) key));
        }

        @Override
        protected long keyOf(Record rec) {
            return keyOf(arg.getFloat(rec));
        }
    }
}
