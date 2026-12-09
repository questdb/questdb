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

package io.questdb.griffin.engine.functions.rnd;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.ByteFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;

public class RndByteCCFunctionFactory implements FunctionFactory {

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        final byte lo = (byte) SharedRandom.asInt((ConstantExpression) args.getQuick(0));
        final byte hi = (byte) SharedRandom.asInt((ConstantExpression) args.getQuick(1));
        if (lo < hi) {
            return null;
        }
        throw SqlException.position(position).put("invalid range");
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.BYTE;
    }

    @Override
    public Constness getConstness() {
        return Constness.ROW;
    }

    @Override
    public String getSignature() {
        return "rnd_byte(ii)";
    }

    @Override
    public boolean isRandom() {
        return true;
    }

    @Override
    public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) throws SqlException {
        byte lo = (byte) args.getQuick(0).getInt(null);
        byte hi = (byte) args.getQuick(1).getInt(null);

        if (lo < hi) {
            Misc.freeObjList(args);
            return new RndFunction(lo, hi);
        }

        throw SqlException.position(position).put("invalid range");
    }

    private static class RndFunction extends ByteFunction implements Function {
        private final byte lo;
        private final byte range;
        private Rnd rnd;

        public RndFunction(byte lo, byte hi) {
            this.lo = lo;
            this.range = (byte) (hi - lo + 1);
        }

        @Override
        public byte getByte(Record rec) {
            short s = rnd.nextShort();
            if (s < 0) {
                return (byte) (lo - s % range);
            }
            return (byte) (lo + s % range);
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
            this.rnd = executionContext.getRandom();
        }

        @Override
        public boolean isNonDeterministic() {
            return true;
        }

        @Override
        public boolean isRandom() {
            return true;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("rnd_byte(").val(lo).val(',').val(range).val(')');
        }
    }
}
