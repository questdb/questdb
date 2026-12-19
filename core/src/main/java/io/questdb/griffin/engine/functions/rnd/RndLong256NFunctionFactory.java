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
import io.questdb.griffin.engine.functions.Long256Function;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.std.IntList;
import io.questdb.std.Long256;
import io.questdb.std.Long256Impl;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Rnd;
import io.questdb.std.Transient;
import io.questdb.std.str.CharSink;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

public class RndLong256NFunctionFactory implements RndFunctionFactory {

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        final int count = ((ConstantExpression) args.getQuick(0)).getInt();
        if (count < 1 || count > Integer.MAX_VALUE / 4) {
            throw SqlException.$(argPositions.getQuick(0), "invalid long256 count");
        }
        return null;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.LONG256;
    }

    @Override
    public Constness getConstness() {
        return Constness.ROW;
    }

    @Override
    public String getSignature() {
        return "rnd_long256(i)";
    }

    @Override
    public boolean isRandom() {
        return true;
    }

    @Override
    public Long256s newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) throws SqlException {
        final int count = args.getQuick(0).getInt(null);
        if (count < 1 || count > Integer.MAX_VALUE / 4) {
            throw SqlException.$(argPositions.getQuick(0), "invalid long256 count");
        }
        Misc.freeObjList(args);
        return new RndFunction(count);
    }

    private static class RndFunction extends Long256Function implements Long256s {

        private final Long256Impl long256A = new Long256Impl();
        private final Long256Impl long256B = new Long256Impl();
        private final long[] values;
        private Rnd rnd;

        public RndFunction(int count) {
            this.values = new long[count * 4];
        }

        @Override
        public void getLong256(Record rec, CharSink<?> sink) {
            Numbers.appendLong256(nextLong256(rnd, false), sink);
        }

        @Override
        public Long256 getLong256A(Record rec) {
            return nextLong256(rnd, false);
        }

        @Override
        public Long256 getLong256B(Record rec) {
            return nextLong256(rnd, true);
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
            this.rnd = executionContext.getRandom();
            prepare(rnd, null);
        }

        @Override
        public void prepare(Rnd rnd, @Nullable MemoryTracker tracker) {
            for (int i = 0, n = values.length; i < n; i++) {
                values[i] = rnd.nextLong();
            }
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("rnd_long256(").val(values.length / 4).val(')');
        }

        @Override
        public @NotNull Long256 nextLong256(Rnd rnd, boolean secondary) {
            final Long256Impl long256 = secondary ? long256B : long256A;
            int index = rnd.nextPositiveInt() % (values.length / 4);
            long256.setAll(
                    values[index * 4],
                    values[index * 4 + 1],
                    values[index * 4 + 2],
                    values[index * 4 + 3]
            );
            return long256;
        }
    }
}
