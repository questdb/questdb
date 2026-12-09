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
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.TimestampFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;

public class RndTimestampFunctionFactory implements FunctionFactory {
    private static final String NAME = "rnd_timestamp";
    private static final String SIGNATURE = NAME + "(nni)";

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        final TimestampDriver driver = MicrosTimestampDriver.INSTANCE;
        final long lo = SharedRandom.asTimestamp((ConstantExpression) args.getQuick(0), driver);
        final long hi = SharedRandom.asTimestamp((ConstantExpression) args.getQuick(1), driver);
        final int nanRate = SharedRandom.asInt((ConstantExpression) args.getQuick(2));
        if (nanRate < 0) {
            throw SqlException.$(argPositions.getQuick(2), "invalid NaN rate");
        }
        if (lo < hi) {
            return null;
        }
        throw SqlException.$(position, "invalid range");
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.TIMESTAMP_MICRO;
    }

    @Override
    public Constness getConstness() {
        return Constness.ROW;
    }

    @Override
    public String getSignature() {
        return SIGNATURE;
    }

    @Override
    public boolean isRandom() {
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
        Function arg = args.getQuick(0);
        Function arg2 = args.getQuick(1);
        TimestampDriver driver = MicrosTimestampDriver.INSTANCE;
        final long lo = driver.from(arg.getTimestamp(null), arg.getType());
        final long hi = driver.from(arg2.getTimestamp(null), arg2.getType());
        final int nanRate = args.getQuick(2).getInt(null);

        if (nanRate < 0) {
            throw SqlException.$(argPositions.getQuick(2), "invalid NaN rate");
        }

        if (lo < hi) {
            Misc.freeObjList(args);
            return new RndTimestampFunctionFactory.Func(NAME, lo, hi, nanRate, ColumnType.TIMESTAMP_MICRO);
        }

        throw SqlException.$(position, "invalid range");
    }

    public static class Func extends TimestampFunction implements Function {
        private final long lo;
        private final CharSequence name;
        private final int nanRate;
        private final long range;
        private Rnd rnd;

        public Func(CharSequence name, long lo, long hi, int nanRate, int timestampType) {
            super(timestampType);
            this.lo = lo;
            this.name = name;
            this.range = hi - lo + 1;
            this.nanRate = nanRate + 1;
        }

        @Override
        public long getTimestamp(Record rec) {
            if ((rnd.nextInt() % nanRate) == 1) {
                return Numbers.LONG_NULL;
            }
            return lo + rnd.nextPositiveLong() % range;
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
        public boolean shouldMemoize() {
            return true;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(name).val("(").val(lo).val(',').val(range + lo - 1).val(',').val(nanRate - 1).val(')');
        }
    }
}
