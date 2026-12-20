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

package io.questdb.griffin.engine.functions.date;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.TimestampFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import org.jetbrains.annotations.Nullable;

public class TimestampShuffleFunctionFactory implements FunctionFactory {
    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            ObjList<BoundExpression> args,
            IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) {
        final ConstantExpression arg0 = (ConstantExpression) args.getQuick(0);
        final ConstantExpression arg1 = (ConstantExpression) args.getQuick(1);
        final int timestampType = ColumnType.getImplicitTimestampType(arg0.getDataType(), arg1.getDataType());
        final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
        final long start = asTimestamp(arg0, driver);
        final long end = asTimestamp(arg1, driver);
        if (start == Numbers.LONG_NULL || end == Numbers.LONG_NULL) {
            return bindContext.nullConstant(timestampType, position);
        }
        return null;
    }

    @Override
    public Constness getConstness() {
        return Constness.ROW;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.getImplicitTimestampType(argTypes.getQuick(0), argTypes.getQuick(1));
    }

    @Override
    public String getSignature() {
        return "timestamp_shuffle(nn)";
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
    ) {
        Function arg = args.getQuick(0);
        Function arg2 = args.getQuick(1);
        int timestampType = ColumnType.getImplicitTimestampType(arg.getType(), arg2.getType());
        TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
        long start = asTimestamp(arg, driver);
        long end = asTimestamp(arg2, driver);
        if (start == Numbers.LONG_NULL || end == Numbers.LONG_NULL) {
            final Function result = driver.getTimestampConstantNull();
            Misc.freeObjList(args);
            return result;
        }

        if (start <= end) {
            Misc.freeObjList(args);
            return new TimestampShuffleFunction(start, end, timestampType);
        } else {
            Misc.freeObjList(args);
            return new TimestampShuffleFunction(end, start, timestampType);
        }
    }

    private static long asTimestamp(ConstantExpression arg, TimestampDriver driver) {
        final int type = arg.getDataType();
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.NULL -> Numbers.LONG_NULL;
            case ColumnType.DATE -> driver.fromDate(arg.getLongValue());
            case ColumnType.TIMESTAMP -> driver.from(arg.getLongValue(), type);
            default -> arg.getLong();
        };
    }

    private static long asTimestamp(Function arg, TimestampDriver driver) {
        final int type = arg.getType();
        if (ColumnType.tagOf(type) == ColumnType.DATE) {
            return driver.fromDate(arg.getDate(null));
        }
        return driver.from(arg.getTimestamp(null), ColumnType.getTimestampType(type));
    }

    private static class TimestampShuffleFunction extends TimestampFunction {
        private final long end;
        private final long start;
        private Rnd rnd;

        public TimestampShuffleFunction(long start, long end, int columnType) {
            super(columnType);
            this.start = start;
            this.end = end;
        }

        @Override
        public long getTimestamp(Record rec) {
            return start == end ? start : start + rnd.nextPositiveLong() % (end - start);
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
            rnd = executionContext.getRandom();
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
            sink.val("timestamp_shuffle(").val(start).val(',').val(end).val(')');
        }

        @Override
        public void toTop() {
            rnd.reset();
        }
    }
}
