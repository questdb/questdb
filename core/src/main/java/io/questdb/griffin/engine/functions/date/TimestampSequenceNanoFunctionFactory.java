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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

public class TimestampSequenceNanoFunctionFactory implements FunctionFactory {
    private static final String NAME = "timestamp_sequence_ns";
    private static final String SIGNATURE = NAME + "(NL)";

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            ObjList<BoundExpression> args,
            IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) {
        if (args.getQuick(0) instanceof ConstantExpression c && asNanos(c) == Numbers.LONG_NULL) {
            return bindContext.nullConstant(ColumnType.TIMESTAMP_NANO, position);
        }
        return null;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.TIMESTAMP_NANO;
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
    public boolean isNonDeterministic() {
        return true;
    }

    @Override
    public boolean isStableWithinExecution() {
        return false;
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) {
        int timestampType = ColumnType.TIMESTAMP_NANO;
        Function arg = args.getQuick(0);
        if (arg.isConstant()) {
            final long start = asNanos(arg);
            if (start == Numbers.LONG_NULL) {
                CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(null, args));
                return NanosTimestampDriver.INSTANCE.getTimestampConstantNull();
            }
            Misc.free(arg);
            return new TimestampSequenceFunctionFactory.TimestampSequenceFunction(NAME, start, args.getQuick(1), timestampType);
        } else {
            return new TimestampSequenceFunctionFactory.TimestampSequenceVariableFunction(NAME, args.getQuick(0), args.getQuick(1), timestampType);
        }
    }

    @Override
    public boolean supportsRandomAccess() {
        return false;
    }

    private static long asNanos(ConstantExpression expr) {
        final int type = expr.getDataType();
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.NULL -> Numbers.LONG_NULL;
            case ColumnType.DATE -> NanosTimestampDriver.INSTANCE.fromDate(expr.getLongValue());
            case ColumnType.TIMESTAMP -> NanosTimestampDriver.INSTANCE.from(expr.getLongValue(), type);
            default -> expr.getLong();
        };
    }

    private static long asNanos(Function arg) {
        final int type = arg.getType();
        if (ColumnType.tagOf(type) == ColumnType.DATE) {
            return NanosTimestampDriver.INSTANCE.fromDate(arg.getDate(null));
        }
        return NanosTimestampDriver.INSTANCE.from(arg.getTimestamp(null), ColumnType.getTimestampType(type));
    }
}
