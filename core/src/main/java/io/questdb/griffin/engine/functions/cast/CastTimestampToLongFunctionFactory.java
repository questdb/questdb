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
import io.questdb.griffin.engine.functions.MonotonicTimestampFunction;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunctionFactory;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

public class CastTimestampToLongFunctionFactory implements FunctionFactory, MonotonicTimestampFunctionFactory {
    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.LONG;
    }

    @Override
    public String getSignature() {
        return "cast(Nl)";
    }

    @Override
    public int getTimestampArgumentIndex(FunctionExpression call, ConstantArguments arguments) {
        return 0;
    }

    @Override
    public int invertTimestampInterval(FunctionExpression call, Interval io, boolean isTimestampArgMonotonic, ConstantArguments arguments) {
        return MonotonicTimestampFunction.EXACT;
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) {
        Misc.free(args.getQuick(1));
        return new Func(args.getQuick(0));
    }

    @Override
    public boolean mapTimestampRange(FunctionExpression call, ConstantArguments arguments, Interval range) {
        return true;
    }

    @Override
    public boolean preservesTimestampOrder(FunctionExpression call, ConstantArguments arguments) {
        return true;
    }

    private static class Func extends AbstractCastToLongFunction implements MonotonicTimestampFunction {
        public Func(Function arg) {
            super(arg);
        }

        @Override
        public long getLong(Record rec) {
            return arg.getTimestamp(rec);
        }

        @Override
        public Function getTimestampArg() {
            return arg;
        }

        @Override
        public boolean preservesTimestampOrder() {
            return true;
        }

        @Override
        public int invertTimestampInterval(Interval io) {
            // The long value is the timestamp epoch in the column's own unit, so the
            // preimage is the queried range unchanged.
            return EXACT;
        }
    }
}
