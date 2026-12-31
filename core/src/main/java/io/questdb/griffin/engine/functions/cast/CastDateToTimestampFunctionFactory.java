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
import io.questdb.griffin.ResultTypes;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

public class CastDateToTimestampFunctionFactory implements FunctionFactory {

    /**
     * Converts a DATE operand of a comparison at TIMESTAMP_NS precision from its milliseconds, and returns any
     * other operand as it is.
     */
    public static Function toNanosOperand(Function operand, int timestampType) {
        return operand.getType() == ColumnType.DATE && ColumnType.isTimestampNano(timestampType)
                ? new Func(operand, timestampType)
                : operand;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ResultTypes.castTarget(argTypes);
    }

    @Override
    public String getSignature() {
        return "cast(Mn)";
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) {
        final Function arg = args.getQuick(0);
        final Function result = new Func(arg, args.getQuick(1).getType());
        Misc.free(args.getQuick(1));
        return result;
    }

    public static class Func extends AbstractCastToTimestampFunction {

        public Func(Function arg, int timestampType) {
            super(arg, timestampType);
        }

        @Override
        public long getTimestamp(Record rec) {
            final long value = arg.getDate(rec);
            return timestampDriver.fromDate(value);
        }
    }
}
