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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunction;
import io.questdb.griffin.engine.functions.TimestampFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.std.Interval;
import io.questdb.std.Numbers;

class OffsetTimestampFunction extends TimestampFunction implements UnaryFunction, MonotonicTimestampFunction {
    private final long offset;
    private final Function timestampFunc;

    public OffsetTimestampFunction(Function timestamp, long offset, int timestampType) {
        super(timestampType);
        this.timestampFunc = timestamp;
        this.offset = offset;
    }

    /**
     * The {@code preservesTimestampOrder()} of the function over an argument of {@code argumentType}, returning
     * {@code type}.
     */
    static boolean preservesOrder(int argumentType, int type, long offset) {
        return argumentType == type && offset <= Long.MAX_VALUE - ColumnType.getTimestampDriver(type).getMaxValidDesignatedTimestamp();
    }

    @Override
    public Function getArg() {
        return timestampFunc;
    }

    @Override
    public long getTimestamp(Record rec) {
        final long timestamp = timestampFunc.getTimestamp(rec);
        return timestamp != Numbers.LONG_NULL ? timestamp + offset : Numbers.LONG_NULL;
    }

    @Override
    public Function getTimestampArg() {
        return timestampFunc;
    }

    @Override
    public boolean preservesTimestampOrder() {
        return preservesOrder(timestampFunc.getType(), getType(), offset);
    }

    @Override
    public int invertTimestampInterval(Interval io) {
        return MonotonicTimestampFunction.invertConstantShift(io, offset, shiftInputCeiling(getType()));
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.val(timestampFunc).val('+').val(offset);
    }
}
