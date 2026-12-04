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

import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunction;
import io.questdb.griffin.engine.functions.TimestampFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.std.Interval;

class OffsetTimestampFunction extends TimestampFunction implements UnaryFunction, MonotonicTimestampFunction {
    private final long offset;
    private final Function timestamp;

    public OffsetTimestampFunction(Function timestamp, long offset, int timestampType) {
        super(timestampType);
        this.timestamp = timestamp;
        this.offset = offset;
    }

    @Override
    public Function getArg() {
        return timestamp;
    }

    @Override
    public long getTimestamp(Record rec) {
        return timestamp.getTimestamp(rec) + offset;
    }

    @Override
    public Function getTimestampArg() {
        return timestamp;
    }

    @Override
    public boolean preservesTimestampOrder() {
        return timestamp.getType() == getType()
                && offset <= Long.MAX_VALUE - timestampDriver.getMaxDesignatedTimestamp();
    }

    @Override
    public int invertTimestampInterval(Interval io) {
        return MonotonicTimestampFunction.invertConstantShift(
                io,
                offset,
                shiftInputFloor(),
                shiftInputCeiling(getType()),
                hasOpenLowerCastUnderflow(),
                hasOpenUpperCastOverflow()
        );
    }

    @Override
    public long minOutputTimestamp() {
        return MonotonicTimestampFunction.shiftedFloor(shiftInputFloor(), offset, shiftInputCeiling(getType()));
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.val(timestamp).val('+').val(offset);
    }
}
