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

import io.questdb.cairo.TimestampDriver;
import io.questdb.std.Interval;
import io.questdb.std.LongList;
import io.questdb.std.datetime.TimeZoneRules;
import org.jetbrains.annotations.TestOnly;

/**
 * Floors timestamps with modulo relative to a timestamp from 1970-01-01, as
 * well as an offset from the epoch start.
 * <p>
 * Fused variant of timestamp_floor() and to_timezone() functions meant
 * to be used in SAMPLE BY to parallel GROUP BY SQL rewrite.
 * <p>
 * When timezone is specified, the returned timestamps are in local time.
 */
public class TimestampFloorFromOffsetFunctionFactory extends AbstractTimestampFloorFromOffsetFunctionFactory {
    private static final String NAME = TimestampFloorFunctionFactory.NAME;

    /**
     * Exposes {@link #invertFloorNamedTzIntervals} to tests outside this package so they can pass
     * counting or synthetic {@link TimeZoneRules} directly.
     */
    @TestOnly
    public static int invertFloorNamedTzIntervalsForTesting(
            LongList intervals,
            int startIndex,
            Interval scratch,
            TimestampDriver timestampDriver,
            TimeZoneRules tzRules,
            char unit,
            int stride,
            long minTimestamp,
            long maxTimestamp
    ) {
        final TimestampDriver.TimestampFloorWithOffsetMethod floorFunc = timestampDriver.getTimestampFloorWithOffsetMethod(unit);
        final long invertBucketWidth = computeFloorBucketWidth(timestampDriver, floorFunc, unit, stride, 0);
        return invertFloorNamedTzIntervals(
                intervals,
                startIndex,
                scratch,
                timestampDriver,
                tzRules,
                floorFunc,
                unit,
                stride,
                invertBucketWidth,
                minTimestamp,
                maxTimestamp
        );
    }

    @Override
    public String getSignature() {
        return NAME + "(sNnSS)";
    }

    @Override
    String getName() {
        return NAME;
    }

    @Override
    boolean isReturnUtc() {
        return false;
    }
}
