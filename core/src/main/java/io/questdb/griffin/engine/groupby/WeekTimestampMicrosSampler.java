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

package io.questdb.griffin.engine.groupby;

import io.questdb.cairo.ColumnType;
import io.questdb.std.Numbers;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.CharSink;
import org.jetbrains.annotations.NotNull;

public class WeekTimestampMicrosSampler implements TimestampSampler {
    private final long bucket;
    private final int stepWeeks;
    private boolean hasOrigin;
    private long start;

    public WeekTimestampMicrosSampler(int stepWeeks) {
        this.stepWeeks = stepWeeks;
        this.bucket = stepWeeks * Micros.WEEK_MICROS;
    }

    @Override
    public long getApproxBucketSize() {
        return bucket;
    }

    @Override
    public long getBucketSize() {
        return bucket;
    }

    @Override
    public int getTimestampType() {
        return ColumnType.TIMESTAMP_MICRO;
    }

    @Override
    public long nextTimestamp(long timestamp) {
        // the bucket after the NULL bucket, which starts below the smallest timestamp, starts at the first grid line
        if (timestamp == Numbers.LONG_NULL) {
            return round(Long.MIN_VALUE + bucket);
        }
        try {
            return Math.addExact(timestamp, bucket);
        } catch (ArithmeticException e) {
            return Long.MAX_VALUE;
        }
    }

    @Override
    public long nextTimestamp(long timestamp, long numSteps) {
        if (timestamp == Numbers.LONG_NULL && numSteps > 0) {
            return nextTimestamp(nextTimestamp(timestamp), numSteps - 1);
        }
        try {
            return Math.addExact(timestamp, Math.multiplyExact(numSteps, bucket));
        } catch (ArithmeticException e) {
            return Long.MAX_VALUE;
        }
    }

    @Override
    public long previousTimestamp(long timestamp) {
        return CommonUtils.floorWithRemainder(timestamp, bucket);
    }

    @Override
    public long round(long value) {
        if (start != 0 || !hasOrigin) {
            return Micros.floorWW(value, stepWeeks, start);
        }
        // weeks from an origin at the epoch start on its Thursday, not on the calendar's Monday
        return value < 0 ? 0 : value - value % bucket;
    }

    /**
     * Aligns the weeks to the calendar offset: a zero offset keeps the calendar's Monday, and any other anchors the
     * weeks at the epoch shifted by the offset.
     */
    @Override
    public void setOffset(long timestamp) {
        this.start = timestamp;
        this.hasOrigin = false;
    }

    @Override
    public void setStart(long timestamp) {
        this.start = timestamp;
        this.hasOrigin = true;
    }

    @Override
    public void toSink(@NotNull CharSink<?> sink) {
        sink.putAscii("WeekTsSampler");
    }
}
