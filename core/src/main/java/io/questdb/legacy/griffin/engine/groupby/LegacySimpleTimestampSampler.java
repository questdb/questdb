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

package io.questdb.legacy.griffin.engine.groupby;

import io.questdb.griffin.engine.groupby.SimpleTimestampSampler;
import io.questdb.griffin.engine.groupby.TimestampSampler;

/**
 * The fixed-size bucket sampler of the legacy planner, which rounds as master's {@link SimpleTimestampSampler} did.
 * The shared sampler floors every value to the grid line at or before it, where master's kept the grid line above a
 * value in [0, start) that falls between two grid lines. The SAMPLE BY cursors of the legacy planner depend on that
 * round-up. When an execution samples in the time zone although code generation converted FROM to UTC,
 * {@link AbstractNoRecordSampleByCursor} adds the offset of the execution to FROM, and for a zone behind UTC the
 * round-up picks the first bucket, the grid line at or after that shifted FROM, where a floor adds a bucket before
 * FROM. A grid that WITH OFFSET starts after the epoch also takes the rows before its start into its first bucket.
 */
public class LegacySimpleTimestampSampler extends SimpleTimestampSampler {
    private long start;

    public LegacySimpleTimestampSampler(long bucket, int timestampType) {
        super(bucket, timestampType);
    }

    /**
     * Returns the sampler the legacy planner samples with: a legacy copy of a fixed-size bucket sampler, and any
     * other sampler, which rounds as master's did, as it is.
     */
    public static TimestampSampler of(TimestampSampler sampler) {
        if (sampler.getClass() == SimpleTimestampSampler.class) {
            return new LegacySimpleTimestampSampler(sampler.getBucketSize(), sampler.getTimestampType());
        }
        return sampler;
    }

    @Override
    public long round(long value) {
        final long bucket = getBucketSize();
        long q = (value - start) / bucket;
        // The division truncates towards zero. Below the grid start, the decrement floors a value that falls between
        // two grid lines, except for a value in [0, start), which keeps the grid line above it.
        if (value < 0 && value < start && q * bucket != value - start) {
            q = q - 1;
        }
        return start + q * bucket;
    }

    @Override
    public void setOffset(long timestamp) {
        super.setOffset(timestamp);
        this.start = timestamp;
    }

    @Override
    public void setStart(long timestamp) {
        super.setStart(timestamp);
        this.start = timestamp;
    }
}
