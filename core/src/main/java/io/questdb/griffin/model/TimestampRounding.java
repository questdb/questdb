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

package io.questdb.griffin.model;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.std.Numbers;
import io.questdb.std.datetime.microtime.Micros;

/**
 * Converts a comparison operand to the scan's timestamp precision. The interval
 * builder applies its usual +1 or -1 for strict comparisons after conversion.
 * For example, {@code ts < 1001 ns} becomes {@code ts < 2 us}, while
 * {@code ts <= 1001 ns} becomes {@code ts <= 1 us}.
 */
public enum TimestampRounding {
    CEIL, EXACT, FLOOR, TRUNCATE;

    public static TimestampRounding lowerBound(boolean isInclusive) {
        return isInclusive ? CEIL : FLOOR;
    }

    public static TimestampRounding upperBound(boolean isInclusive) {
        return isInclusive ? FLOOR : CEIL;
    }

    public long convert(TimestampDriver driver, long value, int type) {
        if (ColumnType.isTimestampNano(type) && ColumnType.isTimestampMicro(driver.getTimestampType()) && value != Numbers.LONG_NULL) {
            return switch (this) {
                case CEIL -> Numbers.ceilDiv(value, Micros.MICRO_NANOS);
                // No microsecond equals a fractional microsecond. Like NULL on a
                // designated timestamp, this point contributes no matching rows.
                case EXACT -> value % Micros.MICRO_NANOS == 0 ? value / Micros.MICRO_NANOS : Numbers.LONG_NULL;
                case FLOOR -> Math.floorDiv(value, Micros.MICRO_NANOS);
                case TRUNCATE -> driver.from(value, type);
            };
        }
        return driver.from(value, type);
    }
}
