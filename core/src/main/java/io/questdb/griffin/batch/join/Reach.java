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

package io.questdb.griffin.batch.join;

import io.questdb.griffin.batch.expr.InputProjection;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.batch.kernel.NativeWindowJoins;
import io.questdb.griffin.engine.window.WindowContextImpl;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * How far a join looks from the timestamp of a master row, in units of that timestamp: {@code length}, or that times what
 * {@code column} of the master says, over {@code per}, unless the column is -1.
 */
public record Reach(long length, int column, int per) {
    // a window without a bound is empty
    static final Reach NONE = new Reach(Numbers.LONG_NULL, -1, 1);
    public static final Reach ZERO = new Reach(0, -1, 1);

    /**
     * The reach of one side of a window: {@code value} times {@code unit}, or that many of them as {@code expression} says,
     * which becomes a column of {@code master}.
     */
    static Reach of(InputProjection master, @Nullable BoundExpression expression, long value, int sign, char unit, int position, String side) throws SqlException {
        final int timestampType = master.getMetadata().getTimestampType();
        if (expression == null) {
            return new Reach(unit != 0 ? WindowContextImpl.toTimestampUnits(timestampType, value, unit, position, side) : value, -1, 1);
        }
        final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
        final long length = unit != 0 ? driver.from(1, unit) : 1;
        final int column = master.add(expression, ColumnType.LONG, side);
        // a unit is at least a nanosecond, and a timestamp counts nanoseconds or microseconds
        return length != 0 ? new Reach(sign * length, column, 1) : new Reach(sign, column, 1000);
    }

    /**
     * Writes the description that a kernel takes to {@code address}.
     */
    void put(long address) {
        Unsafe.putLong(address + NativeWindowJoins.REACH_LENGTH_OFFSET, length);
        Unsafe.putInt(address + NativeWindowJoins.REACH_COLUMN_OFFSET, column);
        Unsafe.putInt(address + NativeWindowJoins.REACH_PER_OFFSET, per);
    }
}
