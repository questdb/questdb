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

package io.questdb.griffin.engine.functions.table;

import io.questdb.griffin.SqlException;

/**
 * The rows start + step * i, for i from 0 below size, of a series whose step has a constant width. The record cursors walk
 * it, and the drivers of the batch engine compute any part of it.
 */
public final class ArithmeticSeries {
    // Rows already handed out. The walk counts rather than comparing value with end: neither end of the series is
    // bounds-checked, so every arithmetic position, toTop()'s start - step included, can run off the end of the
    // long range, and a comparison cannot tell a wrapped value from an in-range one.
    private long rowIndex;
    private long size;
    private long start;
    private long step;
    private long value;

    public long getSize() {
        return size;
    }

    public long getStart() {
        return start;
    }

    public long getStep() {
        return step;
    }

    /**
     * The row that {@link #next} moved to.
     */
    public long getValue() {
        return value;
    }

    public boolean next() {
        if (rowIndex >= size) {
            return false;
        }
        value = valueAt(rowIndex++);
        return true;
    }

    public void of(long start, long end, long step, int stepPosition) throws SqlException {
        if (step == 0) {
            throw SqlException.$(stepPosition, "step cannot be zero");
        }
        of(start, end, step, step > 0);
    }

    /**
     * Swaps the ends when the step runs against them, so that they bound a range.
     */
    public void of(long start, long end, long step, boolean isAscending) {
        if (start <= end && !isAscending || start >= end && isAscending) {
            final long temp = start;
            start = end;
            end = temp;
        }
        // The span between the ends can need the 64th bit, so subtract in the direction that cannot go negative
        // and divide the result as unsigned. Math.abs(step) is likewise the step's magnitude read unsigned, which
        // is what a step of Long.MIN_VALUE needs. Saturate on the +1 rather than wrapping: a count no long can
        // hold must not come back as a negative row count.
        final long steps = Long.divideUnsigned(end >= start ? end - start : start - end, Math.abs(step));
        ofRows(start, step, steps < 0 || steps == Long.MAX_VALUE ? Long.MAX_VALUE : steps + 1);
    }

    public void ofRows(long start, long step, long size) {
        this.start = start;
        this.step = step;
        this.size = size;
        toTop();
    }

    /**
     * Passes at most {@code rowCount} rows by, and returns how many. The next row is the one after them.
     */
    public long skip(long rowCount) {
        final long skipped = Math.max(0, Math.min(rowCount, size - rowIndex));
        rowIndex += skipped;
        value = valueAt(rowIndex - 1);
        return skipped;
    }

    public void toTop() {
        rowIndex = 0;
        value = valueAt(-1);
    }

    /**
     * Every row of the series fits in a long even when the span between the ends does not. The multiply may wrap
     * on the way there; two's complement carries it back, so the sum is exact for every row the size admits.
     */
    public long valueAt(long index) {
        return start + step * index;
    }
}
