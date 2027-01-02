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

package io.questdb.griffin.batch.scan;

/**
 * Tracks a scan reader's window byte budget across base configuration and dynamic memory-pressure
 * shrinking. Zero {@link #effective()} represents an unbounded budget; positive budgets clamp to
 * at least {@code minFloor} (e.g. {@code 2} when callers halve the budget across current and ahead
 * windows so {@link #halfBudget()} never truncates to zero).
 */
public final class WindowBudget {
    private final long minFloor;
    private long baseLimit;
    private long effective;
    private long maxLimit;

    public WindowBudget(long minFloor) {
        this(0L, minFloor);
    }

    public WindowBudget(long maxLimit, long minFloor) {
        assert minFloor >= 1L;
        this.minFloor = Math.max(1L, minFloor);
        this.maxLimit = Math.max(0L, maxLimit);
    }

    public static int alignedRows(long budgetBytes, long rowBytes, int batchRows) {
        assert batchRows > 0;
        final int step = Math.max(1, batchRows);
        final long rows = Math.min(Integer.MAX_VALUE, Math.max(0L, budgetBytes) / Math.max(1L, rowBytes));
        return (int) Math.max(step, (rows / step) * step);
    }

    public int alignedHalfRows(long rowBytes, int batchRows) {
        return alignedRows(halfBudget(), rowBytes, batchRows);
    }

    public int alignedRows(long rowBytes, int batchRows) {
        return alignedRows(effective, rowBytes, batchRows);
    }

    public long alignedRowsLong(long rowBytes, int batchRows) {
        assert batchRows > 0;
        final int step = Math.max(1, batchRows);
        final long batches = Math.max(0L, effective) / Math.max(1L, rowBytes) / step;
        return Math.max(step, batches * step);
    }

    public long configure(long maxLimit, long baseLimit) {
        this.maxLimit = Math.max(0L, maxLimit);
        return setBase(baseLimit);
    }

    public long effective() {
        return effective;
    }

    public long forceLimit(long bytes) {
        final long raw = capDynamic(bytes);
        effective = Math.max(minFloor, raw);
        return raw;
    }

    public long halfBudget() {
        return effective >>> 1;
    }

    public boolean isLimited() {
        return effective > 0L;
    }

    public long limit(long bytes) {
        if (effective == 0L) {
            return -1L;
        }
        final long raw = capDynamic(bytes);
        effective = Math.max(minFloor, raw);
        return raw;
    }

    public void reset() {
        baseLimit = 0L;
        effective = 0L;
    }

    public long setBase(long bytes) {
        final long clamped = Math.max(0L, bytes);
        final long raw = maxLimit > 0L && (clamped == 0L || clamped > maxLimit) ? maxLimit : clamped;
        baseLimit = raw;
        effective = raw > 0L ? Math.max(minFloor, raw) : 0L;
        return raw;
    }

    private long capDynamic(long bytes) {
        final long clamped = Math.max(0L, bytes);
        final long cap = baseLimit > 0L ? baseLimit : maxLimit;
        return cap > 0L && clamped > cap ? cap : clamped;
    }
}
