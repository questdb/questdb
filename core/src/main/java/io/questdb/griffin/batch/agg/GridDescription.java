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

package io.questdb.griffin.batch.agg;

import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.KeptBlock;
import io.questdb.griffin.batch.kernel.NativeSampleBy;
import io.questdb.std.MemoryTracker;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.str.DirectUtf8Sink;
import org.jetbrains.annotations.Nullable;

/**
 * The description of the grid of the buckets of a SAMPLE BY, see {@link NativeSampleBy#GRID_SIZE}, which one thread has the
 * kernels read.
 */
final class GridDescription implements QuietCloseable {
    private final KeptBlock block;
    private final boolean isNano;
    private final long stride;
    private final char unit;
    private final DirectUtf8Sink zone = new DirectUtf8Sink(32, false);
    private long address;

    GridDescription(boolean isNano, long stride, char unit) {
        this(isNano, stride, unit, null);
    }

    GridDescription(boolean isNano, long stride, char unit, @Nullable ExecutionMemory memory) {
        this.block = new KeptBlock(memory);
        this.isNano = isNano;
        this.stride = stride;
        this.unit = unit;
    }

    @Override
    public void close() {
        address = 0;
        block.close();
        zone.close();
    }

    /**
     * Describes a grid and returns the address of the description, which stays until the next one. The buckets follow the
     * local time of {@code timezone}, or a time that runs {@code ahead} of UTC. One of them starts at {@code origin} in
     * that time, or as the calendar has them start for {@link io.questdb.std.Numbers#LONG_NULL}. The first bucket is
     * {@code first}, which the rows before it fall into as well, or there is none for {@code LONG_NULL}, and a fill adds
     * none at {@code end} or after it.
     */
    long describe(@Nullable CharSequence timezone, long ahead, long origin, long first, long end) {
        if (timezone != null) {
            zone.reopen();
            zone.clear();
            zone.put(timezone);
        }
        Unsafe.putLong(address + NativeSampleBy.GRID_ZONE_OFFSET, timezone != null ? zone.ptr() : 0);
        Unsafe.putLong(address + NativeSampleBy.GRID_ZONE_SIZE_OFFSET, timezone != null ? zone.size() : 0);
        Unsafe.putLong(address + NativeSampleBy.GRID_AHEAD_OFFSET, ahead);
        Unsafe.putLong(address + NativeSampleBy.GRID_ORIGIN_OFFSET, origin);
        Unsafe.putLong(address + NativeSampleBy.GRID_FIRST_OFFSET, first);
        Unsafe.putLong(address + NativeSampleBy.GRID_END_OFFSET, end);
        return address;
    }

    /**
     * Where a kernel writes the first instant or bucket, from which the caller finds the grid.
     */
    long getFirstAddress() {
        return address + NativeSampleBy.GRID_FIRST_OFFSET;
    }

    void open() {
        open(null);
    }

    void open(@Nullable MemoryTracker tracker) {
        if (address == 0) {
            address = block.get(NativeSampleBy.GRID_SIZE, tracker);
        }
        Unsafe.putLong(address + NativeSampleBy.GRID_STRIDE_OFFSET, stride);
        Unsafe.putInt(address + NativeSampleBy.GRID_UNIT_OFFSET, unit);
        Unsafe.putInt(address + NativeSampleBy.GRID_IS_NANO_OFFSET, isNano ? 1 : 0);
    }

    void release() {
        address = 0;
        block.release();
        zone.close();
    }
}
