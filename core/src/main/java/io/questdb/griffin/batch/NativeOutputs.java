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

package io.questdb.griffin.batch;

import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * The memory a {@link BatchView} has for the columns that a {@link NativeExpressionState} computes, all of them together:
 * the Rust engine writes them, and the columns read them in place. Any state may compute into it, whatever its
 * expressions. A view that publishes takes it from its {@link BufferPool}, as it takes a {@link ColumnBuffer}, and a
 * batch that keeps the columns holds it and nothing of the input they were computed from.
 */
final class NativeOutputs implements QuietCloseable {
    /** The entry of the pool, or null for the memory of a view that owns it. */
    final @Nullable BufferPool.OutputsAllocation allocation;
    // the Rust values, 0 until an evaluation needs them, and again once the pool freed their memory
    private long address;
    private long capacity;
    // the address of what the last evaluation wrote, which the values keep there
    private long description;
    private boolean isFixedSize;
    private @Nullable MemoryTracker tracker;
    private long writtenBytes;

    NativeOutputs(@Nullable BufferPool.OutputsAllocation allocation) {
        this.allocation = allocation;
    }

    @Override
    public void close() {
        if (address != 0) {
            NativeExpressions.destroyValues(address);
            address = 0;
        }
        capacity = 0;
        writtenBytes = 0;
    }

    /**
     * Forgets the columns but keeps the memory for the next batch.
     */
    void clear() {
        writtenBytes = 0;
    }

    /**
     * The bytes of the memory.
     */
    long getCapacity() {
        return capacity;
    }

    /**
     * The address of the Rust values, which an evaluation writes, see {@link NativeExpressions#evaluate}.
     */
    long getAddress() {
        if (address == 0) {
            address = NativeExpressions.createValues(Unsafe.getNativeAllocator(MemoryTag.NATIVE_DEFAULT, tracker), tracker);
            description = NativeExpressions.describeValues(address);
        }
        return address;
    }

    /**
     * The address of the descriptions of the columns the last evaluation wrote.
     */
    long getDescriptions() {
        return Unsafe.getLong(description + NativeExpressions.VALUES_DESC_OUTPUTS_OFFSET);
    }

    /**
     * The bytes the columns of the last evaluation take in the memory.
     */
    long getWrittenBytes() {
        return writtenBytes;
    }

    /**
     * Whether no column of the last evaluation has values of varying sizes, whose memory grows with them.
     */
    boolean isFixedSize() {
        return isFixedSize;
    }

    /**
     * Takes the sizes of what the last evaluation that completed wrote; one that failed wrote no column.
     */
    void measure(boolean isFixedSize) {
        this.isFixedSize = isFixedSize;
        if (address != 0) {
            capacity = Unsafe.getLong(description + NativeExpressions.VALUES_DESC_CAPACITY_OFFSET);
            writtenBytes = Unsafe.getLong(description + NativeExpressions.VALUES_DESC_WRITTEN_OFFSET);
        }
    }

    /**
     * Charges the memory to {@code tracker}: only outputs without memory change theirs.
     */
    void setMemoryTracker(@Nullable MemoryTracker tracker) {
        assert address == 0 || this.tracker == tracker;
        this.tracker = tracker;
    }
}
