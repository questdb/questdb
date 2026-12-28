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

import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * Off-heap buffer holding wire-ready protocol bytes (HTTP CSV, HTTP JSON, or PGWire)
 * encoded by a parallel driver thread for one batch, together with per-row cumulative byte
 * end offsets for O(1) row-range slicing.
 * <p>
 * Extends {@link BufferOwner} so {@link BatchLease}, {@link OrderedGather}, {@link ReadyGather},
 * and {@link QueryBudget} account for its native memory and enforce backpressure identically
 * to column storage owners, recycling or freeing it automatically on last release.
 */
final class EncodedBlock extends BufferOwner {
    static final long INITIAL_DATA_CAPACITY = 16L * 1024;
    static final long MAX_BLOCK_BYTES = 16L * 1024 * 1024;

    private final ParallelEncodeContext pool;
    private long dataAddress;
    private long dataCapacity;
    private int dataLength;
    private long generation;
    private long offsetsAddress;
    private int offsetsCapacity;
    private int rowCount;
    private @Nullable MemoryTracker tracker;

    EncodedBlock(ParallelEncodeContext pool) {
        this.pool = pool;
    }

    @Override
    public long getCapacity() {
        return dataCapacity + (long) offsetsCapacity * Integer.BYTES;
    }

    @Override
    protected @Nullable Throwable free(@Nullable Throwable failure) {
        return pool.recycleBlock(this, failure);
    }

    @Override
    protected @Nullable MemoryTracker getMemoryTracker() {
        return tracker;
    }

    void finishWrite(int rowCount, int dataLength) {
        assert rowCount >= 0 && rowCount <= offsetsCapacity;
        assert dataLength >= 0 && dataLength <= dataCapacity;
        this.rowCount = rowCount;
        this.dataLength = dataLength;
    }

    void freeMemory() {
        final MemoryTracker ownerTracker = tracker;
        tracker = null;
        rowCount = 0;
        dataLength = 0;
        try {
            if (dataAddress != 0) {
                final long addr = dataAddress;
                final long cap = dataCapacity;
                dataAddress = 0;
                dataCapacity = 0;
                Unsafe.free(addr, cap, MemoryTag.NATIVE_DEFAULT, ownerTracker);
            }
        } finally {
            if (offsetsAddress != 0) {
                final long addr = offsetsAddress;
                final long bytes = (long) offsetsCapacity * Integer.BYTES;
                offsetsAddress = 0;
                offsetsCapacity = 0;
                Unsafe.free(addr, bytes, MemoryTag.NATIVE_DEFAULT, ownerTracker);
            }
        }
    }

    long getDataAddress() {
        return dataAddress;
    }

    long getDataCapacity() {
        return dataCapacity;
    }

    int getDataLength() {
        return dataLength;
    }

    long getGeneration() {
        return generation;
    }

    long getOffsetsAddress() {
        return offsetsAddress;
    }

    int getRowCount() {
        return rowCount;
    }

    void growData(long newCapacity) {
        assert dataAddress != 0 && newCapacity > dataCapacity && newCapacity <= MAX_BLOCK_BYTES;
        dataAddress = Unsafe.realloc(dataAddress, dataCapacity, newCapacity, MemoryTag.NATIVE_DEFAULT, tracker);
        dataCapacity = newCapacity;
    }

    long growthNeeded(int neededRows, long initialDataCap, @Nullable MemoryTracker targetTracker) {
        if (tracker != targetTracker && (dataAddress != 0 || offsetsAddress != 0)) {
            return initialDataCap + (long) Math.max(neededRows, BatchRuntime.BATCH_ROW_COUNT) * Integer.BYTES;
        }
        long extra = 0;
        if (offsetsAddress == 0) {
            extra += (long) Math.max(neededRows, BatchRuntime.BATCH_ROW_COUNT) * Integer.BYTES;
        } else if (offsetsCapacity < neededRows) {
            extra += (long) (neededRows - offsetsCapacity) * Integer.BYTES;
        }
        if (dataAddress == 0) {
            extra += initialDataCap;
        } else if (dataCapacity < initialDataCap) {
            extra += initialDataCap - dataCapacity;
        }
        return extra;
    }

    void openForWrite(long generation, @Nullable MemoryTracker tracker, int neededRows, long initialDataCap) {
        assert neededRows > 0 && initialDataCap > 0 && initialDataCap <= MAX_BLOCK_BYTES;
        if (this.tracker != tracker && (dataAddress != 0 || offsetsAddress != 0)) {
            freeMemory();
        }
        this.generation = generation;
        this.tracker = tracker;
        this.rowCount = 0;
        this.dataLength = 0;
        if (offsetsAddress == 0) {
            final int allocRows = Math.max(neededRows, BatchRuntime.BATCH_ROW_COUNT);
            offsetsAddress = Unsafe.malloc((long) allocRows * Integer.BYTES, MemoryTag.NATIVE_DEFAULT, tracker);
            offsetsCapacity = allocRows;
        } else if (offsetsCapacity < neededRows) {
            final long oldBytes = (long) offsetsCapacity * Integer.BYTES;
            final long newBytes = (long) neededRows * Integer.BYTES;
            offsetsAddress = Unsafe.realloc(offsetsAddress, oldBytes, newBytes, MemoryTag.NATIVE_DEFAULT, tracker);
            offsetsCapacity = neededRows;
        }
        if (dataAddress == 0) {
            dataAddress = Unsafe.malloc(initialDataCap, MemoryTag.NATIVE_DEFAULT, tracker);
            dataCapacity = initialDataCap;
        } else if (dataCapacity < initialDataCap) {
            dataAddress = Unsafe.realloc(dataAddress, dataCapacity, initialDataCap, MemoryTag.NATIVE_DEFAULT, tracker);
            dataCapacity = initialDataCap;
        }
    }

    long rowEndOffset(int rowIndex) {
        assert rowIndex >= 0 && rowIndex < rowCount;
        return Unsafe.getInt(offsetsAddress + (long) rowIndex * Integer.BYTES);
    }

    long rowStartOffset(int rowIndex) {
        assert rowIndex >= 0 && rowIndex < rowCount;
        return rowIndex == 0 ? 0L : Unsafe.getInt(offsetsAddress + (long) (rowIndex - 1) * Integer.BYTES);
    }
}
