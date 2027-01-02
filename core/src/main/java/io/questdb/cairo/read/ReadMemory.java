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

package io.questdb.cairo.read;

import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * Native memory that reads fill, from an address aligned as they need it. It stays for reads that take half of it or
 * more, and goes back for reads that take less. Its tracker charges it.
 */
final class ReadMemory {
    // the memory goes back once it holds more than this many times what a read takes
    private static final int SHRINK_RATIO = 2;
    private static final long SIZE_GRANULARITY = 4096;
    private long address;
    private long raw;
    private long rawSize;
    private @Nullable MemoryTracker tracker;

    ReadMemory(@Nullable MemoryTracker tracker) {
        this.tracker = tracker;
    }

    static long alignedSize(long bytes, long alignment) {
        if (bytes <= 0) {
            return 0;
        }
        // any memory starts at a multiple of a long
        final long slack = alignment > Long.BYTES ? alignment : 0;
        return (bytes + slack + SIZE_GRANULARITY - 1) & -SIZE_GRANULARITY;
    }

    /**
     * Takes memory for {@code bytes}, from an address aligned to {@code alignment}: the same memory as before for a read
     * that takes half of it or more, new memory otherwise.
     */
    void allocate(long bytes, long alignment) {
        if (bytes == 0) {
            free();
            return;
        }
        final long size = alignedSize(bytes, alignment);
        if (rawSize < size || rawSize > SHRINK_RATIO * size) {
            free();
            raw = Unsafe.malloc(size, MemoryTag.NATIVE_TABLE_READER, tracker);
            rawSize = size;
        }
        address = (raw + alignment - 1) & -alignment;
    }

    void free() {
        if (raw != 0) {
            raw = Unsafe.free(raw, rawSize, MemoryTag.NATIVE_TABLE_READER, tracker);
            rawSize = 0;
            address = 0;
        }
    }

    long getAddress() {
        return address;
    }

    /**
     * The bytes of the memory, which its tracker charges.
     */
    long getCapacity() {
        return rawSize;
    }

    /**
     * Binds the memory, of which there is none, to the tracker that charges what it takes from now on.
     */
    void setMemoryTracker(@Nullable MemoryTracker tracker) {
        assert raw == 0 : "memory of another tracker";
        this.tracker = tracker;
    }

    /**
     * Credits the tracker that charges the memory with its bytes, and frees them later without one.
     */
    void untrack() {
        Unsafe.releaseHeldMemory(rawSize, tracker);
        tracker = null;
    }
}
