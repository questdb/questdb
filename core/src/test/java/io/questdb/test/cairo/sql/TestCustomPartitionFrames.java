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

package io.questdb.test.cairo.sql;

import io.questdb.cairo.sql.PartitionFrameState;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;

/**
 * Shared test utilities for allocating zero-initialized {@link PartitionFrameState}
 * ABI structs without duplicating raw header/summary offsets across test suites.
 */
public final class TestCustomPartitionFrames {
    public static final int HEADER_LONGS = (int) (PartitionFrameState.HEADER_BYTES / Long.BYTES);

    private TestCustomPartitionFrames() {
    }

    /**
     * Allocates a zero-initialized single-window {@link PartitionFrameState} struct.
     * Caller frees with {@code Unsafe.free(addr, stateBytes(), MemoryTag.NATIVE_DEFAULT)}.
     */
    public static long allocState(long rows, long flags) {
        return allocState(1, rows, flags);
    }

    /**
     * Allocates a zero-initialized multi-window {@link PartitionFrameState} struct
     * where every window carries {@code rowsPerWindow} base/logical rows and {@code flags}.
     * Caller frees with {@code Unsafe.free(addr, stateBytes(windowCount), MemoryTag.NATIVE_DEFAULT)}.
     */
    public static long allocState(int windowCount, long rowsPerWindow, long flags) {
        final long addr = Unsafe.calloc(stateBytes(windowCount), MemoryTag.NATIVE_DEFAULT);
        final long summaries = addr + HEADER_LONGS * Long.BYTES;
        final long totalRows = (long) windowCount * rowsPerWindow;
        Unsafe.getUnsafe().putLong(addr, summaries);                    // HEADER_SUMMARIES_ADDR
        Unsafe.getUnsafe().putLong(addr + Long.BYTES, windowCount);     // HEADER_WINDOW_COUNT
        Unsafe.getUnsafe().putLong(addr + 2 * Long.BYTES, totalRows);   // HEADER_LOGICAL_ROWS
        Unsafe.getUnsafe().putLong(addr + 3 * Long.BYTES, 1);           // HEADER_HAS_CUSTOM_FRAMES
        Unsafe.getUnsafe().putLong(addr + 4 * Long.BYTES, rowsPerWindow); // HEADER_SUBFRAME_SIZE
        Unsafe.getUnsafe().putLong(addr + 5 * Long.BYTES, totalRows);   // HEADER_BASE_ROWS
        for (int w = 0; w < windowCount; w++) {
            final long off = summaries + (long) w * PartitionFrameState.SUMMARY_LONGS * Long.BYTES;
            Unsafe.getUnsafe().putLong(off + PartitionFrameState.SUMMARY_BASE_ROWS * Long.BYTES, rowsPerWindow);
            Unsafe.getUnsafe().putLong(off + PartitionFrameState.SUMMARY_LOGICAL_ROWS * Long.BYTES, rowsPerWindow);
            Unsafe.getUnsafe().putLong(off + PartitionFrameState.SUMMARY_FLAGS * Long.BYTES, flags);
        }
        return addr;
    }

    public static long stateBytes() {
        return stateBytes(1);
    }

    public static long stateBytes(int windowCount) {
        return (HEADER_LONGS + (long) windowCount * PartitionFrameState.SUMMARY_LONGS) * Long.BYTES;
    }
}
