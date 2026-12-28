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
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * Native memory to which one owner writes what a kernel reads, such as the descriptions of columns. It stays for the next
 * execution if the owner takes it from an {@link ExecutionMemory}, and goes with the execution otherwise.
 */
public final class KeptBlock implements ExecutionMemory.Kept, QuietCloseable {
    private final @Nullable ExecutionMemory memory;
    private long address;
    private long size;
    // that of the query, which pays for the bytes where there is no memory
    private @Nullable MemoryTracker tracker;

    public KeptBlock(@Nullable ExecutionMemory memory) {
        this.memory = memory;
    }

    @Override
    public void close() {
        destroy();
    }

    @Override
    public void destroy() {
        if (address != 0) {
            if (memory != null) {
                memory.remove(this);
                address = memory.free(address, size);
            } else {
                address = Unsafe.free(address, size, MemoryTag.NATIVE_DEFAULT, tracker);
            }
        }
    }

    @Override
    public boolean isBlock() {
        return true;
    }

    @Override
    public void renew() {
        // the next user writes all that it reads
    }

    /**
     * The address of {@code size} bytes: zeroed ones, or those that the last call returned if they are as many and the
     * same tracker pays for them. {@code tracker}: that of the query, if any.
     */
    public long get(long size, @Nullable MemoryTracker tracker) {
        if (address == 0 || this.size < size || memory == null && this.tracker != tracker) {
            destroy();
            if (memory != null) {
                address = memory.calloc(size);
                memory.add(this);
            } else {
                address = Unsafe.calloc(size, MemoryTag.NATIVE_DEFAULT, tracker);
                this.tracker = tracker;
            }
            this.size = size;
        }
        return address;
    }

    /**
     * The address of the bytes, or 0 without any.
     */
    public long getAddress() {
        return address;
    }

    /**
     * Ends the execution.
     */
    public void release() {
        if (memory == null) {
            destroy();
        }
    }
}
