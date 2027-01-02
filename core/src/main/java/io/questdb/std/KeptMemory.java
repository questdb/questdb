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

package io.questdb.std;

import org.jetbrains.annotations.Nullable;

/**
 * The memory of native objects that stay from one execution of a query to the next, which spares a query of few rows the
 * making of them. The objects take it from the {@link #getAllocator allocators} of this one, and Java takes what it
 * describes to them from {@link #calloc}.
 * <p>
 * An execution pays for what it takes itself, as it would without this memory, and not for what it finds: what stays is
 * little, see {@link #getBytes()}, and nobody pays for it, neither between two executions nor while the next one runs. So
 * the limit that the first execution fits, which has to take all of it, fits those after it too.
 * <p>
 * An execution has one of its own, as the executions of a factory may overlap.
 */
public final class KeptMemory implements QuietCloseable {
    private final int[] memoryTags;
    // an allocator for native code by memory tag, and behind them the bytes that each of these and calloc() gave out
    private long block;
    // the bytes that the execution found
    private long foundBytes;
    // of objects that take their memory elsewhere, see count()
    private volatile long heldBytes;
    private boolean isOpen;
    private @Nullable MemoryTracker tracker;
    // the tags, by bit, whose objects took their allocator, and behind them that of calloc(): the others have no bytes
    private volatile int usedTags;

    /**
     * {@code memoryTags}: those of the objects.
     */
    public KeptMemory(int... memoryTags) {
        this.memoryTags = memoryTags;
    }

    /**
     * Begins an execution, whose {@code tracker}, or none, pays for what the objects take until {@link #end()}.
     */
    public void begin(@Nullable MemoryTracker tracker) {
        assert !isOpen : "an execution begins before the last one ended";
        if (block == 0) {
            block = Unsafe.calloc(blockSize(), MemoryTag.NATIVE_DEFAULT);
        }
        foundBytes = getBytes();
        this.tracker = tracker;
        if (tracker != null) {
            tracker.nameWorkload();
            setTracker(tracker.nativeAddress());
        }
        isOpen = true;
    }

    /**
     * Zeroed memory of {@code bytes} bytes for what Java writes, once an execution began.
     */
    public long calloc(long bytes) {
        final long address = Unsafe.calloc(bytes, MemoryTag.NATIVE_DEFAULT, tracker);
        if ((usedTags & 1 << memoryTags.length) == 0) {
            use(memoryTags.length);
        }
        Unsafe.getAndAddLong(null, usedAddress(memoryTags.length), bytes);
        return address;
    }

    /**
     * Frees the allocators. The owner has destroyed its objects.
     */
    @Override
    public void close() {
        assert !isOpen : "the memory of an execution that runs";
        assert getBytes() == 0 : "native objects outlive their memory";
        if (block != 0) {
            block = Unsafe.free(block, blockSize(), MemoryTag.NATIVE_DEFAULT);
            usedTags = 0;
        }
    }

    /**
     * Counts {@code bytes} more, or fewer, of an object that takes its memory elsewhere. Its owner evens the tracker.
     */
    public synchronized void count(long bytes) {
        heldBytes += bytes;
        foundBytes += bytes;
    }

    /**
     * Ends the execution, if one runs: its tracker is even.
     */
    public void end() {
        if (isOpen) {
            isOpen = false;
            if (tracker != null) {
                tracker.settle(foundBytes - getBytes());
                setTracker(0);
                tracker = null;
            }
        }
    }

    /**
     * Frees memory of {@link #calloc}, and returns 0.
     */
    public long free(long address, long bytes) {
        Unsafe.getAndAddLong(null, usedAddress(memoryTags.length), -bytes);
        return Unsafe.free(address, bytes, MemoryTag.NATIVE_DEFAULT, tracker);
    }

    /**
     * The {@code *const QdbAllocator} of the objects of {@code memoryTag}, once an execution began.
     */
    public long getAllocator(int memoryTag) {
        assert isOpen : "no execution pays for the memory";
        final int index = indexOf(memoryTag);
        if ((usedTags & 1 << index) == 0) {
            use(index);
        }
        return allocator(index);
    }

    /**
     * The bytes of the native allocator block currently allocated, or 0 when closed.
     */
    public long getBlockSize() {
        return block == 0 ? 0 : blockSize();
    }

    /**
     * The bytes that the objects and what Java wrote for them take, while no native call runs that allocates.
     */
    public long getBytes() {
        long bytes = heldBytes;
        for (int tags = usedTags; tags != 0; tags &= tags - 1) {
            bytes += Unsafe.getLongVolatile(usedAddress(Integer.numberOfTrailingZeros(tags)));
        }
        return bytes;
    }

    /**
     * The bytes that the objects of {@code memoryTag} take of {@link #getBytes()}, including the bytes of {@link #calloc} and
     * {@link #count} for {@link MemoryTag#NATIVE_DEFAULT}.
     */
    public long getBytes(int memoryTag) {
        if (block == 0) {
            return 0;
        }
        long bytes = 0;
        for (int i = 0; i < memoryTags.length; i++) {
            if (memoryTags[i] == memoryTag) {
                bytes += Unsafe.getLongVolatile(usedAddress(i));
                break;
            }
        }
        if (memoryTag == MemoryTag.NATIVE_DEFAULT) {
            bytes += heldBytes + Unsafe.getLongVolatile(usedAddress(memoryTags.length));
        }
        return bytes;
    }

    /**
     * Has the execution pay for what it found as well, as it frees all of the memory in the end.
     */
    public void payForFound() {
        if (tracker != null) {
            tracker.settle(foundBytes);
        }
        foundBytes = 0;
    }

    private long allocator(int index) {
        return block + index * Unsafe.QDB_ALLOCATOR_SIZE;
    }

    private long blockSize() {
        return usedAddress(memoryTags.length + 1) - block;
    }

    private int indexOf(int memoryTag) {
        int i = 0;
        while (memoryTags[i] != memoryTag) {
            i++;
        }
        return i;
    }

    private void setTracker(long address) {
        for (int tags = usedTags & (1 << memoryTags.length) - 1; tags != 0; tags &= tags - 1) {
            Unsafe.setNativeAllocatorTracker(allocator(Integer.numberOfTrailingZeros(tags)), address);
        }
    }

    /**
     * Has the memory count the bytes of tag {@code index}. Several drivers may take their first allocator at once.
     */
    private synchronized void use(int index) {
        if ((usedTags & 1 << index) == 0) {
            if (index < memoryTags.length) {
                Unsafe.putNativeAllocator(allocator(index), memoryTags[index], tracker != null ? tracker.nativeAddress() : 0, usedAddress(index));
            }
            usedTags |= 1 << index;
        }
    }

    private long usedAddress(int index) {
        return allocator(memoryTags.length) + (long) index * Long.BYTES;
    }
}
