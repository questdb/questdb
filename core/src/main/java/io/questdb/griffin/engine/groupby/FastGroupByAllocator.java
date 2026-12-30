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

package io.questdb.griffin.engine.groupby;

import io.questdb.cairo.CairoException;
import io.questdb.std.DirectLongLongHashMap;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.bytes.Bytes;
import org.jetbrains.annotations.Nullable;

/**
 * Thread-unsafe allocator implementation.
 * <p>
 * free() method is best-effort, i.e. the only way to free all memory is to close
 * the allocator. This is fine for GROUP BY functions since they start small and
 * grow their state as power of 2.
 * <p>
 * The purpose of this allocator is to amortize the cost of frequent alloc()/free()
 * calls. This comes at the cost of memory fragmentation.
 */
public class FastGroupByAllocator implements GroupByAllocator {
    // A sharded map owns hundreds of allocators, most of which hold a few KB.
    private static final long INITIAL_CHUNK_SIZE = 4 * 1024;
    private final boolean aligned;
    // Holds <ptr, size> pairs.
    private final DirectLongLongHashMap chunks;
    private final long defaultChunkSize;
    private final long maxChunkSize;
    private long allocated;
    private long lim;
    // Per-query native memory tracker bound by the owning factory at cursor start.
    // Null when no per-query limit applies; all Unsafe.{malloc,realloc,free} calls
    // degrade to the global-only overloads in that case.
    @Nullable
    private MemoryTracker memoryTracker;
    private long nextChunkSize;
    private long ptr;

    public FastGroupByAllocator(long defaultChunkSize, long maxChunkSize) {
        this(defaultChunkSize, maxChunkSize, true, true);
    }

    public FastGroupByAllocator(long defaultChunkSize, long maxChunkSize, boolean aligned) {
        this(defaultChunkSize, maxChunkSize, aligned, true);
    }

    public FastGroupByAllocator(long defaultChunkSize, long maxChunkSize, boolean aligned, boolean openOnInit) {
        this.defaultChunkSize = defaultChunkSize;
        this.maxChunkSize = maxChunkSize;
        this.aligned = aligned;
        this.chunks = new DirectLongLongHashMap(8, 0.7, 0, 0, MemoryTag.NATIVE_GROUP_BY_FUNCTION, openOnInit);
        this.nextChunkSize = Math.min(INITIAL_CHUNK_SIZE, defaultChunkSize);
    }

    // Allocated chunks total (bytes).
    @Override
    public long allocated() {
        return allocated;
    }

    @Override
    public void clear() {
        _close();
        // The chunk index stays on the global counter, never the per-query tracker, so
        // retaining it across cursors leaves the per-query counter clean at recycle.
        // A never-reopened lazy index has nothing to retain.
        if (chunks.isOpen()) {
            chunks.restoreInitialCapacity();
        }
    }

    @Override
    public void close() {
        _close();
        Misc.free(chunks);
    }

    @Override
    public void free(long ptr, long size) {
        if (size < defaultChunkSize) {
            // We don't free small allocations.
            return;
        }
        long index = chunks.keyIndex(ptr);
        if (index < 0) {
            long chunkSize = chunks.valueAt(index);
            if (size == chunkSize) {
                // We're lucky! We can free the whole chunk.
                Unsafe.free(ptr, chunkSize, MemoryTag.NATIVE_GROUP_BY_FUNCTION, memoryTracker);
                chunks.removeAt(index);
                allocated -= chunkSize;
                if (this.ptr == alignMaybe(ptr + chunkSize)) {
                    this.ptr = lim = 0;
                }
            }
        }
    }

    @Override
    public long malloc(long size) {
        if (size > maxChunkSize) {
            throw CairoException.nonCritical().put("too large allocation requested: ").put(size);
        }

        if (ptr + size <= lim) {
            long allocatedPtr = ptr;
            ptr = alignMaybe(allocatedPtr + size);
            return allocatedPtr;
        }

        long chunkSize = Math.max(size, nextChunkSize);
        long allocatedPtr = Unsafe.malloc(chunkSize, MemoryTag.NATIVE_GROUP_BY_FUNCTION, memoryTracker);
        nextChunkSize = Math.min(2 * nextChunkSize, defaultChunkSize);
        chunks.put(allocatedPtr, chunkSize);
        allocated += chunkSize;
        ptr = alignMaybe(allocatedPtr + size);
        lim = allocatedPtr + chunkSize;
        return allocatedPtr;
    }

    @Override
    public long realloc(long ptr, long oldSize, long newSize) {
        if (newSize > maxChunkSize) {
            throw CairoException.nonCritical().put("too large allocation requested: ").put(newSize);
        }
        if (newSize <= oldSize) {
            return ptr;
        }

        if (this.ptr == alignMaybe(ptr + oldSize)) {
            // Potential fast path:
            // we've just allocated this memory, so maybe we don't need to do anything?
            if (ptr + newSize <= lim) {
                // Great, we can simply use the remaining part of the chunk.
                this.ptr = alignMaybe(ptr + newSize);
                return ptr;
            }
        }

        if (oldSize >= defaultChunkSize) {
            // Check another potential fast path:
            // maybe we can reallocate the whole chunk?
            long index = chunks.keyIndex(ptr);
            if (index < 0) {
                long chunkSize = chunks.valueAt(index);
                if (chunkSize == oldSize) {
                    // Nice, we can reallocate the whole chunk.
                    long chunkPtr = Unsafe.realloc(ptr, chunkSize, newSize, MemoryTag.NATIVE_GROUP_BY_FUNCTION, memoryTracker);
                    allocated += newSize - chunkSize;
                    chunks.removeAt(index);
                    chunks.put(chunkPtr, newSize);
                    lim = chunkPtr + newSize;
                    this.ptr = alignMaybe(lim);
                    return chunkPtr;
                }
            }
        }

        // Slow path.
        long allocatedPtr = malloc(newSize);
        Vect.memcpy(allocatedPtr, ptr, oldSize);
        return allocatedPtr;
    }

    @Override
    public void reopen() {
        chunks.reopen();
    }

    @Override
    public void setMemoryTracker(@Nullable MemoryTracker tracker) {
        // Only the data chunks (query-proportional) are charged to the per-query tracker;
        // the chunk index stays on the global counter, so it is never bound here and can be
        // retained across cursors without dirtying the per-query counter.
        if (tracker != memoryTracker) {
            Unsafe.chargeHeldMemory(allocated, MemoryTag.NATIVE_GROUP_BY_FUNCTION, tracker);
        }
        this.memoryTracker = tracker;
    }

    /**
     * Takes over the memory that {@code src} handed out, which stays where it is, and leaves {@code src} empty. Returns
     * false, and changes nothing, when another memory tracker accounts for the memory of {@code src}.
     */
    public boolean takeChunks(FastGroupByAllocator src) {
        if (src.memoryTracker != memoryTracker) {
            return false;
        }
        final DirectLongLongHashMap srcChunks = src.chunks;
        final int n = srcChunks.capacity();
        int i = 0;
        try {
            for (; i < n; i++) {
                final long ptr = srcChunks.keyAtRaw(i);
                if (ptr != 0) {
                    chunks.put(ptr, srcChunks.valueAtRaw(i));
                }
            }
        } catch (Throwable th) {
            // The memory remains with src. The put that failed to grow the index may have added its key.
            for (int j = Math.min(i, n - 1); j > -1; j--) {
                final long ptr = srcChunks.keyAtRaw(j);
                final long index = ptr != 0 ? chunks.keyIndex(ptr) : 0;
                if (index < 0) {
                    chunks.removeAt(index);
                }
            }
            throw th;
        }
        allocated += src.allocated;
        srcChunks.clear();
        src._close();
        return true;
    }

    private void _close() {
        // The chunk index is lazy (openOnInit=false). An allocator closed without
        // ever being reopened (e.g. a SAMPLE BY subquery factory torn down on a
        // codegen error path) has an unallocated index, so guard the raw
        // iteration that frees the chunks. close() still releases the skeleton.
        if (chunks.isOpen()) {
            for (int i = 0, n = chunks.capacity(); i < n; i++) {
                long ptr = chunks.keyAtRaw(i);
                if (ptr != 0) {
                    long size = chunks.valueAtRaw(i);
                    Unsafe.free(ptr, size, MemoryTag.NATIVE_GROUP_BY_FUNCTION, memoryTracker);
                }
            }
            chunks.clear();
        }
        allocated = 0;
        nextChunkSize = Math.min(INITIAL_CHUNK_SIZE, defaultChunkSize);
        ptr = lim = 0;
    }

    private long alignMaybe(long ptr) {
        return aligned ? Bytes.align8b(ptr) : ptr;
    }
}
