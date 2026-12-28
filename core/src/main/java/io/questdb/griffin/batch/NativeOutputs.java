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
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * The memory a {@link BatchView} has for the columns that the Rust engine computes for it, all of them together: the
 * engine writes them, and the columns read them in place. Any expression or operator may write into it, whatever wrote
 * it before. A view that publishes takes it from its {@link BufferPool}, as it takes a {@link ColumnBuffer}, and a batch
 * that keeps the columns holds it, and nothing of the input that they were computed from but what {@link #setSource} names.
 */
public final class NativeOutputs implements ExecutionMemory.Kept, QuietCloseable {
    /** The entry of the pool, or null for the memory of a view that owns it. */
    public final @Nullable BufferPool.OutputsAllocation allocation;
    private final Kind kind;
    // the Rust object, 0 until a call needs it, and again once the pool freed its memory; it begins with the description
    // of what the last call wrote
    private volatile long address;
    private boolean isFixedSize;
    // whether the outputs of a pool are with a batch or with the pool of an execution that runs
    private boolean isLent;
    // that of the Rust object, or null where the tracker pays for it alone
    private @Nullable ExecutionMemory memory;
    // what the memory of the execution became, where that ended before a reader of the outputs
    private @Nullable ExecutionMemory.PinnedMemory pinnedMemory;
    private @Nullable MemoryTracker tracker;

    NativeOutputs(Kind kind, @Nullable BufferPool.OutputsAllocation allocation) {
        this.kind = kind;
        this.allocation = allocation;
    }

    @Override
    public void close() {
        destroy();
    }

    @Override
    public void destroy() {
        final long addr;
        final ExecutionMemory mem;
        synchronized (this) {
            addr = address;
            address = 0;
            mem = memory;
        }
        if (addr != 0) {
            try {
                destroyNative(addr);
            } finally {
                if (mem != null) {
                    mem.remove(this);
                }
            }
        }
    }

    @Override
    public synchronized boolean isPinned() {
        return isLent;
    }

    @Override
    public synchronized boolean leave(ExecutionMemory.PinnedMemory memory) {
        if (isLent) {
            memory.retain();
            this.memory = null;
            pinnedMemory = memory;
        }
        return isLent;
    }

    @Override
    public void renew() {
        final long addr;
        final ExecutionMemory mem;
        synchronized (this) {
            addr = address;
            mem = memory;
        }
        if (addr != 0 && mem != null) {
            switch (kind) {
                case ROWS -> NativeRowBatch.renew(addr, mem.getExcessBytes());
                case VALUES -> NativeExpressions.renewValues(addr, mem.getExcessBytes());
            }
        }
    }

    /**
     * Ends the execution of the view, or a pin that outlasted it, from any thread: frees the memory, unless the
     * {@link ExecutionMemory} has it for warm reuse.
     */
    void release() {
        final long addr;
        final ExecutionMemory.PinnedMemory pinned;
        synchronized (this) {
            isLent = false;
            if (memory != null) {
                return;
            }
            addr = address;
            address = 0;
            pinned = pinnedMemory;
            pinnedMemory = null;
        }
        try {
            if (addr != 0) {
                destroyNative(addr);
            }
        } finally {
            if (pinned != null) {
                pinned.release();
            }
        }
    }

    /**
     * Detaches from any {@link ExecutionMemory} or {@link ExecutionMemory.PinnedMemory} and destroys native storage
     * before a late-returned allocation re-enters {@link BufferPool}'s spent shelf, ensuring a spent allocation is
     * never simultaneously owned by {@link ExecutionMemory}.
     */
    void releaseDetached() {
        final long addr;
        final boolean hadMemory;
        final ExecutionMemory.PinnedMemory earlyPinned;
        synchronized (this) {
            addr = address;
            address = 0;
            if (memory != null) {
                // Keep `isLent` true while freeing `addr` so a concurrent `ExecutionMemory.end()` pins
                // `KeptMemory` rather than closing it under the in-flight native destroy.
                hadMemory = true;
                earlyPinned = null;
            } else {
                isLent = false;
                hadMemory = false;
                earlyPinned = pinnedMemory;
                pinnedMemory = null;
            }
        }
        try {
            if (addr != 0) {
                destroyNative(addr);
            }
        } finally {
            if (hadMemory) {
                final ExecutionMemory mem;
                final ExecutionMemory.PinnedMemory latePinned;
                synchronized (this) {
                    isLent = false;
                    mem = memory;
                    memory = null;
                    latePinned = pinnedMemory;
                    pinnedMemory = null;
                }
                if (mem != null) {
                    mem.remove(this);
                }
                if (latePinned != null) {
                    latePinned.release();
                }
            } else if (earlyPinned != null) {
                earlyPinned.release();
            }
        }
    }

    /**
     * Releases any native buffers written before an out-of-memory retry so the caller can retry with fewer rows.
     */
    public void clearOnRetry() {
        final long addr = address;
        if (addr != 0 && kind == Kind.ROWS) {
            NativeRowBatch.renew(addr, Long.MAX_VALUE);
        }
    }

    /**
     * Lets go of the memory of others that the columns read, which no one reads any more.
     */
    void clearHeld() {
        final long addr = address;
        if (addr != 0 && kind == Kind.ROWS) {
            NativeRowBatch.clearHeld(addr);
        }
    }

    /**
     * The address of the Rust object, which a call writes: values, see {@link NativeExpressions#evaluate}, or a batch of
     * rows, see {@link NativeRowBatch}.
     */
    public long getAddress() {
        long addr = address;
        if (addr != 0) {
            return addr;
        }
        final ExecutionMemory mem;
        final MemoryTracker trk;
        synchronized (this) {
            addr = address;
            if (addr != 0) {
                return addr;
            }
            mem = memory;
            trk = tracker;
        }
        final long allocator = ExecutionMemory.allocator(mem, MemoryTag.NATIVE_DEFAULT, trk);
        final long created = switch (kind) {
            case ROWS -> NativeRowBatch.create(allocator);
            case VALUES -> NativeExpressions.createValues(allocator);
        };
        final boolean isStored;
        synchronized (this) {
            if (address == 0 && memory == mem && tracker == trk) {
                address = created;
                isStored = true;
            } else {
                addr = address;
                isStored = false;
            }
        }
        if (!isStored) {
            destroyNative(created);
            return addr;
        }
        if (mem != null) {
            mem.add(this);
        }
        return created;
    }

    /**
     * The bytes of the memory.
     */
    public long getCapacity() {
        final long addr = address;
        if (addr == 0) {
            return 0;
        }
        return switch (kind) {
            case ROWS -> NativeRowBatch.allocatedBytes(addr);
            case VALUES -> Unsafe.getLong(addr + NativeExpressions.VALUES_DESC_CAPACITY_OFFSET);
        };
    }

    public long getAddressIfCreated() {
        return address;
    }

    /**
     * Checks whether this output's detached variable-width buffers may be shared into an execution backed by
     * {@code target}. Returns 0 if not shareable (not created, already detached into a
     * {@link ExecutionMemory.PinnedMemory}, or backed by a different {@link ExecutionMemory}), 1 if shareable
     * without pinning {@code target}, or 2 if shareable and backed by {@code target}.
     */
    public synchronized int shareMode(@Nullable ExecutionMemory target) {
        if (address == 0 || pinnedMemory != null) {
            return 0;
        }
        if (memory == null) {
            return 1;
        }
        return memory == target ? 2 : 0;
    }

    public Kind getKind() {
        return kind;
    }

    /**
     * The bytes that the columns of the last call take in the memory.
     */
    public long getWrittenBytes() {
        final long addr = address;
        if (addr == 0) {
            return 0;
        }
        return switch (kind) {
            case ROWS -> NativeRowBatch.writtenBytes(addr);
            case VALUES -> Unsafe.getLong(addr + NativeExpressions.VALUES_DESC_WRITTEN_OFFSET);
        };
    }

    /**
     * Whether no column has values of varying sizes, whose memory grows with them, see {@link #setFixedSize}.
     */
    public boolean isFixedSize() {
        return isFixedSize;
    }

    /**
     * {@code isFixedSize}: the columns that the caller writes are all of fixed-size values.
     */
    public void setFixedSize(boolean isFixedSize) {
        this.isFixedSize = isFixedSize;
    }

    /**
     * Has the outputs of a view take their memory from {@code memory}, or charge it to {@code tracker} where that is null.
     */
    public void open(@Nullable ExecutionMemory memory, @Nullable MemoryTracker tracker) {
        final long oldAddr;
        final ExecutionMemory oldMem;
        final ExecutionMemory.PinnedMemory oldPinned;
        synchronized (this) {
            if (this.memory != memory || pinnedMemory != null) {
                oldAddr = address;
                address = 0;
                oldMem = this.memory;
                this.memory = memory;
                oldPinned = pinnedMemory;
                pinnedMemory = null;
            } else {
                oldAddr = 0;
                oldMem = null;
                oldPinned = null;
            }
            if (memory == null) {
                assert address == 0 || this.tracker == tracker;
                this.tracker = tracker;
            } else {
                this.tracker = null;
            }
            isLent = allocation != null;
        }
        try {
            if (oldAddr != 0) {
                destroyNative(oldAddr);
            }
        } finally {
            if (oldMem != null && oldAddr != 0) {
                oldMem.remove(this);
            }
            if (oldPinned != null) {
                oldPinned.release();
            }
        }
    }

    /**
     * Charges the memory to {@code tracker}: only outputs without memory change theirs.
     */
    synchronized void setMemoryTracker(@Nullable MemoryTracker tracker) {
        assert address == 0 || this.tracker == tracker;
        this.tracker = tracker;
    }

    private void destroyNative(long addr) {
        switch (kind) {
            case ROWS -> NativeRowBatch.destroy(addr);
            case VALUES -> NativeExpressions.destroyValues(addr);
        }
    }

    /**
     * Has whoever keeps the columns of this call hold {@code source} as well, as some of them lie in its storage, or have
     * their texts there.
     */
    public void setSource(BufferOwner source) {
        if (allocation != null) {
            allocation.setSource(source);
        }
    }

    public enum Kind {
        /** The rows that an operator returns. */
        ROWS,
        /** The values of expressions. */
        VALUES
    }
}
