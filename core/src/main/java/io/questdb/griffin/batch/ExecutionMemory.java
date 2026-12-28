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

import io.questdb.cairo.CairoException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.KeptMemory;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Native memory that an execution keeps for the next execution of a cached plan so small queries avoid rebuilding
 * native handles (groups, sorts, expression states, runs, outputs, and descriptors). The query and its sub-queries
 * share a single {@link #MAX_IDLE_BYTES} budget. At execution end, non-block objects renew in one pass (shrinking if
 * over budget); if total memory fits within budget all objects stay warm, otherwise all kept objects are destroyed.
 * <p>
 * A reader may pin an output past the end of its execution, see {@link BufferOwner#pin}: pinned objects detach onto a
 * {@link PinnedMemory} while the next execution starts with fresh memory.
 */
public final class ExecutionMemory implements QuietCloseable {
    public static final int MAX_IDLE_BYTES = 63 * 1024;
    private static final int MAX_SUBQUERY_IDLE_BYTES = MAX_IDLE_BYTES / 4;
    private static final int MIN_LIMIT_FACTOR = 64;
    private final ObjList<Kept> kept = new ObjList<>();
    private final ExecutionMemory root;
    private boolean hasNext;
    private volatile boolean hasSubqueries;
    private long idleBytes;
    private long idleRoom = MAX_IDLE_BYTES;
    private long maxBytes = Long.MAX_VALUE;
    private volatile KeptMemory memory = newMemory();

    /**
     * {@code outer}: the memory of the query that this execution is a sub-query of, or null.
     */
    public ExecutionMemory(@Nullable ExecutionMemory outer) {
        if (outer != null) {
            this.root = outer.root;
            this.root.hasSubqueries = true;
        } else {
            this.root = this;
        }
    }

    /**
     * The allocator for native objects of {@code memoryTag} in {@code memory}, or in {@code tracker} when null.
     */
    public static long allocator(@Nullable ExecutionMemory memory, int memoryTag, @Nullable MemoryTracker tracker) {
        return memory != null ? memory.memory.getAllocator(memoryTag) : Unsafe.getNativeAllocator(memoryTag, tracker);
    }

    /**
     * The memory of the execution under {@code context}, or null when native objects end with the execution.
     */
    public static @Nullable ExecutionMemory of(SqlExecutionContext context) {
        return context instanceof CursorContext cursor ? cursor.getExecutionMemory() : null;
    }

    private static KeptMemory newMemory() {
        return new KeptMemory(
                MemoryTag.NATIVE_DEFAULT,
                MemoryTag.NATIVE_CIRCULAR_BUFFER,
                MemoryTag.NATIVE_GROUP_BY_FUNCTION,
                MemoryTag.NATIVE_JOIN_MAP,
                MemoryTag.NATIVE_LATEST_BY_LONG_LIST,
                MemoryTag.NATIVE_SAMPLE_BY_LONG_LIST,
                MemoryTag.NATIVE_TREE_CHAIN
        );
    }

    public synchronized void add(Kept object) {
        kept.add(object);
    }

    /**
     * Begins an execution, charged to {@code tracker} if any.
     */
    public synchronized void begin(@Nullable MemoryTracker tracker) {
        final long retained = idleBytes;
        if (retained != 0) {
            returnRoomToRoot(retained);
            idleBytes = 0;
        }
        // Operator allocations grow in geometric steps from their retained size, which can exceed the first
        // execution's peak near a tight memory limit; drop retained state so the run starts clean.
        if (tracker != null && tracker.hasLimit() && retained > tracker.getAvailableBytes() / MIN_LIMIT_FACTOR && hasOperators()) {
            CairoException.rethrowCleanupFailure(destroyAll(null));
        }
        memory.begin(tracker);
    }

    /**
     * See {@link KeptMemory#calloc}.
     */
    public long calloc(long bytes) {
        return memory.calloc(bytes);
    }

    @Override
    public synchronized void close() {
        if (idleBytes != 0) {
            returnRoomToRoot(idleBytes);
            idleBytes = 0;
        }
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(destroyAll(null), memory));
    }

    /**
     * See {@link KeptMemory#count}.
     */
    public void count(long bytes) {
        memory.count(bytes);
    }

    /**
     * Ends the execution: renews non-block objects in one pass, keeping all when at or below budget and destroying
     * all when failed, unpooled, or still above budget.
     */
    public synchronized @Nullable Throwable end(boolean isFailed, @Nullable Throwable failure) {
        if (idleBytes != 0) {
            returnRoomToRoot(idleBytes);
            idleBytes = 0;
        }
        for (int i = kept.size() - 1; i >= 0; i--) {
            final Kept object = kept.getQuick(i);
            if (!object.isBlock() && object.isPinned()) {
                return leavePinned(failure);
            }
        }
        final boolean isSubquery = this != root;
        final long blockBytes = isSubquery ? memory.getBlockSize() : 0;
        final long room = isFailed ? 0 : takeRoomFromRoot(isSubquery ? MAX_SUBQUERY_IDLE_BYTES : MAX_IDLE_BYTES);
        final long limit = room > blockBytes ? room - blockBytes : 0;
        maxBytes = limit > 0 && memory.getBytes() <= limit ? Long.MAX_VALUE : limit;
        try {
            if (limit > 0) {
                try {
                    for (int i = kept.size() - 1; i >= 0; i = Math.min(i, kept.size()) - 1) {
                        final Kept object = kept.getQuick(i);
                        if (!object.isBlock()) {
                            object.renew();
                        }
                    }
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                    maxBytes = 0;
                }
            }
            if (maxBytes == 0 || (maxBytes < Long.MAX_VALUE && memory.getBytes() > maxBytes)) {
                failure = destroyAll(failure);
                assert kept.size() == 0 : "a native object stays in the list";
            }
        } finally {
            maxBytes = Long.MAX_VALUE;
            final long keptBytes = memory.getBytes();
            try {
                memory.end();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            if ((isFailed || isSubquery) && keptBytes == 0 && kept.size() == 0) {
                try {
                    memory.close();
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
                idleBytes = 0;
            } else {
                idleBytes = keptBytes + (isSubquery ? memory.getBlockSize() : 0);
            }
            final long unused = room - idleBytes;
            if (unused != 0) {
                returnRoomToRoot(unused);
            }
        }
        return failure;
    }

    /**
     * See {@link KeptMemory#free}.
     */
    public long free(long address, long bytes) {
        return memory.free(address, bytes);
    }

    /**
     * Bytes currently allocated under {@code memoryTag} in this execution memory.
     */
    public long getBytes(int memoryTag) {
        return memory.getBytes(memoryTag);
    }

    /**
     * Bytes above the idle budget during {@link #end}, or 0 when everything fits.
     */
    public long getExcessBytes() {
        return maxBytes == Long.MAX_VALUE ? 0 : Math.max(memory.getBytes() - maxBytes, 0);
    }

    /**
     * Native bytes retained while this execution is idle in its pool.
     */
    public synchronized long getIdleBytes() {
        return idleBytes;
    }

    public synchronized void remove(Kept object) {
        int i = kept.size() - 1;
        while (i >= 0 && kept.getQuick(i) != object) {
            i--;
        }
        if (i >= 0) {
            kept.remove(i);
        }
    }

    /**
     * Marks this root memory as pooled so executions may retain idle state for subsequent runs.
     */
    public void setNext() {
        assert this == root;
        hasNext = true;
    }

    private void destroy(int i) {
        final Kept object = kept.getQuick(i);
        try {
            object.destroy();
        } finally {
            if (i < kept.size() && kept.getQuick(i) == object) {
                kept.remove(i);
            }
        }
    }

    private @Nullable Throwable destroyAll(@Nullable Throwable failure) {
        for (int i = kept.size() - 1; i >= 0; i = Math.min(i, kept.size()) - 1) {
            try {
                destroy(i);
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        return failure;
    }

    private boolean hasOperators() {
        for (int i = kept.size() - 1; i >= 0; i--) {
            if (kept.getQuick(i).getMemoryTag() != MemoryTag.NATIVE_DEFAULT) {
                return true;
            }
        }
        return false;
    }

    private @Nullable Throwable leavePinned(@Nullable Throwable failure) {
        memory.payForFound();
        final PinnedMemory pinned = new PinnedMemory(memory);
        try {
            for (int i = kept.size() - 1; i >= 0; i = Math.min(i, kept.size()) - 1) {
                final Kept object = kept.getQuick(i);
                try {
                    if (!object.isBlock() && object.leave(pinned)) {
                        kept.remove(i);
                    } else {
                        destroy(i);
                    }
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                    // close() must not destroy an object that failed to leave
                    if (i < kept.size() && kept.getQuick(i) == object) {
                        kept.remove(i);
                    }
                }
            }
        } finally {
            memory = newMemory();
            try {
                pinned.release();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        return failure;
    }

    private synchronized void returnRoom(long bytes) {
        idleRoom += bytes;
    }

    private void returnRoomToRoot(long bytes) {
        if (root.hasSubqueries) {
            root.returnRoom(bytes);
        } else {
            idleRoom += bytes;
        }
    }

    private synchronized long takeRoom(long maxBytes) {
        final long taken = hasNext ? Math.min(idleRoom, maxBytes) : 0;
        idleRoom -= taken;
        return taken;
    }

    private long takeRoomFromRoot(long maxBytes) {
        if (root.hasSubqueries) {
            return root.takeRoom(maxBytes);
        }
        final long taken = hasNext ? Math.min(idleRoom, maxBytes) : 0;
        idleRoom -= taken;
        return taken;
    }

    /**
     * An owner of native objects in the memory.
     */
    public interface Kept {
        /**
         * Frees the native objects, which the next execution makes again, and {@link #remove removes} the owner.
         */
        void destroy();

        /**
         * The tag of the memory, which is one of their own for operators that hold rows or groups.
         */
        default int getMemoryTag() {
            return MemoryTag.NATIVE_DEFAULT;
        }

        /**
         * Whether the memory is a block that its next user overwrites, so {@link #renew} and {@link #isPinned} are skipped.
         */
        default boolean isBlock() {
            return false;
        }

        /**
         * Whether a reader may go on after the execution with what the native objects hold.
         */
        default boolean isPinned() {
            return false;
        }

        /**
         * Transfers ownership to {@code memory} (retaining it) and returns true, or false if no longer pinned.
         */
        default boolean leave(PinnedMemory memory) {
            return false;
        }

        /**
         * Resets the native objects and frees excess memory when {@link #getExcessBytes()} is positive.
         */
        void renew();
    }

    /**
     * The memory of an execution that ended before the readers of its outputs. It ends with the last of them.
     */
    public static final class PinnedMemory {
        private final KeptMemory memory;
        private final AtomicInteger owners = new AtomicInteger(1);

        private PinnedMemory(KeptMemory memory) {
            this.memory = memory;
        }

        public long free(long address, long bytes) {
            return memory.free(address, bytes);
        }

        /**
         * Ends one use of the memory, whose owner has freed what it had there.
         */
        public void release() {
            if (owners.decrementAndGet() == 0) {
                memory.end();
                memory.close();
            }
        }

        public void retain() {
            owners.incrementAndGet();
        }
    }
}
