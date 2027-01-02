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
 * The native memory that an execution leaves to the next one, which spares a query of few rows the making of its native
 * objects: the groups, the order, the states of expressions, the runs and the outputs, and what Java describes to them.
 * They are those of the whole execution, and of the consumer and the first driver of each segment, which run such a query
 * alone, see {@link ExecutionScope#getMemory} and {@link ExecutionScope#getDriverMemory}. The other drivers free theirs, as
 * only a query of many rows has them. An owner without this memory, such as a stage of a live view, has null for it, and
 * the tracker of the query pays for what it takes.
 * <p>
 * The objects of a query, its sub-queries included, keep at most {@link #MAX_IDLE_BYTES} together. An object
 * {@link #add adds} itself as it takes memory, and {@link #remove removes} itself as it has none any more, which may happen
 * while no execution runs. As an execution ends, its objects free what is more than the other executions of the query leave
 * to it: first what saves the next execution the least for its bytes, see {@link #end}. One that failed leaves nothing, as
 * an object may have stopped half way, and neither does one that no other follows. No execution pays for what it finds, see
 * {@link KeptMemory}.
 * <p>
 * A reader may pin the outputs of an execution for longer than it runs, see {@link BufferOwner#pin}. They keep the memory
 * that it has then, and the next execution begins with none.
 */
public final class ExecutionMemory implements QuietCloseable {
    // with the allocators, paths, and native specs which none counts, 64 KiB at most: every operator over one row fits,
    // and most over 1,000 rows. An operator that does not fit takes its lists again in each execution, which costs a
    // small query more than its rows do
    public static final int MAX_IDLE_BYTES = 60 * 1024;
    // a sub-query ends before the query, which has objects too
    private static final int MAX_SUBQUERY_IDLE_BYTES = MAX_IDLE_BYTES / 4;
    // a limit of this many times what the objects keep, 4 MiB at most, leaves them room to grow another way
    private static final int MIN_LIMIT_FACTOR = 64;
    // memory that its next user writes anew, see Kept#isBlock: an execution that keeps all of it does not look at it
    private final ObjList<Kept> blocks = new ObjList<>();
    // the operators, whose tag is one of their own
    private final ObjList<Kept> operators = new ObjList<>();
    // the outputs, the states of expressions and the fetches
    private final ObjList<Kept> others = new ObjList<>();
    // that of the query whose sub-query the execution belongs to, or this one
    private final ExecutionMemory root;
    // the tag of the operators that free what is more than the objects may keep, or that of all objects
    private int excessTag = MemoryTag.NATIVE_DEFAULT;
    // of the root: whether other executions follow
    private boolean hasNext;
    // of the root: whether any subquery ExecutionMemory shares this root (elides synchronized(root) on flat queries)
    private volatile boolean hasSubqueries;
    // what the objects keep while no execution runs, of the room below
    private long idleBytes;
    // of the root: what the idle executions of the query leave of the most that it keeps
    private long idleRoom = MAX_IDLE_BYTES;
    // what the objects may keep as the execution ends, or MAX_VALUE while all of them fit
    private long maxBytes = Long.MAX_VALUE;
    // portion of root.idleRoom currently held by this execution while idle (always in [0, room])
    private long roomHeld;
    private volatile KeptMemory memory = newMemory();

    /**
     * {@code outer}: the memory of the query that the execution is a sub-query of, or null.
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
     * The allocator of native objects of {@code memoryTag} that take their memory from {@code memory}, or without it, from {@code tracker}.
     */
    public static long allocator(@Nullable ExecutionMemory memory, int memoryTag, @Nullable MemoryTracker tracker) {
        return memory != null ? memory.memory.getAllocator(memoryTag) : Unsafe.getNativeAllocator(memoryTag, tracker);
    }

    /**
     * The memory of the execution under {@code context}, or null for one whose native objects end with it, such as that of
     * a live view. The buffer pools of all drivers have it, as their outputs come and go with the batches.
     */
    public static @Nullable ExecutionMemory of(SqlExecutionContext context) {
        return context instanceof CursorContext cursor ? cursor.getExecutionMemory() : null;
    }

    private static void destroy(ObjList<Kept> list, int i) {
        final Kept object = list.getQuick(i);
        try {
            object.destroy();
        } finally {
            if (i < list.size() && list.getQuick(i) == object) {
                list.remove(i);
            }
        }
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

    private static int operatorBit(int tag) {
        return switch (tag) {
            case MemoryTag.NATIVE_CIRCULAR_BUFFER -> 1;
            case MemoryTag.NATIVE_GROUP_BY_FUNCTION -> 2;
            case MemoryTag.NATIVE_JOIN_MAP -> 4;
            case MemoryTag.NATIVE_LATEST_BY_LONG_LIST -> 8;
            case MemoryTag.NATIVE_SAMPLE_BY_LONG_LIST -> 16;
            case MemoryTag.NATIVE_TREE_CHAIN -> 32;
            default -> 0;
        };
    }

    /**
     * Several drivers may add objects at once.
     */
    public synchronized void add(Kept object) {
        listOf(object).add(object);
    }

    /**
     * Begins an execution, which {@code tracker} pays for, if any.
     */
    public synchronized void begin(@Nullable MemoryTracker tracker) {
        final long kept = idleBytes;
        if (roomHeld != 0) {
            returnRoomToRoot(roomHeld);
            roomHeld = 0;
        }
        idleBytes = 0;
        // the lists of an operator grow in steps from the size that they are found with, which may end higher than the steps
        // of the first execution. Near the limit that counts, so the execution begins as the first one did
        if (tracker != null && tracker.hasLimit()
                && (kept > tracker.getAvailableBytes() / MIN_LIMIT_FACTOR || tracker.getAvailableBytes() < (long) MAX_IDLE_BYTES * MIN_LIMIT_FACTOR)
                && operators.size() > 0) {
            CairoException.rethrowCleanupFailure(destroyAll());
        }
        memory.begin(tracker);
    }

    /**
     * See {@link KeptMemory#calloc}.
     */
    public long calloc(long bytes) {
        return memory.calloc(bytes);
    }

    /**
     * The owners of the objects have closed them, but for the buffer pools, which have no end of their own.
     */
    @Override
    public synchronized void close() {
        if (roomHeld != 0) {
            returnRoomToRoot(roomHeld);
            roomHeld = 0;
        }
        idleBytes = 0;
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(destroyAll(), memory));
    }

    /**
     * See {@link KeptMemory#count}.
     */
    public void count(long bytes) {
        memory.count(bytes);
    }

    /**
     * Ends the execution, whose objects no one uses any more. {@code isFailed}: whether they go. Returns {@code failure}
     * with a failure of its own.
     * <p>
     * What takes few allocations to make again for its bytes goes first. The pools have dropped the outputs that a driver
     * alone does not need, see {@link BufferPool#release}. An operator that takes more than the room by itself shrinks or
     * goes, as nothing else could make place for it. Then the objects free their lists, then the outputs, descriptions and
     * states go, and last the operators.
     */
    public synchronized @Nullable Throwable end(boolean isFailed, @Nullable Throwable failure) {
        if (roomHeld != 0) {
            returnRoomToRoot(roomHeld);
            roomHeld = 0;
        }
        idleBytes = 0;
        for (int i = others.size() - 1; i >= 0; i--) {
            if (others.getQuick(i).isPinned()) {
                return leavePinned(failure);
            }
        }
        final boolean isSubquery = this != root;
        final long blockBytes = isSubquery ? memory.getBlockSize() : 0;
        final long room = isFailed ? 0 : takeRoomFromRoot(isSubquery ? MAX_SUBQUERY_IDLE_BYTES : MAX_IDLE_BYTES);
        maxBytes = room > blockBytes ? room - blockBytes : 0;
        if (maxBytes > 0 && memory.getBytes() <= maxBytes) {
            // nothing goes, and no object looks for what it has to free
            maxBytes = Long.MAX_VALUE;
        }
        try {
            if (maxBytes > 0) {
                try {
                    final int overflowTags = maxBytes < Long.MAX_VALUE ? overflowTags() : 0;
                    if (overflowTags != 0) {
                        // Phase 1: shrink operators of each tag that alone exceeds the room, once each.
                        for (int i = operators.size() - 1; i >= 0; i = Math.min(i, operators.size()) - 1) {
                            final Kept object = operators.getQuick(i);
                            final int tag = object.getMemoryTag();
                            if ((overflowTags & operatorBit(tag)) != 0) {
                                excessTag = tag;
                                object.renew();
                            }
                        }
                        // Phase 2: destroy any operator whose kind alone still exceeds the room after all of its kind shrank.
                        for (int i = operators.size() - 1; i >= 0; i = Math.min(i, operators.size()) - 1) {
                            final int tag = operators.getQuick(i).getMemoryTag();
                            if ((overflowTags & operatorBit(tag)) != 0) {
                                excessTag = tag;
                                if (getExcessBytes() > 0) {
                                    destroy(operators, i);
                                }
                            }
                        }
                    }
                    excessTag = MemoryTag.NATIVE_DEFAULT;
                    // Phase 3: renew non-operators first (from the last on, as an output may hold batches of its run)
                    // so outputs, states and fetches shrink before non-overflowing operators.
                    for (int i = others.size() - 1; i >= 0; i = Math.min(i, others.size()) - 1) {
                        others.getQuick(i).renew();
                    }
                    // Phase 4: renew remaining operators once each so state always resets, and re-shrink any
                    // previously overflowing operator that survived Phase 2 if total kept memory still exceeds the room.
                    for (int i = operators.size() - 1; i >= 0; i = Math.min(i, operators.size()) - 1) {
                        final Kept object = operators.getQuick(i);
                        if (overflowTags == 0 || (overflowTags & operatorBit(object.getMemoryTag())) == 0 || getExcessBytes() > 0) {
                            object.renew();
                        }
                    }
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                    excessTag = MemoryTag.NATIVE_DEFAULT;
                    maxBytes = 0;
                }
            }
            failure = destroyExcess(blocks, failure);
            failure = destroyExcess(others, failure);
            failure = destroyExcess(operators, failure);
            assert maxBytes > 0 || isEmpty() : "a native object stays in the list";
        } finally {
            excessTag = MemoryTag.NATIVE_DEFAULT;
            maxBytes = Long.MAX_VALUE;
            final long keptBytes = memory.getBytes();
            try {
                memory.end();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            if ((isFailed || isSubquery) && keptBytes == 0 && isEmpty()) {
                try {
                    memory.close();
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
                idleBytes = 0;
                roomHeld = 0;
            } else {
                idleBytes = keptBytes + (isSubquery ? memory.getBlockSize() : 0);
                roomHeld = Math.min(room, idleBytes);
            }
            final long unused = room - roomHeld;
            if (unused > 0) {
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
     * What the objects have to free as the execution ends, 0 before.
     */
    public long getExcessBytes() {
        if (maxBytes == Long.MAX_VALUE) {
            return 0;
        }
        return Math.max((excessTag == MemoryTag.NATIVE_DEFAULT ? memory.getBytes() : memory.getBytes(excessTag)) - maxBytes, 0);
    }

    /**
     * Native bytes retained while this execution is idle in its pool.
     */
    public synchronized long getIdleBytes() {
        return idleBytes;
    }

    public synchronized void remove(Kept object) {
        final ObjList<Kept> list = listOf(object);
        int i = list.size() - 1;
        while (i >= 0 && list.getQuick(i) != object) {
            i--;
        }
        if (i >= 0) {
            list.remove(i);
        }
    }

    /**
     * Tells that other executions follow each one of the query, which has no outer one.
     */
    public void setNext() {
        assert this == root;
        hasNext = true;
    }

    private @Nullable Throwable destroyAll() {
        return destroyAll(blocks, destroyAll(others, destroyAll(operators, null)));
    }

    private @Nullable Throwable destroyAll(ObjList<Kept> list, @Nullable Throwable failure) {
        for (int i = list.size() - 1; i >= 0; i = Math.min(i, list.size()) - 1) {
            try {
                destroy(list, i);
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        return failure;
    }

    private @Nullable Throwable destroyExcess(ObjList<Kept> list, @Nullable Throwable failure) {
        for (int i = list.size() - 1; i >= 0 && (maxBytes == 0 || getExcessBytes() > 0); i = Math.min(i, list.size()) - 1) {
            try {
                destroy(list, i);
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        return failure;
    }

    private boolean isEmpty() {
        return blocks.size() == 0 && operators.size() == 0 && others.size() == 0;
    }

    private @Nullable Throwable leavePinned(@Nullable Throwable failure) {
        // Destroy non-pinned blocks (including KeptLists) and operators before payForFound() so freed
        // blocks subtract their foundBytes first and leave no phantom charge on MemoryTracker.
        failure = destroyAll(blocks, destroyAll(operators, failure));
        // the execution goes on paying for what stays pinned, also for those that it found
        memory.payForFound();
        final PinnedMemory pinned = new PinnedMemory(memory);
        try {
            for (int i = others.size() - 1; i >= 0; i = Math.min(i, others.size()) - 1) {
                final Kept object = others.getQuick(i);
                try {
                    if (object.leave(pinned)) {
                        others.remove(i);
                    } else {
                        destroy(others, i);
                    }
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                    // close() must not destroy one that failed to leave
                    if (i < others.size() && others.getQuick(i) == object) {
                        others.remove(i);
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

    private ObjList<Kept> listOf(Kept object) {
        return object.getMemoryTag() != MemoryTag.NATIVE_DEFAULT ? operators : object.isBlock() ? blocks : others;
    }

    private int overflowTags() {
        int tags = 0;
        for (int i = operators.size() - 1; i >= 0; i--) {
            final int tag = operators.getQuick(i).getMemoryTag();
            final int bit = operatorBit(tag);
            assert bit != 0;
            if ((tags & bit) == 0 && memory.getBytes(tag) > maxBytes) {
                tags |= bit;
            }
        }
        return tags;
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
        final long taken = hasNext ? Math.max(0L, Math.min(idleRoom, maxBytes)) : 0;
        idleRoom -= taken;
        return taken;
    }

    private long takeRoomFromRoot(long maxBytes) {
        if (root.hasSubqueries) {
            return root.takeRoom(maxBytes);
        }
        final long taken = hasNext ? Math.max(0L, Math.min(idleRoom, maxBytes)) : 0;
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
         * The tag of the memory, which is one of their own for the operators that hold rows or groups.
         */
        default int getMemoryTag() {
            return MemoryTag.NATIVE_DEFAULT;
        }

        /**
         * Whether the memory is a block that its next user writes anew, so {@link #renew} leaves it as it is and no reader
         * pins it.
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
         * Goes on with {@code memory}, which the object {@link PinnedMemory#retain retains}, and returns true, or false where
         * no reader pins it any more.
         */
        default boolean leave(PinnedMemory memory) {
            return false;
        }

        /**
         * Has the native objects forget the execution, and free lists while there are {@link #getExcessBytes() bytes} that all
         * of them have to free.
         */
        void renew();
    }

    /**
     * The memory of an execution that ended before the readers of its outputs. It ends with the last of them.
     */
    public static final class PinnedMemory {
        private final KeptMemory memory;
        // the outputs, and the execution until it has ended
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
