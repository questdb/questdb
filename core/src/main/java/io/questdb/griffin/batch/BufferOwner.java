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
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * An independently releasable owner of storage that batches read in place: the mapped pages behind a reader snapshot,
 * the decoded, converted and covered values and the row selections of a morsel, or a buffer an operator writes. Its
 * writer holds one reference while it may write the storage; a batch that outlives the call that produced it holds one
 * more for each distinct owner its columns read, and an exchange counts the capacity of an owner once, however many of
 * its batches read it. The last release frees the storage or returns it to the pool of its writer.
 */
public abstract class BufferOwner {
    private final AtomicInteger references = new AtomicInteger();

    /**
     * The bytes of the storage, which the query's memory tracker charges until the storage is freed.
     */
    public abstract long getCapacity();

    /**
     * Pins the storage for a reader outside the execution, which may release it after the execution has ended: the pin
     * also keeps the memory tracker the storage is charged to. Null when that tracker has already been returned.
     */
    public final @Nullable QuietCloseable pin() {
        return tryPin() ? new Pin(this) : null;
    }

    /**
     * Pins the storage as {@link #pin()} does, for a reader that pins the storage of every batch and so allocates nothing
     * for a pin: false when the tracker has already been returned. The reader ends each pin with one {@link #unpin}.
     */
    public final boolean tryPin() {
        retain();
        final MemoryTracker tracker = getMemoryTracker();
        if (tracker != null && !tracker.tryRetain()) {
            CairoException.rethrowCleanupFailure(release(null));
            return false;
        }
        return true;
    }

    /**
     * Ends one pin, from any thread, and returns {@code failure} with the failures of the release folded into it.
     */
    public final @Nullable Throwable unpin(@Nullable Throwable failure) {
        // the storage keeps its tracker while a reader holds it, and may take another once released
        final MemoryTracker tracker = getMemoryTracker();
        try {
            failure = release(failure);
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        if (tracker != null) {
            try {
                tracker.releaseRetained();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        return failure;
    }

    /**
     * Gives the owner its first reference, held by its writer.
     */
    final void acquire() {
        final boolean isFree = references.compareAndSet(0, 1);
        assert isFree;
    }

    /**
     * Whether a reader other than the writer holds the storage, so the writer must not write it in place.
     */
    final boolean isShared() {
        return references.get() > 1;
    }

    final @Nullable Throwable release(@Nullable Throwable failure) {
        final int remaining = references.decrementAndGet();
        assert remaining >= 0;
        return remaining == 0 ? free(failure) : failure;
    }

    final void retain() {
        while (true) {
            final int current = references.get();
            if (current == 0) {
                throw new IllegalStateException("batch storage has been released");
            }
            if (references.compareAndSet(current, current + 1)) {
                onRetain();
                return;
            }
        }
    }

    /**
     * Frees the storage after its last release, or returns it to the pool of its writer.
     */
    protected abstract @Nullable Throwable free(@Nullable Throwable failure);

    /**
     * The tracker the storage is charged to, or null.
     */
    protected abstract @Nullable MemoryTracker getMemoryTracker();

    /**
     * A reader took a reference: an owner whose values point into the storage of other owners keeps those from now on
     * until it frees its own.
     */
    protected void onRetain() {
    }

    private static final class Pin implements QuietCloseable {
        private BufferOwner owner;

        private Pin(BufferOwner owner) {
            this.owner = owner;
        }

        @Override
        public synchronized void close() {
            if (owner != null) {
                final BufferOwner released = owner;
                owner = null;
                CairoException.rethrowCleanupFailure(released.unpin(null));
            }
        }
    }
}
