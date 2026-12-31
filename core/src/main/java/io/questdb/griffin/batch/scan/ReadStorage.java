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

package io.questdb.griffin.batch.scan;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.read.FileWindow;
import io.questdb.std.DirectIntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * The storage of a window of explicit reads, which the batches that read its memory retain. The reader of the window
 * holds a reference while it reads and serves the window, see {@link #letGo}, which the reads in flight of a window the
 * reader let go of take over: no thread waits for them, and the last of them to complete releases the storage.
 */
abstract class ReadStorage<W extends FileWindow> extends PooledStorage implements FileWindow.Owner {
    // the rows the window reads, when its reader chose them
    final DirectIntList rows = new DirectIntList(0, MemoryTag.NATIVE_TABLE_READER, true);
    final W window;
    // the tracker the reads in flight of the released window keep from its provider until they settle
    private @Nullable MemoryTracker retainedTracker;

    ReadStorage(W window) {
        this.window = window;
    }

    @Override
    public long getCapacity() {
        return window.getCapacity() + rows.getCapacity() * Integer.BYTES;
    }

    /**
     * Keeps the tracker that charges the storage from returning to its provider while the reads hold the storage, as its
     * owner may close it as the query ends, so that the storage is freed against it once they complete. A tracker that
     * cannot outlive its owner is credited with the bytes of the storage now instead, which the storage then frees
     * without a tracker.
     */
    @Override
    public void onHandOff(FileWindow released) {
        if (retainTracker(tracker)) {
            retainedTracker = tracker;
            return;
        }
        released.untrack();
        Unsafe.releaseHeldMemory(rows.getCapacity() * Integer.BYTES, tracker);
        rows.setMemoryTracker(null);
        tracker = null;
    }

    /**
     * Lets go of the reference of the reader, which the reads of the released window held, and then of the tracker they
     * kept, once the storage is freed or back with its owner.
     */
    @Override
    public void onReadsSettled(FileWindow released) {
        final MemoryTracker retained = retainedTracker;
        retainedTracker = null;
        CairoException.rethrowCleanupFailure(releaseWithRetainedTracker(retained, null));
    }

    /**
     * Hook invoked synchronously on the releasing thread right before {@link FileWindow#release}
     * hands this storage to any in-flight reads or recycles it. Subclasses override this to
     * detach native metadata bindings before the underlying file container can be released.
     */
    protected @Nullable Throwable onBeforeLetGo(@Nullable Throwable failure) {
        return failure;
    }

    /**
     * Frees the memory of the window and keeps the storage, empty, for a later one.
     */
    @Override
    @Nullable Throwable clear(@Nullable Throwable failure) {
        resetCopiedBytes();
        try {
            window.close();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        rows.close();
        tracker = null;
        return failure;
    }

    /**
     * As {@link #clear}: the empty window keeps nothing of the execution, as its reader binds it anew for each.
     */
    @Override
    @Nullable Throwable forgetExecution(@Nullable Throwable failure) {
        return clear(failure);
    }

    /**
     * The memory of the window and its rows, which the storage keeps as it is.
     */
    @Override
    long getKeptBytes() {
        return getCapacity();
    }

    @Override
    boolean isParkable() {
        return true;
    }

    /**
     * Lets go of the reference of the reader: batches that read the storage keep it until their own release, and the
     * reads in flight of a window that is not ready keep it until the last completes, see
     * {@link FileWindow#release}. The reads of the window that no thread of the pool has started never run.
     */
    final @Nullable Throwable letGo(@Nullable Throwable failure) {
        failure = onBeforeLetGo(failure);
        return window.release(this) ? release(failure) : failure;
    }

    final void open(@Nullable MemoryTracker tracker) {
        resetCopiedBytes();
        this.tracker = tracker;
        rows.setMemoryTracker(tracker);
    }

    /**
     * Nothing: the storage keeps the memory of the window as it is, which the next window reads into.
     */
    @Override
    @Nullable Throwable park(@Nullable Throwable failure) {
        resetCopiedBytes();
        return failure;
    }
}
