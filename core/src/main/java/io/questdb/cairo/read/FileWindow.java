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

import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.MemoryTracker;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * Bytes of the files of one partition that an owner reads into memory of the window: rows of column files, see
 * {@link ColumnWindow}, or the column chunks of a row group of a Parquet file, see {@link ChunkWindow}. The pool's
 * threads only read and count down, see {@link WindowReads}; the thread that owns the window starts its reads in
 * phases, and the listener learns when those of a phase complete.
 * <p>
 * No thread waits for a read of a window. The owner lets go of a window it no longer reads with {@link #release}: a
 * window whose reads are in flight then belongs to them, which keep the files of the partition open, and the thread
 * that completes the last of them hands the memory back to the owner.
 */
public abstract class FileWindow implements QuietCloseable {
    private static final Log LOG = LogFactory.getLog(FileWindow.class);
    final WindowReads reads = new WindowReads(this);
    IoPartition partition;
    @Nullable MemoryTracker tracker;
    // the file container whose descriptors the reads in flight of the released window keep open, see release
    private @Nullable ReadFileRef heldFile;
    // the owner the reads in flight of the released window hand its memory back to, see release
    private @Nullable Owner owner;

    /**
     * Takes back the reads of the window that no thread of the pool has started, which then never fill its memory: only
     * the reads in progress hold it.
     */
    public abstract void dropQueuedReads();

    /**
     * The bytes of memory the window holds, which its tracker charges.
     */
    public abstract long getCapacity();

    /**
     * The bytes of the files that the reads the window started since it was opened last serve, before alignment and
     * without the gaps they span, each counted once.
     */
    public abstract long getNeededBytes();

    /**
     * The bytes that the reads the window started since it was opened last ask the files for, at aligned offsets and
     * lengths.
     */
    public final long getReadBytes() {
        return reads.getReadBytes();
    }

    /**
     * Whether no read of the window is in flight, so that its owner may free its memory or read into it again.
     */
    public final boolean isSettled() {
        return reads.isSettled();
    }

    /**
     * Lets go of the window, which reads no more until its owner binds it again: takes back the reads no thread of the
     * pool has started, see {@link #dropQueuedReads()}, and returns true when no read of the window is in flight, so
     * that the caller may free its memory or bind it again at once. Otherwise the window belongs to its reads in
     * progress, which keep the files of the partition open, and returns false: {@code owner} learns of the hand-off at
     * once, on this thread, see {@link Owner#onHandOff}, and the thread that completes the last read lets go of the
     * files and hands the memory back to it, see {@link Owner#onReadsSettled}. No thread waits for the reads.
     */
    public final boolean release(Owner owner) {
        dropQueuedReads();
        if (reads.isSettled()) {
            final boolean isSettled = reads.release();
            assert isSettled;
            return true;
        }
        final ReadFileRef fileRef = getFileRef();
        assert fileRef != null && fileRef.isOpen();
        fileRef.acquireForReads();
        heldFile = fileRef;
        this.owner = owner;
        owner.onHandOff(this);
        final ReleaseObserver observer = reads.getQueue().getReleaseObserver();
        if (observer != null) {
            observer.onHandOff(this);
        }
        if (reads.release()) {
            // the reads completed after the window looked, before it let go: this thread settles it
            settle();
        }
        return false;
    }

    /**
     * The open file container whose descriptors in-flight reads of this window require.
     */
    @Nullable ReadFileRef getFileRef() {
        return partition;
    }

    /**
     * Credits the tracker that charges the memory of the window with the bytes it holds, and frees them later without
     * one: the owner of a released window does so when the tracker cannot outlive its own owner, see
     * {@link Owner#onHandOff}.
     */
    public abstract void untrack();

    /**
     * Lets go of the files of the partition that the reads of the released window kept open and hands its memory back to
     * its owner, once no read holds it, on the thread that completed the last read.
     */
    final void settle() {
        final ReadFileRef held = heldFile;
        final Owner releasedOwner = owner;
        final FileReadQueue queue = reads.getQueue();
        assert held != null && releasedOwner != null;
        heldFile = null;
        owner = null;
        try {
            held.releaseForReads();
        } catch (Throwable th) {
            LOG.critical().$("could not close the files of a released window [").$(held.describeFile())
                    .$(", error=").$(th).I$();
        }
        try {
            releasedOwner.onReadsSettled(this);
        } catch (Throwable th) {
            LOG.critical().$("could not free a released window [error=").$(th).I$();
        }
        final ReleaseObserver observer = queue.getReleaseObserver();
        if (observer != null) {
            observer.onSettled(this);
        }
    }

    public interface Listener {
        /**
         * The reads the window started have completed; called on the thread that completed the last of them. The
         * window may have settled by then, and its owner may have freed it or read into it again: the listener wakes
         * the window's thread and reads nothing of the window.
         */
        void onReadsComplete(FileWindow window);
    }

    /**
     * The owner of the buffers of a window, which it lets go of with {@link #release} while reads may be in flight.
     */
    public interface Owner {
        /**
         * The release of {@code window} handed it to its reads in flight; called on the releasing thread before any of
         * them may settle it. The owner keeps whatever charges its memory until {@link #onReadsSettled}.
         */
        void onHandOff(FileWindow window);

        /**
         * No read holds the buffers of the released {@code window} any more, which are the owner's again to free or to
         * read into once a read binds the window again; called once after each {@link #onHandOff}, on the thread
         * that completed the last read, or on the releasing thread when they completed as it let go.
         */
        void onReadsSettled(FileWindow window);
    }

    /**
     * Test hook that learns of the windows released with reads in flight, see
     * {@link FileReadPool#setReleaseObserver}.
     */
    @TestOnly
    public interface ReleaseObserver {
        /**
         * A release handed {@code window} to its reads in flight, on the releasing thread.
         */
        void onHandOff(FileWindow window);

        /**
         * The reads of the released {@code window} settled, and its owner and the files are released, on the thread that
         * completed the last read.
         */
        void onSettled(FileWindow window);
    }
}
