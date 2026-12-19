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

import java.util.concurrent.atomic.AtomicLong;

/**
 * The reads of a {@link ColumnWindow}, which a {@link FileReadPool} runs, and the holds on the window's buffers. The
 * window's thread starts the reads of a phase and holds the phase open while it does; the pool's threads only complete
 * them, and the thread that completes the last read of a phase tells the window's listener. A read that no thread of
 * the pool has started may be taken back, which counts it down as a completion would.
 * <p>
 * The window's owner holds its buffers, and so does each read in flight, which writes into them. The owner may let go
 * of the window while reads are in flight: the thread that completes the last of them then settles the window, see
 * {@link ColumnWindow#release}, so that no thread waits for a read. One atomic counts both the holds and the reads of
 * the phase, so a phase that has completed holds no read: a window whose reads the owner saw complete settles at once.
 */
final class WindowReads implements FileReadListener {
    // the owner's hold on the window, in the word of the holds
    private static final long OWNER = 1L << 62;
    // a read in flight: a hold on the window, and a read of the phase in the word below
    private static final long READ = (1L << 32) + 1;
    // the holds on the window, the owner's and one for each read in flight, above the reads of the phase that have not
    // completed and the window's thread while it starts them
    private final AtomicLong state = new AtomicLong(OWNER);
    private final ColumnWindow window;
    private ColumnWindow.Listener listener;
    private FileReadQueue queue;
    // the bytes the reads the window started since its last read began ask the files for
    private long readBytes;

    WindowReads(ColumnWindow window) {
        this.window = window;
    }

    @Override
    public void onReadComplete(FileRead read) {
        complete(READ);
    }

    /**
     * Opens a phase, which the window's thread holds open while it starts the phase's reads, see {@link #endPhaseStart}.
     */
    void beginPhase() {
        assert isSettled();
        state.incrementAndGet();
    }

    /**
     * Takes back {@code read}, of {@code length} bytes, when no thread of the pool has started it, which counts it down.
     */
    void cancel(FileRead read, long length) {
        if (queue.cancel(read)) {
            readBytes -= length;
            complete(READ);
        }
    }

    /**
     * Lets go of the phase the window's thread held open while it started its reads, which completes it when they
     * have.
     */
    void endPhaseStart() {
        complete(1);
    }

    FileReadQueue getQueue() {
        return queue;
    }

    long getReadBytes() {
        return readBytes;
    }

    /**
     * Whether every read of the phase has completed, so that none is in flight.
     */
    boolean isComplete() {
        return (int) state.get() == 0;
    }

    /**
     * Whether nothing holds the buffers of the window but its owner, or, once the owner let go of it, nothing at all.
     */
    boolean isIdle() {
        return (state.get() & ~OWNER) == 0;
    }

    /**
     * Whether the owner holds the window and no read of it is in flight.
     */
    boolean isSettled() {
        return state.get() == OWNER;
    }

    /**
     * Binds the reads to {@code queue}, and the window to an owner again once its last owner let go of it.
     */
    void of(FileReadQueue queue, ColumnWindow.Listener listener) {
        assert isIdle() : "window still reads";
        state.set(OWNER);
        this.queue = queue;
        this.listener = listener;
    }

    /**
     * Lets go of the owner's hold: true when no read is in flight, false when the thread that completes the last of
     * them settles the window.
     */
    boolean release() {
        assert state.get() >= OWNER : "window released twice";
        return state.addAndGet(-OWNER) == 0;
    }

    void resetReadBytes() {
        readBytes = 0;
    }

    /**
     * Starts {@code read}, of {@code length} bytes, whose completion this counts down.
     */
    void submit(FileRead read, long length) {
        readBytes += length;
        state.addAndGet(READ);
        queue.submit(read);
    }

    private void complete(long count) {
        // a window the owner let go of may be bound again once it settles
        final ColumnWindow.Listener listener = this.listener;
        final long remaining = state.addAndGet(-count);
        if (remaining == 0) {
            window.settle();
        }
        if ((int) remaining == 0) {
            listener.onReadsComplete(window);
        }
    }
}
