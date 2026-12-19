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

import org.jetbrains.annotations.TestOnly;

/**
 * Blocking file work other than a read of a column file that a {@link FileReadPool} runs for the owner of a
 * {@link FileReadQueue}: the open of the column files of a partition, or a search of its designated timestamp. A queue
 * runs its tasks before its reads. The owner reuses one instance: between {@link FileReadQueue#submit(FileTask)} and the
 * end of {@link #complete()}, or a {@link FileReadQueue#cancel(FileTask)} that took it back, the pool owns the task, and
 * the owner must not submit it again.
 */
public abstract class FileTask {
    // FileReadQueue links queued tasks through these fields, so a submit allocates no queue node
    FileTask next;
    FileTask prev;
    private volatile boolean isPending;

    /**
     * Whether the task waits in a queue or runs: true from its submit until the pool let go of it, before it calls
     * {@link #complete()}, or until a cancel took it back.
     */
    public final boolean isPending() {
        return isPending;
    }

    /**
     * Learns that the task ran, once the pool let go of it, see {@link #isPending()}, on the thread that ran it: wakes
     * the threads that wait for it with saved state, or, when its owner let go of it while it ran, lets go of what it
     * holds. It must not throw, and should not block: on a worker it holds up every queued task and read.
     */
    protected abstract void complete();

    /**
     * Does the work of the task on the thread that runs it: a worker of the pool, or the submitting thread when the pool
     * has no workers or is closed. It must not throw: a failure is the outcome of the task, which {@link #complete()}
     * publishes.
     */
    protected abstract void execute();

    /**
     * Lets go of the task, which no thread runs or queues any longer.
     */
    final void settle() {
        isPending = false;
    }

    final void submitted() {
        assert !isPending : "file task resubmitted before it completed";
        isPending = true;
    }

    /**
     * Test hook that learns of the tasks whose owner let go of them while they ran, see
     * {@link FileReadPool#setTaskReleaseObserver}.
     */
    @TestOnly
    public interface ReleaseObserver {
        /**
         * The owner let go of {@code task}, which runs on a worker and lets go of what it holds as it completes; called
         * on the owner's thread.
         */
        void onHandOff(FileTask task);

        /**
         * The released {@code task} completed and let go of what it held, on the thread that ran it.
         */
        void onSettled(FileTask task);
    }
}
