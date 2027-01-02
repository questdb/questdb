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

import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * The reads and tasks of one owner, the execution of a scan, which a {@link FileReadPool} runs in turn with those of
 * the other owners, see {@link FileReadPool#acquireQueue()}. The queue runs its tasks before its reads, each kind in the
 * order of their submits. Its close returns it to the pool, once nothing it queued runs.
 */
public final class FileReadQueue implements QuietCloseable {
    // the list the pool holds the queue in while the queue has work waiting, see FileReadPool
    static final int LIST_NONE = 0;
    static final int LIST_READY = 1;
    static final int LIST_YIELDING = 2;
    static final int PROBE_SKIP = 0;
    static final int PROBE_INLINE = 1;
    static final int PROBE_EXCLUSIVE = 2;
    private static final int COLD_READ_BACKOFF_BATCHES = 64;
    // Sentinel indicating a single driver is probing the page cache from neutral state 0 via RWF_NOWAIT.
    private static final int PROBE_IN_FLIGHT = Integer.MIN_VALUE;
    // Consecutive non-blocking inline reads required to confirm hot page-cache reads.
    // Requiring >= 2 hits prevents a 1-in-64 probe on a cold scan from suppressing async prefetch.
    private static final int WARM_INLINE_CONFIRM_HITS = 2;
    private final FileReadPool pool;
    // Single atomic state encoding cold backoff, exclusive probe, and warm inline streak:
    //   PROBE_IN_FLIGHT: one driver is running a non-blocking RWF_NOWAIT probe from neutral state 0
    //   -64..-1: remaining batches sent directly to the async pool before re-probing
    //         0: neutral (eligible for inline probe, warm not yet confirmed)
    //       > 0: consecutive warm inline hits (1..WARM_INLINE_CONFIRM_HITS)
    private final AtomicInteger probeState = new AtomicInteger();
    // the reads and tasks that a worker runs, which the pool counts while it holds them, see FileReadPool
    int inFlight;
    // whether the owner closed the queue while work of it was in flight, which the pool takes back as it completes
    boolean isReleased;
    int list = LIST_NONE;
    // the pool links the queues that have work waiting through these fields
    FileReadQueue nextQueue;
    FileReadQueue previousQueue;
    // Whether reads submitted to this queue first attempt a non-blocking read on the submitting thread
    // before falling back to worker threads.
    private volatile boolean isTryNonBlocking;
    private FileRead readHead;
    private FileRead readTail;
    private FileTask taskHead;
    private FileTask taskTail;

    FileReadQueue(FileReadPool pool) {
        this.pool = pool;
    }

    /**
     * Takes {@code read} back when no worker has started it, see {@link FileReadPool#cancel(FileRead)}.
     */
    public boolean cancel(FileRead read) {
        return pool.cancel(this, read);
    }

    /**
     * Takes {@code task} back when no worker has started it: the task then never runs, and the caller owns it again.
     * False when the task waits in no queue: a thread runs or ran it.
     */
    public boolean cancel(FileTask task) {
        return pool.cancel(this, task);
    }

    /**
     * Returns the queue to its pool, which hands it out again once the work of it in flight completed: the owner of a
     * read or task that a worker runs may let go of it, see {@link FileWindow#release} and {@link IoPartition#release()}.
     * No work may wait in the queue.
     */
    @Override
    public void close() {
        pool.releaseQueue(this);
    }

    public boolean isAsync() {
        return pool.getWorkerCount() > 0;
    }

    public boolean isTryNonBlocking() {
        return isTryNonBlocking;
    }

    /**
     * Whether this queue is currently attempting warm non-blocking reads on the driver thread
     * rather than backing off to async worker threads.
     */
    public boolean isWarmNonBlocking() {
        final int state = probeState.get();
        return isTryNonBlocking && (state >= 0 || state == PROBE_IN_FLIGHT);
    }

    /**
     * Whether warm non-blocking reads have been confirmed by consecutive inline hits without
     * hitting a cold-cache backoff. Used to suppress speculative cross-RG async read-ahead on
     * hot page-cache scans without introducing bubbles during cold-scan re-probes.
     */
    public boolean isWarmInlineConfirmed() {
        return isTryNonBlocking && probeState.get() >= WARM_INLINE_CONFIRM_HITS;
    }

    public void setTryNonBlocking(boolean isTryNonBlocking) {
        this.isTryNonBlocking = isTryNonBlocking;
        this.probeState.set(0);
    }

    /**
     * Queues the read for a worker behind the reads of this queue, which the workers serve in turn with the other
     * queues, as {@link FileReadPool#submit(FileRead)} does.
     */
    public void submit(FileRead read) {
        pool.submit(this, read);
    }

    /**
     * Queues the task for a worker, before the reads of this queue, and returns without waiting for it. Without workers,
     * or once {@link FileReadPool#close()} has started, runs the task before returning. Allocates nothing either way.
     */
    public void submit(FileTask task) {
        pool.submit(this, task);
    }

    /**
     * Submits all non-null reads in {@code reads} as a single intrusive batch under one queue operation.
     */
    public void submitBatch(ObjList<FileRead> reads) {
        FileRead head = null;
        FileRead tail = null;
        int count = 0;
        for (int i = 0, n = reads.size(); i < n; i++) {
            final FileRead read = reads.getQuick(i);
            if (read == null) {
                continue;
            }
            assert !read.isPending && read.prev == null && read.next == null : "file read already linked or pending";
            if (tail == null) {
                head = read;
            } else {
                tail.next = read;
                read.prev = tail;
            }
            tail = read;
            count++;
        }
        if (count > 0) {
            pool.submitBatch(this, head, tail, count);
        }
    }

    void submitBatch(FileRead head, FileRead tail, int count) {
        pool.submitBatch(this, head, tail, count);
    }

    void onColdReadDetected() {
        probeState.set(-COLD_READ_BACKOFF_BATCHES);
    }

    void onWarmInlineRead(boolean isProbeOwner) {
        while (true) {
            final int cur = probeState.get();
            if (cur == PROBE_IN_FLIGHT) {
                if (!isProbeOwner) {
                    return;
                }
                if (probeState.compareAndSet(PROBE_IN_FLIGHT, 1)) {
                    return;
                }
                continue;
            }
            if (cur < 0 || cur >= WARM_INLINE_CONFIRM_HITS) {
                return;
            }
            if (probeState.compareAndSet(cur, cur + 1)) {
                return;
            }
        }
    }

    void releaseInlineProbe() {
        probeState.compareAndSet(PROBE_IN_FLIGHT, 0);
    }

    void resetForPool() {
        isTryNonBlocking = false;
        probeState.set(0);
    }

    int beginInlineProbe(boolean isSerializeNeutralProbe) {
        while (true) {
            final int cur = probeState.get();
            if (cur > 0) {
                return PROBE_INLINE;
            }
            if (cur == 0) {
                if (!isSerializeNeutralProbe) {
                    return PROBE_INLINE;
                }
                if (probeState.compareAndSet(0, PROBE_IN_FLIGHT)) {
                    return PROBE_EXCLUSIVE;
                }
                continue;
            }
            if (cur == PROBE_IN_FLIGHT) {
                Thread.onSpinWait();
                continue;
            }
            if (probeState.compareAndSet(cur, cur + 1)) {
                return PROBE_SKIP;
            }
        }
    }

    public @Nullable IoFdCache getFdCache() {
        return pool.getFdCache();
    }

    @Nullable FileWindow.ReleaseObserver getReleaseObserver() {
        return pool.getReleaseObserver();
    }

    public @Nullable FileTask.ReleaseObserver getTaskReleaseObserver() {
        return pool.getTaskReleaseObserver();
    }

    public boolean hasReleaseObservers() {
        return pool.hasReleaseObservers();
    }

    boolean hasWork() {
        return taskHead != null || readHead != null;
    }

    boolean isQueued(FileRead read) {
        return read.prev != null || readHead == read;
    }

    boolean isQueued(FileTask task) {
        return task.prev != null || taskHead == task;
    }

    FileRead pollRead() {
        final FileRead read = readHead;
        assert read != null : "file read queue polled without reads";
        unlink(read);
        return read;
    }

    @Nullable FileTask pollTask() {
        final FileTask task = taskHead;
        if (task != null) {
            unlink(task);
        }
        return task;
    }

    void push(FileRead read) {
        if (readTail == null) {
            readHead = read;
        } else {
            readTail.next = read;
            read.prev = readTail;
        }
        readTail = read;
    }

    void pushBatch(FileRead head, FileRead tail) {
        assert head != null && tail != null && head.prev == null && tail.next == null;
        if (readTail == null) {
            readHead = head;
        } else {
            readTail.next = head;
            head.prev = readTail;
        }
        readTail = tail;
    }

    void push(FileTask task) {
        if (taskTail == null) {
            taskHead = task;
        } else {
            taskTail.next = task;
            task.prev = taskTail;
        }
        taskTail = task;
    }

    void unlink(FileRead read) {
        final FileRead next = read.next;
        final FileRead prev = read.prev;
        if (prev == null) {
            readHead = next;
        } else {
            prev.next = next;
        }
        if (next == null) {
            readTail = prev;
        } else {
            next.prev = prev;
        }
        read.next = null;
        read.prev = null;
    }

    void unlink(FileTask task) {
        final FileTask next = task.next;
        final FileTask prev = task.prev;
        if (prev == null) {
            taskHead = next;
        } else {
            prev.next = next;
        }
        if (next == null) {
            taskTail = prev;
        } else {
            next.prev = prev;
        }
        task.next = null;
        task.prev = null;
    }
}
