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
import io.questdb.mp.CarrierIdentity;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * A few dedicated threads that execute blocking positional file reads and other blocking file work, see
 * {@link FileTask}, so that a query driver running on a fiber can submit a read, yield, and get woken by the
 * {@link FileReadListener} instead of blocking its carrier. The workers run nothing but the work and its completion.
 * <p>
 * Each owner, the execution of a scan, queues its work in a {@link FileReadQueue} of its own, see
 * {@link #acquireQueue()}, and the workers take one read or task at a time from the queues that have work waiting, in
 * turn, so that the reads of one query do not wait for the backlog of another. A queue whose work occupies half the
 * workers yields to the queues below that: the workers serve it only when none of those has work waiting, so that a
 * query that has work in flight on every worker leaves the next free worker to another query. A queue and the reads and
 * tasks it holds form intrusive lists, so a submit allocates nothing, and a cancel takes back a read or task no worker
 * has started, wherever it waits. The lists sit behind a plain monitor rather than a {@code java.util.concurrent} lock:
 * drivers submit from inside raw continuation bodies, where those locks can lose track of their owner (see
 * {@code DelayHeap}). Idle workers wait on the monitor.
 * <p>
 * Without workers, or once {@link #close()} has started, a submit executes the work and its completion on the calling
 * thread.
 */
public final class FileReadPool implements QuietCloseable {
    // a worker thread's name is this prefix followed by the worker's index
    public static final String WORKER_NAME_PREFIX = "questdb-file-read-";
    public static final long NOWAIT_EAGAIN = -2L;
    public static final long NOWAIT_UNSUPPORTED = -3L;
    private static final long INLINE_COLD_THRESHOLD_NANOS = 500_000L;
    private static final long INLINE_WARM_MAX_BATCH_BYTES = 2L << 20;
    private static final Log LOG = LogFactory.getLog(FileReadPool.class);
    // the queue of the reads submitted to the pool itself
    private final FileReadQueue defaultQueue;
    private final @Nullable IoFdCache fdCache;
    private final FilesFacade ff;
    // the work of a queue the workers run at once at which the queue yields to the queues below it
    private final int inFlightLimit;
    private final Object lock = new Object();
    private final ObjList<FileReadQueue> spareQueues = new ObjList<>();
    private final ObjList<Thread> workers;
    // the callers that wait for the pool to run and hold no work, see awaitIdle
    private int idleWaiterCount;
    // true on Linux until preadNowait0 reports ENOSYS/EOPNOTSUPP
    private volatile boolean isNowaitSupported = Os.isLinux();
    private boolean isQueueOpen;
    // test hook replacing preadNowait0 to exercise Linux RWF_NOWAIT paths deterministically on any OS
    private volatile @Nullable NowaitReader nowaitReader;
    // the queues with work waiting below the limit, in the order the workers serve them
    private FileReadQueue readyHead;
    private FileReadQueue readyTail;
    // see setReleaseObserver
    private volatile @Nullable FileWindow.ReleaseObserver releaseObserver;
    // the workers that took work whose completion has not returned yet
    private int runningWorkerCount;
    // lock acquisitions that queued reads or tasks for worker execution, for tests
    private long submitLockCount;
    // see setTaskReleaseObserver
    private volatile @Nullable FileTask.ReleaseObserver taskReleaseObserver;
    // workers currently parked in lock.wait() inside take()
    private int waitingWorkerCount;
    // the queues with work waiting at the limit, which the workers serve when no queue is ready
    private FileReadQueue yieldingHead;
    private FileReadQueue yieldingTail;

    public FileReadPool(FilesFacade ff, int workerCount) {
        this(ff, workerCount, null);
    }

    public FileReadPool(FilesFacade ff, int workerCount, @Nullable IoFdCache fdCache) {
        if (workerCount < 0) {
            throw new IllegalArgumentException("workerCount must be >= 0, got " + workerCount);
        }
        this.ff = ff;
        this.fdCache = fdCache;
        this.workers = new ObjList<>(workerCount);
        this.inFlightLimit = Math.max(1, workerCount / 2);
        this.defaultQueue = new FileReadQueue(this);
        this.isQueueOpen = workerCount > 0;
        for (int i = 0; i < workerCount; i++) {
            final Worker worker = new Worker();
            final Thread thread = new Thread(worker::run, WORKER_NAME_PREFIX + i);
            thread.setDaemon(true);
            workers.add(thread);
        }
        try {
            for (int i = 0; i < workerCount; i++) {
                workers.getQuick(i).start();
            }
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    /**
     * A queue of the caller's own, which keeps its work apart from that of the other queues; its close returns it to the
     * pool, which hands it out again.
     */
    public FileReadQueue acquireQueue() {
        synchronized (lock) {
            if (spareQueues.size() > 0) {
                return spareQueues.popLast();
            }
        }
        return new FileReadQueue(this);
    }

    /**
     * Waits until the pool runs and holds no work, see {@link #isIdle()}, for at most {@code timeoutMillis}; false when
     * the time passed first.
     */
    @TestOnly
    public boolean awaitIdle(long timeoutMillis) {
        final long deadline = System.currentTimeMillis() + timeoutMillis;
        synchronized (lock) {
            idleWaiterCount++;
            try {
                while (!isIdle0()) {
                    final long remaining = deadline - System.currentTimeMillis();
                    if (remaining <= 0) {
                        return false;
                    }
                    lock.wait(remaining);
                }
                return true;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            } finally {
                idleWaiterCount--;
            }
        }
    }

    /**
     * Takes {@code read}, which the pool's own queue holds, back from the queue when no worker has started it: the read
     * then never executes and its listener never runs, and the caller owns the read again. False when the read is not
     * queued: a worker executes or has executed it, or the pool executed it on the thread that submitted it.
     */
    public boolean cancel(FileRead read) {
        return cancel(defaultQueue, read);
    }

    /**
     * Executes every read and task submitted before the call, runs its completion, and then stops the workers. Work
     * submitted after the call starts runs on the submitting thread. Idempotent. Called from a completion, it does not
     * wait for the worker that runs that completion, which drains what is left of the queues once the completion
     * returns.
     */
    @Override
    public void close() {
        synchronized (lock) {
            isQueueOpen = false;
            lock.notifyAll();
        }
        final Thread current = Thread.currentThread();
        boolean isInterrupted = false;
        for (int i = 0, n = workers.size(); i < n; i++) {
            final Thread worker = workers.getQuick(i);
            while (worker != current && worker.isAlive()) {
                try {
                    worker.join();
                } catch (InterruptedException e) {
                    isInterrupted = true;
                }
            }
        }
        if (isInterrupted) {
            current.interrupt();
        }
    }

    @TestOnly
    public long getSubmitLockCount() {
        synchronized (lock) {
            return submitLockCount;
        }
    }

    public int getWorkerCount() {
        return workers.size();
    }

    public boolean hasReleaseObservers() {
        return releaseObserver != null || taskReleaseObserver != null;
    }

    /**
     * Whether the pool runs and holds no work: every read and task submitted before has executed and its completion has
     * returned, so that what the completions release, such as the files of a partition that a released window handed to
     * its reads, see {@link FileWindow#release}, or that a running open closes, see {@link IoPartition#release()}, is
     * released.
     */
    @TestOnly
    public boolean isIdle() {
        synchronized (lock) {
            return isIdle0();
        }
    }

    /**
     * Test hook overriding Linux {@code preadv2(..., RWF_NOWAIT)} calls so tests can deterministically
     * verify {@link #NOWAIT_EAGAIN} cold backoff, {@link #NOWAIT_UNSUPPORTED} fallback, and short EOF
     * handling on any OS; {@code null} restores platform defaults.
     */
    @TestOnly
    public void setNowaitReaderForTesting(@Nullable NowaitReader reader) {
        nowaitReader = reader;
        isNowaitSupported = reader != null || Os.isLinux();
    }

    /**
     * Test hook that learns of each window that reads through the pool and is released with reads in flight, see
     * {@link FileWindow#release}, and of its reads settling, so a test can tell when every such window has been
     * freed; null removes it.
     */
    @TestOnly
    public void setReleaseObserver(@Nullable FileWindow.ReleaseObserver observer) {
        releaseObserver = observer;
    }

    /**
     * Test hook that learns of each task that its owner let go of while it runs, see {@link IoPartition#release()} and
     * {@link IoTableReader#clear()}, and of the task settling as it completes, so a test can tell when every such task
     * has let go of what it held; null removes it.
     */
    @TestOnly
    public void setTaskReleaseObserver(@Nullable FileTask.ReleaseObserver observer) {
        taskReleaseObserver = observer;
    }

    /**
     * Queues the read for a worker in the pool's own queue and returns without waiting for it, see
     * {@link FileReadQueue#submit(FileRead)}. Without workers, or once {@link #close()} has started, executes the read
     * and runs its listener before returning. Allocates nothing either way.
     */
    public void submit(FileRead read) {
        submit(defaultQueue, read);
    }

    boolean cancel(FileReadQueue queue, FileRead read) {
        synchronized (lock) {
            if (!queue.isQueued(read)) {
                return false;
            }
            queue.unlink(read);
            read.isPending = false;
            unlinkIfIdle(queue);
            return true;
        }
    }

    boolean cancel(FileReadQueue queue, FileTask task) {
        synchronized (lock) {
            if (!queue.isQueued(task)) {
                return false;
            }
            queue.unlink(task);
            unlinkIfIdle(queue);
        }
        task.settle();
        return true;
    }

    @Nullable IoFdCache getFdCache() {
        return fdCache;
    }

    @Nullable FileWindow.ReleaseObserver getReleaseObserver() {
        return releaseObserver;
    }

    @Nullable FileTask.ReleaseObserver getTaskReleaseObserver() {
        return taskReleaseObserver;
    }

    /**
     * Takes back {@code queue}, which holds no queued work: at once when no worker runs work of it, or else as the last
     * such work completes, see {@link #settle}.
     */
    void releaseQueue(FileReadQueue queue) {
        assert queue != defaultQueue : "the pool's own queue released";
        synchronized (lock) {
            assert !queue.hasWork() : "file read queue released while it has work";
            assert !queue.isReleased : "file read queue released twice";
            if (queue.inFlight == 0) {
                queue.resetForPool();
                spareQueues.add(queue);
            } else {
                queue.isReleased = true;
            }
        }
    }

    void submit(FileReadQueue queue, FileRead read) {
        assert !read.isPending : "file read resubmitted before its listener ran";
        read.isPending = true;
        read.setOutcome(0, 0);
        if (queue.isTryNonBlocking() && ff.isCachingSafe() && tryReadSingleNonBlocking(queue, read)) {
            completeRead(read);
            return;
        }
        synchronized (lock) {
            if (isQueueOpen) {
                submitLockCount++;
                queue.push(read);
                offer(queue, 1);
                return;
            }
        }
        executeRead(read);
        completeRead(read);
    }

    void submit(FileReadQueue queue, FileTask task) {
        task.submitted();
        synchronized (lock) {
            if (isQueueOpen) {
                submitLockCount++;
                queue.push(task);
                offer(queue, 1);
                return;
            }
        }
        executeTask(task);
        completeTask(task);
    }

    void submitBatch(FileReadQueue queue, FileRead head, FileRead tail, int count) {
        assert count > 0 && head != null && tail != null && head.prev == null && tail.next == null;
        for (FileRead current = head; current != null; current = current.next) {
            assert !current.isPending : "file read resubmitted before its listener ran";
            current.isPending = true;
            current.setOutcome(0, 0);
        }
        if (queue.isTryNonBlocking() && ff.isCachingSafe()) {
            final FileRead remaining = tryReadBatchNonBlocking(queue, head, tail);
            if (remaining == null) {
                return;
            }
            head = remaining;
            int remainingCount = 0;
            for (FileRead current = head; current != null; current = current.next) {
                remainingCount++;
            }
            count = remainingCount;
        }
        synchronized (lock) {
            if (isQueueOpen) {
                submitLockCount++;
                queue.pushBatch(head, tail);
                offer(queue, count);
                return;
            }
        }
        FileRead current = head;
        while (current != null) {
            final FileRead next = current.next;
            current.prev = null;
            current.next = null;
            executeRead(current);
            completeRead(current);
            current = next;
        }
    }

    private static native long preadNowait0(int fd, long buf, long len, long offset);

    private long preadNowait(long fd, long buf, long len, long offset) {
        final NowaitReader hook = nowaitReader;
        return hook != null ? hook.preadNowait(fd, buf, len, offset) : preadNowait0(Files.toOsFd(fd), buf, len, offset);
    }

    /**
     * Reads {@code read} non-blockingly via {@code preadv2(..., RWF_NOWAIT)}. On Linux,
     * {@code filemap_read()} returns a short positive count ({@code 0 < res < len}) when a prefix
     * is page-cache resident and a subsequent page is cold or EOF is reached; re-probing the tail
     * completes multi-folio warm hits inline and distinguishes warm EOF ({@code 0}) from a cold
     * page ({@link #NOWAIT_EAGAIN}).
     */
    private long preadNowaitFull(FileRead read) {
        final long fd = read.getFd();
        final long buf = read.getAddress();
        final long len = read.getLength();
        final long offset = read.getOffset();
        final long res = preadNowait(fd, buf, len, offset);
        if (res == len || res <= 0) {
            return res;
        }
        long total = res;
        while (total < len) {
            final long remaining = len - total;
            final long next = preadNowait(fd, buf + total, remaining, offset + total);
            if (next > 0) {
                if (next > remaining) {
                    return -1;
                }
                total += next;
                continue;
            }
            if (next == 0) {
                // Proven warm EOF at offset + total.
                return total;
            }
            if (next == NOWAIT_EAGAIN) {
                // Preserve the already-read warm prefix in read.result so the async resubmit
                // reads only the cold tail suffix without re-reading [offset, offset + total).
                read.setOutcome(total, 0);
                return NOWAIT_EAGAIN;
            }
            // NOWAIT_UNSUPPORTED or negative I/O error.
            return next;
        }
        return total;
    }

    /**
     * Attempts a single read without blocking the calling driver thread: uses Linux
     * {@code preadv2(..., RWF_NOWAIT)} when available, or a latency-guarded warm page-cache
     * read otherwise. Returns true when {@code read}'s outcome has been populated. If an
     * unexpected {@link Throwable} escapes {@link #preadNowaitFull(FileRead)}, hands {@code read}
     * to the pool (or executes it inline if closed) so it is never stranded with
     * {@code isPending == true}.
     */
    private boolean tryReadSingleNonBlocking(FileReadQueue queue, FileRead read) {
        final int probe = queue.beginInlineProbe(isNowaitSupported);
        if (probe == FileReadQueue.PROBE_SKIP) {
            return false;
        }
        boolean isProbeOwner = probe == FileReadQueue.PROBE_EXCLUSIVE;
        try {
            if (isNowaitSupported) {
                final long len = read.getLength();
                final long res;
                try {
                    res = preadNowaitFull(read);
                } catch (Throwable th) {
                    submitSuffixAfterFailure(queue, read, read, th);
                    throw th;
                }
                if (res == len) {
                    read.setOutcome(res, 0);
                    queue.onWarmInlineRead(isProbeOwner);
                    isProbeOwner = false;
                    return true;
                }
                if (res == NOWAIT_EAGAIN) {
                    queue.onColdReadDetected();
                    isProbeOwner = false;
                    return false;
                }
                if (res == NOWAIT_UNSUPPORTED) {
                    isNowaitSupported = false;
                } else {
                    // Proven warm EOF short read or error: let FilesFacade report exact length/errno
                    // without marking a warm EOF read as cold.
                    return false;
                }
            }
        } finally {
            if (isProbeOwner) {
                queue.releaseInlineProbe();
            }
        }
        if (read.getLength() > INLINE_WARM_MAX_BATCH_BYTES) {
            return false;
        }
        final long startNs = System.nanoTime();
        executeRead(read);
        if (System.nanoTime() - startNs >= INLINE_COLD_THRESHOLD_NANOS) {
            queue.onColdReadDetected();
        } else {
            queue.onWarmInlineRead(false);
        }
        return true;
    }

    /**
     * Attempts to satisfy reads in {@code head..tail} without blocking on the submitting driver thread.
     * Completed reads have their listeners invoked immediately; returns the first uncompleted read
     * (detached at its {@code prev} link) to submit asynchronously, or {@code null} when every read
     * in the batch completed inline. If an unexpected {@link Throwable} escapes mid-batch, any
     * untouched suffix is handed to the pool (or executed inline if closed) so no read is stranded
     * with {@code isPending == true}.
     */
    private @Nullable FileRead tryReadBatchNonBlocking(FileReadQueue queue, FileRead head, FileRead tail) {
        final int probe = queue.beginInlineProbe(isNowaitSupported);
        if (probe == FileReadQueue.PROBE_SKIP) {
            return head;
        }
        boolean isProbeOwner = probe == FileReadQueue.PROBE_EXCLUSIVE;
        boolean isWarmRecorded = false;
        try {
            if (isNowaitSupported) {
                FileRead current = head;
                while (current != null) {
                    final long len = current.getLength();
                    final long res;
                    try {
                        res = preadNowaitFull(current);
                    } catch (Throwable th) {
                        submitSuffixAfterFailure(queue, current, tail, th);
                        throw th;
                    }
                    if (res == len) {
                        if (isProbeOwner) {
                            // Promote neutral probe to warm state immediately so sibling drivers proceed
                            // inline without waiting for the rest of this batch or acquiring the submit lock.
                            queue.onWarmInlineRead(true);
                            isProbeOwner = false;
                            isWarmRecorded = true;
                        }
                        final FileRead next = current.next;
                        current.prev = null;
                        current.next = null;
                        if (next != null) {
                            next.prev = null;
                        }
                        current.setOutcome(res, 0);
                        try {
                            completeRead(current);
                        } catch (Throwable th) {
                            if (next != null) {
                                submitSuffixAfterFailure(queue, next, tail, th);
                            }
                            throw th;
                        }
                        current = next;
                        continue;
                    }
                    if (res == NOWAIT_EAGAIN) {
                        queue.onColdReadDetected();
                        isProbeOwner = false;
                        return current;
                    }
                    if (res == NOWAIT_UNSUPPORTED) {
                        isNowaitSupported = false;
                        head = current;
                        break;
                    }
                    // Proven warm EOF short read or error: submit the remaining suffix asynchronously without marking cold.
                    return current;
                }
                if (current == null) {
                    if (!isWarmRecorded) {
                        queue.onWarmInlineRead(false);
                    }
                    return null;
                }
            }
        } finally {
            if (isProbeOwner) {
                queue.releaseInlineProbe();
            }
        }
        long totalBytes = 0;
        for (FileRead r = head; r != null; r = r.next) {
            totalBytes += r.getLength();
            if (totalBytes > INLINE_WARM_MAX_BATCH_BYTES) {
                return head;
            }
        }
        final long startNs = System.nanoTime();
        FileRead current = head;
        while (current != null) {
            final FileRead next = current.next;
            current.prev = null;
            current.next = null;
            if (next != null) {
                next.prev = null;
            }
            try {
                executeRead(current);
                completeRead(current);
            } catch (Throwable th) {
                if (next != null) {
                    submitSuffixAfterFailure(queue, next, tail, th);
                }
                throw th;
            }
            current = next;
            if (System.nanoTime() - startNs >= INLINE_COLD_THRESHOLD_NANOS) {
                queue.onColdReadDetected();
                return current;
            }
        }
        queue.onWarmInlineRead(false);
        return null;
    }

    private void submitSuffixAfterFailure(FileReadQueue queue, FileRead head, FileRead tail, Throwable primary) {
        try {
            int remainingCount = 0;
            for (FileRead r = head; r != null; r = r.next) {
                remainingCount++;
            }
            synchronized (lock) {
                if (isQueueOpen) {
                    submitLockCount++;
                    queue.pushBatch(head, tail);
                    offer(queue, remainingCount);
                    return;
                }
            }
            FileRead current = head;
            while (current != null) {
                final FileRead next = current.next;
                current.prev = null;
                current.next = null;
                executeRead(current);
                completeRead(current);
                current = next;
            }
        } catch (Throwable secondary) {
            primary.addSuppressed(secondary);
        }
    }

    private static void completeRead(FileRead read) {
        final FileReadListener listener = read.getListener();
        read.isPending = false;
        try {
            listener.onReadComplete(read);
        } catch (Throwable th) {
            LOG.critical().$("file read listener failed [fd=").$(read.getFd()).$(", offset=").$(read.getOffset()).$(", error=").$(th).I$();
        }
    }

    private static void completeTask(FileTask task) {
        task.settle();
        try {
            task.complete();
        } catch (Throwable th) {
            LOG.critical().$("file task completion failed [error=").$(th).I$();
        }
    }

    private static void executeTask(FileTask task) {
        try {
            task.execute();
        } catch (Throwable th) {
            LOG.critical().$("file task failed [error=").$(th).I$();
        }
    }

    private void executeRead(FileRead read) {
        final long fd = read.getFd();
        final long prefix = read.getResult();
        assert prefix >= 0 && prefix <= read.getLength() : "invalid partial read prefix: " + prefix;
        final long offset = read.getOffset() + prefix;
        final long length = read.getLength() - prefix;
        final long address = read.getAddress() + prefix;
        try {
            final long result = ff.read(fd, address, length, offset);
            if (result < 0) {
                read.setOutcome(-1, ff.errno());
            } else {
                read.setOutcome(prefix + result, 0);
            }
        } catch (Throwable th) {
            read.setOutcome(-1, ff.errno());
            LOG.critical().$("file read failed [fd=").$(fd).$(", offset=").$(offset).$(", error=").$(th).I$();
        }
    }

    private boolean isIdle0() {
        return runningWorkerCount == 0 && readyHead == null && yieldingHead == null;
    }

    /**
     * Appends the queue to the list its work in flight puts it in: the ready queues below the limit, the yielding ones at
     * it.
     */
    private void link(FileReadQueue queue) {
        assert queue.list == FileReadQueue.LIST_NONE;
        if (queue.inFlight < inFlightLimit) {
            queue.list = FileReadQueue.LIST_READY;
            queue.previousQueue = readyTail;
            if (readyTail == null) {
                readyHead = queue;
            } else {
                readyTail.nextQueue = queue;
            }
            readyTail = queue;
        } else {
            queue.list = FileReadQueue.LIST_YIELDING;
            queue.previousQueue = yieldingTail;
            if (yieldingTail == null) {
                yieldingHead = queue;
            } else {
                yieldingTail.nextQueue = queue;
            }
            yieldingTail = queue;
        }
    }

    /**
     * Makes the workers serve {@code queue}, which holds {@code count} newly submitted items, and wakes up to
     * {@code min(count, waitingWorkerCount)} idle workers.
     */
    private void offer(FileReadQueue queue, int count) {
        if (queue.list == FileReadQueue.LIST_NONE) {
            link(queue);
        }
        if (waitingWorkerCount == 0) {
            return;
        }
        if (idleWaiterCount > 0 || count >= waitingWorkerCount) {
            lock.notifyAll();
            return;
        }
        for (int i = 0; i < count; i++) {
            lock.notify();
        }
    }

    /**
     * Counts down the work in flight of {@code queue}, whose worker ran one read or task of it, which moves the queue to
     * the ready ones once it falls below the limit, or takes back a queue its owner released once its last work
     * completed. The pool touches the queue no more for that work: the completion, which runs after it, lets the owner
     * close the queue.
     */
    private void settle(FileReadQueue queue) {
        synchronized (lock) {
            final int inFlight = --queue.inFlight;
            if (inFlight < inFlightLimit && queue.list == FileReadQueue.LIST_YIELDING) {
                unlink(queue);
                link(queue);
            } else if (inFlight == 0 && queue.isReleased) {
                queue.isReleased = false;
                queue.resetForPool();
                spareQueues.add(queue);
            }
        }
    }

    /**
     * Takes the next read or task for {@code worker}, whose completion of the work it took before returned: the first of
     * the first ready queue, or of the first yielding queue when no queue is ready, which then goes to the back of its
     * list when it has more. False once the pool closed and no work waits.
     */
    private boolean take(Worker worker) {
        synchronized (lock) {
            if (worker.isRunning) {
                // the completion of the worker's last work returned
                worker.isRunning = false;
                if (--runningWorkerCount == 0 && idleWaiterCount > 0 && isIdle0()) {
                    lock.notifyAll();
                }
            }
            FileReadQueue queue;
            while ((queue = readyHead != null ? readyHead : yieldingHead) == null) {
                if (!isQueueOpen) {
                    return false;
                }
                waitingWorkerCount++;
                try {
                    lock.wait();
                } catch (InterruptedException ignore) {
                    // only close() stops a worker: a worker that left on an interrupt would strand the queued work
                } finally {
                    waitingWorkerCount--;
                }
            }
            unlink(queue);
            final FileTask task = queue.pollTask();
            worker.queue = queue;
            worker.task = task;
            worker.read = task == null ? queue.pollRead() : null;
            worker.isRunning = true;
            runningWorkerCount++;
            queue.inFlight++;
            if (queue.hasWork()) {
                link(queue);
            }
            return true;
        }
    }

    private void unlink(FileReadQueue queue) {
        final FileReadQueue next = queue.nextQueue;
        final FileReadQueue previous = queue.previousQueue;
        final boolean isReady = queue.list == FileReadQueue.LIST_READY;
        assert isReady || queue.list == FileReadQueue.LIST_YIELDING;
        if (previous != null) {
            previous.nextQueue = next;
        } else if (isReady) {
            readyHead = next;
        } else {
            yieldingHead = next;
        }
        if (next != null) {
            next.previousQueue = previous;
        } else if (isReady) {
            readyTail = previous;
        } else {
            yieldingTail = previous;
        }
        queue.nextQueue = null;
        queue.previousQueue = null;
        queue.list = FileReadQueue.LIST_NONE;
    }

    private void unlinkIfIdle(FileReadQueue queue) {
        if (!queue.hasWork()) {
            unlink(queue);
        }
    }

    @TestOnly
    @FunctionalInterface
    public interface NowaitReader {
        long preadNowait(long fd, long buf, long len, long offset);
    }

    /**
     * A worker thread: it runs one read or task at a time, settles it with its queue, and then runs its completion.
     */
    private final class Worker {
        // whether the worker took work whose completion has not returned yet
        private boolean isRunning;
        private FileReadQueue queue;
        private FileRead read;
        private FileTask task;

        private void run() {
            // as on Worker and TimerShards threads, a carrier identity keeps the CarrierLocal and FiberLocal state that a
            // completion touches in a carrier row rather than in the per-Thread fallback meant for foreign threads
            CarrierIdentity.bind();
            try {
                while (take(this)) {
                    final FileReadQueue queue = this.queue;
                    final FileRead read = this.read;
                    final FileTask task = this.task;
                    this.queue = null;
                    this.read = null;
                    this.task = null;
                    if (task != null) {
                        executeTask(task);
                        settle(queue);
                        completeTask(task);
                    } else {
                        executeRead(read);
                        settle(queue);
                        completeRead(read);
                    }
                }
            } finally {
                CarrierIdentity.unbind();
            }
        }
    }

    static {
        Os.init();
    }
}
