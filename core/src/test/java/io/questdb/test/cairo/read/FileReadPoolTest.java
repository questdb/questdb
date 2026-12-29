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

package io.questdb.test.cairo.read;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.read.FileRead;
import io.questdb.cairo.read.FileReadListener;
import io.questdb.cairo.read.FileReadPool;
import io.questdb.cairo.read.FileReadQueue;
import io.questdb.cairo.read.FileTask;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;
import org.junit.function.ThrowingRunnable;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static io.questdb.test.tools.TestUtils.assertMemoryLeak;

public class FileReadPoolTest extends AbstractTest {
    private static final int EBADF = 9;
    private static final FilesFacade FF = TestFilesFacadeImpl.INSTANCE;
    private static final int FILE_SIZE = 10_007;
    private static final int GUARD = 16;
    private static final int INJECTED_ERRNO = 42;
    private static final int LENGTH = 64;
    private static final byte SENTINEL = (byte) 0xA5;
    private static final int STRIDE = LENGTH + GUARD;
    private static final long TIMEOUT_SECONDS = 30;
    // The rounds of about 256 submits that run before a test of allocations measures one: as the top tier of the JIT
    // (C2, or Graal through JVMCI) compiles the submit path, around its 5_000th call, its compiled methods allocate a few
    // hundred bytes of String on the calling thread in a few rounds, which neither the interpreter nor C1 do. 100 rounds
    // run the path 25_600 times, past both tier 4 thresholds (5_000 calls, 15_000 calls and loops) with room for a
    // compile queue a loaded machine delays.
    private static final int WARM_UP_ROUNDS = 100;
    private static final String WORKER_NAME_PREFIX = "questdb-file-read-";

    @Test
    public void testBadFdReportsErrnoAndReuseClearsIt() throws Exception {
        assertMemoryLeak(() -> {
            try (DataFile file = new DataFile(); NativeBuffer buffer = new NativeBuffer(STRIDE)) {
                for (int workerCount = 0; workerCount < 2; workerCount++) {
                    try (FileReadPool pool = new FileReadPool(FF, workerCount)) {
                        final Recorder failed = new Recorder(new CountDownLatch(1));
                        final FileRead read = new FileRead().of(-1, buffer.address, LENGTH, 0, failed);
                        pool.submit(read);
                        await(failed.done);
                        assertCalledOnce(failed, workerCount);
                        Assert.assertEquals(-1, read.getResult());
                        if (Os.isWindows()) {
                            Assert.assertNotEquals(0, read.getErrno());
                        } else {
                            Assert.assertEquals(EBADF, read.getErrno());
                        }
                        assertUntouched(buffer.address, 0, STRIDE);

                        final Recorder succeeded = new Recorder(new CountDownLatch(1));
                        pool.submit(read.of(file.fd, buffer.address, LENGTH, 100, succeeded));
                        await(succeeded.done);
                        assertCalledOnce(succeeded, workerCount);
                        assertRead(read, file.fd, buffer.address, LENGTH, 100, LENGTH, STRIDE);
                        Assert.assertEquals(1, failed.callCount.get());
                    }
                    Unsafe.setMemory(buffer.address, STRIDE, SENTINEL);
                }
            }
        });
    }

    @Test
    public void testCancelTakesBackOnlyQueuedReads() throws Exception {
        assertMemoryLeak(() -> {
            final BlockingFacade ff = new BlockingFacade(1);
            final int queuedCount = 4;
            try (DataFile file = new DataFile(); NativeBuffer buffer = new NativeBuffer((queuedCount + 1) * STRIDE)) {
                final FileReadPool pool = new FileReadPool(ff, 1);
                try {
                    final ObjList<Recorder> recorders = new ObjList<>();
                    final ObjList<FileRead> reads = new ObjList<>();
                    // the order in which the worker completes the reads
                    final StringBuilder order = new StringBuilder();
                    for (int i = 0; i <= queuedCount; i++) {
                        final int index = i;
                        final Recorder recorder = new Recorder(new CountDownLatch(1), () -> order.append(index));
                        recorders.add(recorder);
                        reads.add(new FileRead().of(file.fd, buffer.address + (long) i * STRIDE, LENGTH, offsetOf(i), recorder));
                    }
                    pool.submit(reads.getQuick(0));
                    await(ff.blockedReads);
                    // the worker executes read 0, reads 1 to 4 wait in the queue
                    for (int i = 1; i <= queuedCount; i++) {
                        pool.submit(reads.getQuick(i));
                    }
                    Assert.assertFalse(pool.cancel(reads.getQuick(0)));
                    // the middle, the head and the tail of the queue
                    Assert.assertTrue(pool.cancel(reads.getQuick(2)));
                    Assert.assertTrue(pool.cancel(reads.getQuick(1)));
                    Assert.assertTrue(pool.cancel(reads.getQuick(4)));
                    Assert.assertFalse(pool.cancel(reads.getQuick(1)));
                    // a read taken back may be submitted again, behind read 3
                    pool.submit(reads.getQuick(1));

                    ff.release.countDown();
                    await(recorders.getQuick(0).done);
                    await(recorders.getQuick(3).done);
                    await(recorders.getQuick(1).done);
                    Assert.assertEquals("031", order.toString());
                    for (int i : new int[]{0, 1, 3}) {
                        assertCalledOnce(recorders.getQuick(i), 1);
                        assertRead(reads.getQuick(i), file.fd, buffer.address + (long) i * STRIDE, LENGTH, offsetOf(i), LENGTH, STRIDE);
                    }
                    for (int i : new int[]{2, 4}) {
                        Assert.assertEquals(0, recorders.getQuick(i).callCount.get());
                        assertUntouched(buffer.address + (long) i * STRIDE, 0, STRIDE);
                    }
                    // a completed read is not queued
                    Assert.assertFalse(pool.cancel(reads.getQuick(3)));
                    // the queue still links the reads it takes after the cancels
                    final Recorder after = new Recorder(new CountDownLatch(1));
                    pool.submit(reads.getQuick(2).of(file.fd, buffer.address + 2 * STRIDE, LENGTH, offsetOf(2), after));
                    await(after.done);
                    assertCalledOnce(after, 1);
                    assertRead(reads.getQuick(2), file.fd, buffer.address + 2 * STRIDE, LENGTH, offsetOf(2), LENGTH, STRIDE);
                } finally {
                    ff.release.countDown();
                    pool.close();
                }
            }
        });
    }

    @Test
    public void testCancelTakesBackWorkFromTheMiddleOfAQueue() throws Exception {
        assertMemoryLeak(() -> {
            final OffsetHolds ff = new OffsetHolds();
            try (DataFile file = new DataFile(); NativeBuffer buffer = new NativeBuffer(8 * STRIDE)) {
                final FileReadPool pool = new FileReadPool(ff, 1);
                try {
                    final StringBuffer order = new StringBuffer();
                    final CountDownLatch done = new CountDownLatch(5);
                    // the one worker holds a read of the pool's own queue while the queues fill
                    final Hold hold = ff.hold(offsetOf(0));
                    final FileRead held = newRead(file, buffer, 0, new Ordered("h", order, done));
                    pool.submit(held);
                    hold.awaitEntered();
                    final FileReadQueue a = pool.acquireQueue();
                    final FileReadQueue b = pool.acquireQueue();
                    final FileReadQueue c = pool.acquireQueue();
                    final ObjList<FileRead> reads = new ObjList<>();
                    for (int i = 0; i < 5; i++) {
                        reads.add(newRead(file, buffer, i + 1, new Ordered("a" + i, order, done)));
                        a.submit(reads.getQuick(i));
                    }
                    final OrderedTask firstTask = new OrderedTask("t0", order, done);
                    final OrderedTask lastTask = new OrderedTask("t1", order, done);
                    a.submit(firstTask);
                    a.submit(lastTask);
                    b.submit(newRead(file, buffer, 6, new Ordered("b0", order, done)));
                    final FileRead cancelledOfC = newRead(file, buffer, 7, new Ordered("c0", order, done));
                    c.submit(cancelledOfC);

                    // the middle, the head and the tail of the reads of a queue, and the last of its tasks
                    Assert.assertTrue(a.cancel(reads.getQuick(2)));
                    Assert.assertTrue(a.cancel(reads.getQuick(0)));
                    Assert.assertTrue(a.cancel(reads.getQuick(4)));
                    Assert.assertTrue(a.cancel(lastTask));
                    Assert.assertFalse(lastTask.isPending());
                    Assert.assertFalse(a.cancel(reads.getQuick(2)));
                    Assert.assertFalse(a.cancel(lastTask));
                    Assert.assertFalse(pool.cancel(held));
                    // a queue whose work the cancels took back leaves the turns
                    Assert.assertTrue(c.cancel(cancelledOfC));
                    Assert.assertTrue(firstTask.isPending());

                    hold.release();
                    await(done);
                    // the queues take turns in the order of their first submits, and a queue runs its tasks first
                    Assert.assertEquals("h t0 b0 a1 a3 ", order.toString());
                    Assert.assertEquals(1, firstTask.executions.get());
                    Assert.assertEquals(0, lastTask.executions.get());
                    Assert.assertFalse(firstTask.isPending());
                    assertRead(reads.getQuick(1), file.fd, buffer.address + 2 * STRIDE, LENGTH, offsetOf(2), LENGTH, STRIDE);
                    assertRead(reads.getQuick(3), file.fd, buffer.address + 4 * STRIDE, LENGTH, offsetOf(4), LENGTH, STRIDE);
                    for (int slot : new int[]{1, 3, 5, 7}) {
                        assertUntouched(buffer.address + (long) slot * STRIDE, 0, STRIDE);
                    }

                    // the reads and the task taken back may be submitted again
                    final CountDownLatch again = new CountDownLatch(2);
                    a.submit(reads.getQuick(2).of(file.fd, buffer.address + 3 * STRIDE, LENGTH, offsetOf(3), new Ordered("a2", order, again)));
                    c.submit(lastTask.of(again));
                    await(again);
                    Assert.assertEquals(1, lastTask.executions.get());
                    assertRead(reads.getQuick(2), file.fd, buffer.address + 3 * STRIDE, LENGTH, offsetOf(3), LENGTH, STRIDE);
                    a.close();
                    b.close();
                    c.close();
                } finally {
                    ff.releaseAll();
                    pool.close();
                }
            }
        });
    }

    @Test
    public void testCancelWithoutWorkersTakesBackNothing() throws Exception {
        assertMemoryLeak(() -> {
            try (DataFile file = new DataFile(); NativeBuffer buffer = new NativeBuffer(STRIDE)) {
                try (FileReadPool pool = new FileReadPool(FF, 0)) {
                    final Recorder recorder = new Recorder(new CountDownLatch(1));
                    final FileRead read = new FileRead().of(file.fd, buffer.address, LENGTH, 300, recorder);
                    pool.submit(read);
                    // the submit executed the read and ran its listener
                    Assert.assertFalse(pool.cancel(read));
                    assertCalledOnce(recorder, 0);
                    assertRead(read, file.fd, buffer.address, LENGTH, 300, LENGTH, STRIDE);
                }
            }
        });
    }

    @Test
    public void testCloseDrainsQueuedReads() throws Exception {
        assertMemoryLeak(() -> {
            final int workerCount = 2;
            final int readCount = workerCount + 4;
            final BlockingFacade ff = new BlockingFacade(workerCount);
            try (DataFile file = new DataFile(); NativeBuffer buffer = new NativeBuffer((readCount + 2) * STRIDE)) {
                final Batch batch = new Batch(file, buffer, readCount);
                final FileReadPool pool = new FileReadPool(ff, workerCount);
                try {
                    batch.submitAll(pool);
                    await(ff.blockedReads);
                    // both workers sit in ff.read() with a read each, the other reads wait in the queue

                    final AtomicInteger callsAtCloseReturn = new AtomicInteger(-1);
                    final Thread closer = new Thread(() -> {
                        pool.close();
                        callsAtCloseReturn.set(batch.countCalls());
                    }, "closer");
                    closer.start();
                    TestUtils.assertEventually(() -> Assert.assertEquals(Thread.State.WAITING, closer.getState()));
                    Assert.assertEquals(0, batch.countCalls());

                    final Recorder duringDrain = new Recorder(new CountDownLatch(1));
                    final long duringDrainAddress = buffer.address + readCount * STRIDE;
                    final FileRead duringDrainRead = new FileRead().of(file.fd, duringDrainAddress, LENGTH, 7, duringDrain);
                    pool.submit(duringDrainRead);
                    assertCalledOnce(duringDrain, 0);
                    assertRead(duringDrainRead, file.fd, duringDrainAddress, LENGTH, 7, LENGTH, STRIDE);
                    Assert.assertEquals(0, batch.countCalls());

                    ff.release.countDown();
                    TestUtils.joinThreads(closer);
                    Assert.assertEquals(readCount, callsAtCloseReturn.get());
                    batch.assertCompleted(workerCount);
                    Assert.assertEquals(workerCount, ff.blockedThreads.size());
                    for (Thread worker : ff.blockedThreads) {
                        Assert.assertFalse(worker.getName(), worker.isAlive());
                    }

                    final Recorder afterClose = new Recorder(new CountDownLatch(1));
                    final long afterCloseAddress = duringDrainAddress + STRIDE;
                    final FileRead afterCloseRead = new FileRead().of(file.fd, afterCloseAddress, LENGTH, 9, afterClose);
                    pool.submit(afterCloseRead);
                    assertCalledOnce(afterClose, 0);
                    assertRead(afterCloseRead, file.fd, afterCloseAddress, LENGTH, 9, LENGTH, STRIDE);

                    pool.close();
                    Assert.assertEquals(workerCount, pool.getWorkerCount());
                } finally {
                    ff.release.countDown();
                    pool.close();
                }
            }
        });
    }

    @Test
    public void testCloseDrainsTheWorkOfEveryQueue() throws Exception {
        assertMemoryLeak(() -> {
            final OffsetHolds ff = new OffsetHolds();
            try (DataFile file = new DataFile(); NativeBuffer buffer = new NativeBuffer(8 * STRIDE)) {
                final FileReadPool pool = new FileReadPool(ff, 2);
                try {
                    final StringBuffer order = new StringBuffer();
                    final CountDownLatch done = new CountDownLatch(6);
                    final FileReadQueue a = pool.acquireQueue();
                    final FileReadQueue b = pool.acquireQueue();
                    // both workers hold a read of a, then the rest of the work of both queues waits
                    final Hold first = ff.hold(offsetOf(0));
                    final Hold second = ff.hold(offsetOf(1));
                    a.submit(newRead(file, buffer, 0, new Ordered("a0", order, done)));
                    a.submit(newRead(file, buffer, 1, new Ordered("a1", order, done)));
                    first.awaitEntered();
                    second.awaitEntered();
                    a.submit(newRead(file, buffer, 2, new Ordered("a2", order, done)));
                    final OrderedTask task = new OrderedTask("t0", order, done);
                    a.submit(task);
                    b.submit(newRead(file, buffer, 3, new Ordered("b0", order, done)));
                    b.submit(newRead(file, buffer, 4, new Ordered("b1", order, done)));

                    final Thread closer = new Thread(pool::close, "closer");
                    closer.start();
                    TestUtils.assertEventually(() -> Assert.assertEquals(Thread.State.WAITING, closer.getState()));
                    Assert.assertEquals(6, done.getCount());
                    // the work of a queue submitted while the pool closes runs on the submitting thread
                    final CountDownLatch inline = new CountDownLatch(2);
                    final OrderedTask duringClose = new OrderedTask("closing", new StringBuffer(), inline);
                    b.submit(duringClose);
                    Assert.assertSame(Thread.currentThread(), duringClose.thread);
                    final FileRead duringCloseRead = newRead(file, buffer, 5, new Ordered("closing", new StringBuffer(), inline));
                    a.submit(duringCloseRead);
                    Assert.assertEquals(0, inline.getCount());
                    assertRead(duringCloseRead, file.fd, buffer.address + 5 * STRIDE, LENGTH, offsetOf(5), LENGTH, STRIDE);

                    ff.releaseAll();
                    TestUtils.joinThreads(closer);
                    Assert.assertEquals(0, done.getCount());
                    Assert.assertEquals(1, task.executions.get());
                    Assert.assertTrue(task.thread.getName(), task.thread.getName().startsWith(WORKER_NAME_PREFIX));
                    for (int slot = 0; slot < 5; slot++) {
                        assertBytes(buffer.address + (long) slot * STRIDE, offsetOf(slot));
                    }
                    a.close();
                    b.close();
                } finally {
                    ff.releaseAll();
                    pool.close();
                }
            }
        });
    }

    @Test
    public void testCloseFromListenerDoesNotWaitForItsOwnWorker() throws Exception {
        assertMemoryLeak(() -> {
            final BlockingFacade ff = new BlockingFacade(1);
            try (DataFile file = new DataFile(); NativeBuffer buffer = new NativeBuffer(2 * STRIDE)) {
                final FileReadPool pool = new FileReadPool(ff, 1);
                try {
                    final AtomicBoolean hasCloseReturned = new AtomicBoolean();
                    final Recorder closing = new Recorder(new CountDownLatch(1), () -> {
                        pool.close();
                        hasCloseReturned.set(true);
                    });
                    final FileRead closingRead = new FileRead().of(file.fd, buffer.address, LENGTH, 0, closing);
                    pool.submit(closingRead);
                    await(ff.blockedReads);

                    final Recorder queued = new Recorder(new CountDownLatch(1));
                    final FileRead queuedRead = new FileRead().of(file.fd, buffer.address + STRIDE, LENGTH, 50, queued);
                    pool.submit(queuedRead);

                    ff.release.countDown();
                    await(closing.done);
                    Assert.assertTrue(hasCloseReturned.get());
                    await(queued.done);
                    final Thread worker = closing.thread;
                    Assert.assertSame(worker, queued.thread);
                    assertCalledOnce(closing, 1);
                    assertCalledOnce(queued, 1);
                    assertRead(closingRead, file.fd, buffer.address, LENGTH, 0, LENGTH, STRIDE);
                    assertRead(queuedRead, file.fd, buffer.address + STRIDE, LENGTH, 50, LENGTH, STRIDE);
                    TestUtils.joinThreads(worker);
                } finally {
                    ff.release.countDown();
                    pool.close();
                }
            }
        });
    }

    @Test
    public void testCloseKeepsDrainingWhenInterrupted() throws Exception {
        assertMemoryLeak(() -> {
            final int readCount = 3;
            final BlockingFacade ff = new BlockingFacade(1);
            try (DataFile file = new DataFile(); NativeBuffer buffer = new NativeBuffer(readCount * STRIDE)) {
                final Batch batch = new Batch(file, buffer, readCount);
                final FileReadPool pool = new FileReadPool(ff, 1);
                try {
                    batch.submitAll(pool);
                    await(ff.blockedReads);

                    final AtomicInteger callsAtCloseReturn = new AtomicInteger(-1);
                    final AtomicBoolean isInterruptedAfterClose = new AtomicBoolean();
                    final Thread closer = new Thread(() -> {
                        Thread.currentThread().interrupt();
                        pool.close();
                        isInterruptedAfterClose.set(Thread.currentThread().isInterrupted());
                        callsAtCloseReturn.set(batch.countCalls());
                    }, "closer");
                    closer.start();
                    // the pending interrupt fails the first join at once, so WAITING means close() joins again
                    TestUtils.assertEventually(() -> Assert.assertEquals(Thread.State.WAITING, closer.getState()));
                    Assert.assertEquals(0, batch.countCalls());

                    ff.release.countDown();
                    TestUtils.joinThreads(closer);
                    Assert.assertEquals(readCount, callsAtCloseReturn.get());
                    Assert.assertTrue(isInterruptedAfterClose.get());
                    batch.assertCompleted(1);
                } finally {
                    ff.release.countDown();
                    pool.close();
                }
            }
        });
    }

    @Test
    public void testConcurrentQueuesShareThreeWorkers() throws Exception {
        assertMemoryLeak(() -> {
            final int threadCount = 4;
            final int readsPerThread = 250;
            final int readCount = threadCount * readsPerThread;
            try (DataFile file = new DataFile(); NativeBuffer buffer = new NativeBuffer((long) readCount * STRIDE)) {
                final ObjList<Recorder> recorders = new ObjList<>();
                final ObjList<FileRead> reads = new ObjList<>();
                for (int i = 0; i < readCount; i++) {
                    final Recorder recorder = new Recorder(new CountDownLatch(1));
                    recorders.add(recorder);
                    reads.add(newRead(file, buffer, i, recorder));
                }
                final ObjList<OrderedTask> tasks = new ObjList<>();
                final CountDownLatch tasksDone = new CountDownLatch(threadCount * readsPerThread / 50);
                for (int i = 0, n = (int) tasksDone.getCount(); i < n; i++) {
                    tasks.add(new OrderedTask("t" + i, new StringBuffer(), tasksDone));
                }
                final ObjList<AtomicBoolean> isCancelled = new ObjList<>();
                for (int i = 0; i < readCount; i++) {
                    isCancelled.add(new AtomicBoolean());
                }
                try (FileReadPool pool = new FileReadPool(FF, 3)) {
                    // each thread submits through a queue of its own, takes back every fifth read it can, and submits a
                    // task after every fiftieth read
                    TestUtils.runConcurrently(threadCount, t -> {
                        final FileReadQueue queue = pool.acquireQueue();
                        for (int i = t * readsPerThread, n = i + readsPerThread; i < n; i++) {
                            queue.submit(reads.getQuick(i));
                            if (i % 5 == 0) {
                                isCancelled.getQuick(i).set(queue.cancel(reads.getQuick(i)));
                            }
                            if (i % 50 == 49) {
                                queue.submit(tasks.getQuick(i / 50));
                            }
                        }
                        for (int i = t * readsPerThread, n = i + readsPerThread; i < n; i++) {
                            if (!isCancelled.getQuick(i).get()) {
                                await(recorders.getQuick(i).done);
                            }
                        }
                        await(tasksDone);
                        queue.close();
                    });
                }
                for (int i = 0; i < readCount; i++) {
                    if (isCancelled.getQuick(i).get()) {
                        Assert.assertEquals(0, recorders.getQuick(i).callCount.get());
                        assertUntouched(buffer.address + (long) i * STRIDE, 0, STRIDE);
                    } else {
                        assertCalledOnce(recorders.getQuick(i), 3);
                        assertRead(reads.getQuick(i), file.fd, buffer.address + (long) i * STRIDE, LENGTH, offsetOf(i), LENGTH, STRIDE);
                    }
                }
                for (int i = 0, n = tasks.size(); i < n; i++) {
                    Assert.assertEquals(1, tasks.getQuick(i).executions.get());
                }
            }
        });
    }

    @Test
    public void testConcurrentSubmittersShareThreeWorkers() throws Exception {
        assertMemoryLeak(() -> {
            final int threadCount = 4;
            final int readsPerThread = 250;
            final int workerCount = 3;
            final int readCount = threadCount * readsPerThread;
            try (DataFile file = new DataFile(); NativeBuffer buffer = new NativeBuffer((long) readCount * STRIDE)) {
                final Batch batch = new Batch(file, buffer, readCount);
                final Set<Thread> workers = new HashSet<>();
                try (FileReadPool pool = new FileReadPool(FF, workerCount)) {
                    Assert.assertEquals(workerCount, pool.getWorkerCount());
                    TestUtils.runConcurrently(threadCount, t -> {
                        for (int i = t * readsPerThread, n = i + readsPerThread; i < n; i++) {
                            pool.submit(batch.reads.getQuick(i));
                        }
                    });
                    await(batch.done);
                    batch.assertCompleted(workerCount);
                    for (int i = 0; i < readCount; i++) {
                        workers.add(batch.recorders.getQuick(i).thread);
                    }
                    Assert.assertTrue(workers.size() <= workerCount);
                }
                for (Thread worker : workers) {
                    Assert.assertFalse(worker.getName(), worker.isAlive());
                }
            }
        });
    }

    @Test
    public void testConstructorRejectsNegativeWorkerCount() {
        final IllegalArgumentException e = Assert.assertThrows(
                IllegalArgumentException.class,
                () -> new FileReadPool(FF, -1)
        );
        Assert.assertEquals("workerCount must be >= 0, got -1", e.getMessage());
    }

    @Test
    public void testIdleOnceTheCompletionOfEveryReadReturned() throws Exception {
        assertMemoryLeak(() -> {
            try (DataFile file = new DataFile(); NativeBuffer buffer = new NativeBuffer(2 * STRIDE)) {
                final FileReadPool pool = new FileReadPool(FF, 1);
                final CountDownLatch release = new CountDownLatch(1);
                try {
                    Assert.assertTrue(pool.isIdle());
                    // the completion of the first read holds its worker, after the read executed and settled with its
                    // queue: what a completion releases, as the last read of a released window does, is not released yet
                    final CountDownLatch completing = new CountDownLatch(1);
                    final Recorder first = new Recorder(new CountDownLatch(1), () -> {
                        completing.countDown();
                        await(release);
                    });
                    pool.submit(newRead(file, buffer, 0, first));
                    await(completing);
                    Assert.assertFalse(pool.isIdle());
                    Assert.assertFalse(pool.awaitIdle(0));
                    // a read queued behind it keeps the pool busy too
                    final Recorder second = new Recorder(new CountDownLatch(1));
                    pool.submit(newRead(file, buffer, 1, second));
                    Assert.assertFalse(pool.isIdle());
                    release.countDown();
                    Assert.assertTrue(pool.awaitIdle(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS)));
                    Assert.assertEquals(0, first.done.getCount());
                    Assert.assertEquals(0, second.done.getCount());
                    Assert.assertTrue(pool.isIdle());
                } finally {
                    release.countDown();
                    pool.close();
                }
                Assert.assertTrue(pool.isIdle());
            }
        });
    }

    @Test
    public void testIdleOnceTheCompletionOfEveryTaskReturned() throws Exception {
        assertMemoryLeak(() -> {
            final FileReadPool pool = new FileReadPool(FF, 2);
            final CountDownLatch release = new CountDownLatch(1);
            try {
                final CountDownLatch completing = new CountDownLatch(1);
                final FileTask task = new FileTask() {
                    @Override
                    protected void complete() {
                        completing.countDown();
                        await(release);
                    }

                    @Override
                    protected void execute() {
                    }
                };
                final FileReadQueue queue = pool.acquireQueue();
                queue.submit(task);
                // the task settled before its completion runs, as the open of a partition the scan let go of does before
                // it closes the files it opened
                await(completing);
                Assert.assertFalse(task.isPending());
                Assert.assertFalse(pool.isIdle());
                Assert.assertFalse(pool.awaitIdle(0));
                release.countDown();
                Assert.assertTrue(pool.awaitIdle(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS)));
                queue.close();
            } finally {
                release.countDown();
                pool.close();
            }
        });
    }

    @Test
    public void testIdleWithoutWorkers() throws Exception {
        assertMemoryLeak(() -> {
            try (DataFile file = new DataFile(); NativeBuffer buffer = new NativeBuffer(STRIDE); FileReadPool pool = new FileReadPool(FF, 0)) {
                // the read and its completion run on the submitting thread before the submit returns
                final Recorder recorder = new Recorder(new CountDownLatch(1));
                pool.submit(newRead(file, buffer, 0, recorder));
                Assert.assertEquals(0, recorder.done.getCount());
                Assert.assertTrue(pool.isIdle());
                Assert.assertTrue(pool.awaitIdle(0));
            }
        });
    }

    @Test
    public void testIdleWorkersWaitWithoutSpinning() throws Exception {
        assertMemoryLeak(() -> {
            final int workerCount = 2;
            final BlockingFacade ff = new BlockingFacade(workerCount);
            try (DataFile file = new DataFile(); NativeBuffer buffer = new NativeBuffer(workerCount * STRIDE)) {
                final Batch batch = new Batch(file, buffer, workerCount);
                final FileReadPool pool = new FileReadPool(ff, workerCount);
                try {
                    batch.submitAll(pool);
                    await(ff.blockedReads);
                    final Set<String> names = new HashSet<>();
                    for (Thread worker : ff.blockedThreads) {
                        Assert.assertTrue(worker.getName(), worker.isDaemon());
                        names.add(worker.getName());
                    }
                    Assert.assertEquals(Set.of(WORKER_NAME_PREFIX + 0, WORKER_NAME_PREFIX + 1), names);

                    ff.release.countDown();
                    await(batch.done);
                    batch.assertCompleted(workerCount);
                    // a spinning worker stays RUNNABLE, one that polls with a timeout shows TIMED_WAITING
                    for (Thread worker : ff.blockedThreads) {
                        TestUtils.assertEventually(() -> Assert.assertEquals(Thread.State.WAITING, worker.getState()));
                    }
                } finally {
                    ff.release.countDown();
                    pool.close();
                }
                for (Thread worker : ff.blockedThreads) {
                    Assert.assertFalse(worker.getName(), worker.isAlive());
                }
            }
        });
    }

    @Test
    public void testInterruptedIdleWorkerKeepsServing() throws Exception {
        assertMemoryLeak(() -> {
            try (
                    DataFile file = new DataFile();
                    NativeBuffer buffer = new NativeBuffer(2 * STRIDE);
                    FileReadPool pool = new FileReadPool(FF, 1)
            ) {
                final Recorder first = new Recorder(new CountDownLatch(1));
                pool.submit(new FileRead().of(file.fd, buffer.address, LENGTH, 0, first));
                await(first.done);
                final Thread worker = first.thread;
                TestUtils.assertEventually(() -> Assert.assertEquals(Thread.State.WAITING, worker.getState()));

                worker.interrupt();
                // only an InterruptedException thrown out of the idle wait clears the flag
                TestUtils.assertEventually(() -> {
                    Assert.assertFalse(worker.isInterrupted());
                    Assert.assertEquals(Thread.State.WAITING, worker.getState());
                });

                final Recorder second = new Recorder(new CountDownLatch(1));
                final FileRead secondRead = new FileRead().of(file.fd, buffer.address + STRIDE, LENGTH, 300, second);
                pool.submit(secondRead);
                await(second.done);
                assertCalledOnce(second, 1);
                Assert.assertSame(worker, second.thread);
                Assert.assertFalse(second.isInterrupted);
                assertRead(secondRead, file.fd, buffer.address + STRIDE, LENGTH, 300, LENGTH, STRIDE);

                pool.close();
                Assert.assertFalse(worker.isAlive());
            }
        });
    }

    @Test
    public void testOfRequiresListener() {
        assertAssertionFails("file read has no listener", () -> new FileRead().of(1, 0, 0, 0, null));
    }

    @Test
    public void testQueueAtHalfTheWorkersYieldsToTheOthers() throws Exception {
        assertMemoryLeak(() -> {
            final OffsetHolds ff = new OffsetHolds();
            try (DataFile file = new DataFile(); NativeBuffer buffer = new NativeBuffer(4 * STRIDE)) {
                final FileReadPool pool = new FileReadPool(ff, 2);
                try {
                    final StringBuffer order = new StringBuffer();
                    final CountDownLatch done = new CountDownLatch(3);
                    final CountDownLatch heldDone = new CountDownLatch(1);
                    final FileReadQueue large = pool.acquireQueue();
                    final FileReadQueue small = pool.acquireQueue();
                    // one worker holds a read of the pool's own queue, the other a read of the large queue
                    final Hold other = ff.hold(offsetOf(0));
                    pool.submit(newRead(file, buffer, 0, new Ordered("h", order, done)));
                    other.awaitEntered();
                    final Hold held = ff.hold(offsetOf(1));
                    large.submit(newRead(file, buffer, 1, new Ordered("l0", order, heldDone)));
                    held.awaitEntered();
                    // the large queue, which runs a read on half the workers, submits before the small one
                    large.submit(newRead(file, buffer, 2, new Ordered("l1", order, done)));
                    small.submit(newRead(file, buffer, 3, new Ordered("s0", order, done)));

                    other.release();
                    await(done);
                    Assert.assertEquals("h s0 l1 ", order.toString());
                    held.release();
                    await(heldDone);
                    Assert.assertEquals("h s0 l1 l0 ", order.toString());
                    for (int slot = 0; slot < 4; slot++) {
                        assertBytes(buffer.address + (long) slot * STRIDE, offsetOf(slot));
                    }
                    large.close();
                    small.close();
                } finally {
                    ff.releaseAll();
                    pool.close();
                }
            }
        });
    }

    @Test
    public void testQueuesTakeTurnsOneReadAtATime() throws Exception {
        assertMemoryLeak(() -> {
            final OffsetHolds ff = new OffsetHolds();
            try (DataFile file = new DataFile(); NativeBuffer buffer = new NativeBuffer(7 * STRIDE)) {
                final FileReadPool pool = new FileReadPool(ff, 1);
                try {
                    final StringBuffer order = new StringBuffer();
                    final CountDownLatch done = new CountDownLatch(7);
                    final Hold hold = ff.hold(offsetOf(0));
                    pool.submit(newRead(file, buffer, 0, new Ordered("h", order, done)));
                    hold.awaitEntered();
                    final FileReadQueue a = pool.acquireQueue();
                    final FileReadQueue b = pool.acquireQueue();
                    final FileReadQueue c = pool.acquireQueue();
                    a.submit(newRead(file, buffer, 1, new Ordered("a0", order, done)));
                    a.submit(newRead(file, buffer, 2, new Ordered("a1", order, done)));
                    a.submit(newRead(file, buffer, 3, new Ordered("a2", order, done)));
                    b.submit(newRead(file, buffer, 4, new Ordered("b0", order, done)));
                    b.submit(newRead(file, buffer, 5, new Ordered("b1", order, done)));
                    c.submit(newRead(file, buffer, 6, new Ordered("c0", order, done)));

                    hold.release();
                    await(done);
                    Assert.assertEquals("h a0 b0 c0 a1 b1 a2 ", order.toString());
                    for (int slot = 0; slot < 7; slot++) {
                        assertBytes(buffer.address + (long) slot * STRIDE, offsetOf(slot));
                    }
                    a.close();
                    b.close();
                    c.close();
                } finally {
                    ff.releaseAll();
                    pool.close();
                }
            }
        });
    }

    @Test
    public void testReadCrossingEofReturnsShortCount() throws Exception {
        final long[][] ranges = {
                {FILE_SIZE - 10, 100, 10},
                {FILE_SIZE - 1, 2, 1},
                {FILE_SIZE, 8, 0},
                {FILE_SIZE + 1_000, 8, 0},
                {0, FILE_SIZE + 5_000, FILE_SIZE},
        };
        assertMemoryLeak(() -> {
            try (DataFile file = new DataFile()) {
                for (int workerCount = 0; workerCount < 3; workerCount++) {
                    assertReadsAt(file, workerCount, ranges);
                }
            }
        });
    }

    @Test
    public void testReadOfASmallQueryRunsBeforeTheBacklogOfALargeOne() throws Exception {
        assertMemoryLeak(() -> {
            final OffsetHolds ff = new OffsetHolds();
            final int backlog = 6;
            try (DataFile file = new DataFile(); NativeBuffer buffer = new NativeBuffer((backlog + 1) * STRIDE)) {
                final FileReadPool pool = new FileReadPool(ff, 1);
                try {
                    final StringBuffer order = new StringBuffer();
                    final CountDownLatch done = new CountDownLatch(backlog + 1);
                    final FileReadQueue large = pool.acquireQueue();
                    final FileReadQueue small = pool.acquireQueue();
                    // the worker runs the first read of the large query, whose other reads wait
                    final Hold hold = ff.hold(offsetOf(0));
                    for (int i = 0; i < backlog; i++) {
                        large.submit(newRead(file, buffer, i, new Ordered("l" + i, order, done)));
                    }
                    hold.awaitEntered();
                    small.submit(newRead(file, buffer, backlog, new Ordered("s0", order, done)));

                    hold.release();
                    await(done);
                    Assert.assertEquals("l0 s0 l1 l2 l3 l4 l5 ", order.toString());
                    for (int slot = 0; slot <= backlog; slot++) {
                        assertBytes(buffer.address + (long) slot * STRIDE, offsetOf(slot));
                    }
                    large.close();
                    small.close();
                } finally {
                    ff.releaseAll();
                    pool.close();
                }
            }
        });
    }

    @Test
    public void testReadsAtSeveralOffsets() throws Exception {
        final long[][] ranges = {
                {0, 1, 1},
                {1, 100, 100},
                {500, 0, 0},
                {4_095, 2, 2},
                {4_096, 4_096, 4_096},
                {FILE_SIZE - 1, 1, 1},
                {0, FILE_SIZE, FILE_SIZE},
        };
        assertMemoryLeak(() -> {
            try (DataFile file = new DataFile()) {
                for (int workerCount = 0; workerCount < 3; workerCount++) {
                    assertReadsAt(file, workerCount, ranges);
                }
            }
        });
    }

    @Test
    public void testReleaseOfAQueueWithWorkInFlightReturnsItAsTheWorkCompletes() throws Exception {
        assertMemoryLeak(() -> {
            final OffsetHolds ff = new OffsetHolds();
            try (DataFile file = new DataFile(); NativeBuffer buffer = new NativeBuffer(2 * STRIDE)) {
                final FileReadPool pool = new FileReadPool(ff, 1);
                try {
                    final CountDownLatch done = new CountDownLatch(1);
                    final StringBuffer order = new StringBuffer();
                    final FileReadQueue queue = pool.acquireQueue();
                    final Hold hold = ff.hold(offsetOf(0));
                    final FileRead inFlight = newRead(file, buffer, 0, new Ordered("q0", order, done));
                    queue.submit(inFlight);
                    hold.awaitEntered();
                    // a queue with a read and a task queued behind the read in flight
                    final FileRead queued = newRead(file, buffer, 1, new Ordered("q1", order, done));
                    queue.submit(queued);
                    final OrderedTask task = new OrderedTask("t0", order, done);
                    queue.submit(task);
                    assertAssertionFails("file task resubmitted before it completed", () -> queue.submit(task));
                    assertAssertionFails("file read queue released while it has work", queue::close);
                    Assert.assertTrue(queue.cancel(queued));
                    Assert.assertTrue(queue.cancel(task));
                    // the owner lets go of the queue while the read runs, which keeps the queue from the next owner
                    queue.close();
                    assertAssertionFails("file read queue released twice", queue::close);
                    final FileReadQueue other = pool.acquireQueue();
                    Assert.assertNotSame(queue, other);
                    other.close();
                    hold.release();
                    await(done);
                    Assert.assertEquals("q0 ", order.toString());
                    assertRead(inFlight, file.fd, buffer.address, LENGTH, offsetOf(0), LENGTH, STRIDE);
                    // the pool took the queue back as the read completed, before its listener ran
                    Assert.assertSame(queue, pool.acquireQueue());
                    Assert.assertSame(other, pool.acquireQueue());
                    queue.close();
                    other.close();
                } finally {
                    ff.releaseAll();
                    pool.close();
                }
            }
        });
    }

    @Test
    public void testResubmitBeforeListenerRunsFailsAssertion() throws Exception {
        assertMemoryLeak(() -> {
            final BlockingFacade ff = new BlockingFacade(1);
            try (DataFile file = new DataFile(); NativeBuffer buffer = new NativeBuffer(2 * STRIDE)) {
                final Batch batch = new Batch(file, buffer, 2);
                final FileReadPool pool = new FileReadPool(ff, 1);
                try {
                    batch.submitAll(pool);
                    await(ff.blockedReads);
                    final FileRead executing = batch.reads.getQuick(0);
                    final FileRead queued = batch.reads.getQuick(1);

                    assertAssertionFails("file read resubmitted before its listener ran", () -> pool.submit(executing));
                    assertAssertionFails("file read resubmitted before its listener ran", () -> pool.submit(queued));
                    assertAssertionFails(
                            "file read is still pending",
                            () -> queued.of(file.fd, buffer.address, 1, 0, batch.recorders.getQuick(0))
                    );

                    ff.release.countDown();
                    await(batch.done);
                    batch.assertCompleted(1);
                } finally {
                    ff.release.countDown();
                    pool.close();
                }
            }
        });
    }

    @Test
    public void testSubmitAllocatesNothing() throws Exception {
        assertMemoryLeak(() -> {
            final int readCount = 256;
            try (
                    TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope();
                    DataFile file = new DataFile();
                    NativeBuffer buffer = new NativeBuffer((long) readCount * STRIDE)
            ) {
                final com.sun.management.ThreadMXBean bean = scope.getBean();
                final CountingListener listener = new CountingListener();
                final ObjList<FileRead> reads = new ObjList<>();
                for (int i = 0; i < readCount; i++) {
                    reads.add(new FileRead().of(file.fd, buffer.address + (long) i * STRIDE, LENGTH, offsetOf(i), listener));
                }
                for (int workerCount = 0; workerCount < 3; workerCount += 2) {
                    try (FileReadPool pool = new FileReadPool(FF, workerCount)) {
                        for (int round = 0; round < WARM_UP_ROUNDS + 6; round++) {
                            listener.done = new CountDownLatch(readCount);
                            final long allocatedBefore = bean.getCurrentThreadAllocatedBytes();
                            for (int i = 0; i < readCount; i++) {
                                pool.submit(reads.getQuick(i));
                            }
                            final long allocatedBytes = bean.getCurrentThreadAllocatedBytes() - allocatedBefore;
                            await(listener.done);
                            if (round >= WARM_UP_ROUNDS) {
                                Assert.assertEquals("workerCount=" + workerCount + ", round=" + round, 0, allocatedBytes);
                            }
                        }
                        for (int i = 0; i < readCount; i++) {
                            assertRead(reads.getQuick(i), file.fd, buffer.address + (long) i * STRIDE, LENGTH, offsetOf(i), LENGTH, STRIDE);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testSubmitsToQueuesAllocateNothing() throws Exception {
        assertMemoryLeak(() -> {
            final int queueCount = 3;
            final int readCount = 255;
            try (
                    TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope();
                    DataFile file = new DataFile();
                    NativeBuffer buffer = new NativeBuffer((long) readCount * STRIDE)
            ) {
                final com.sun.management.ThreadMXBean bean = scope.getBean();
                final CountingListener listener = new CountingListener();
                final ObjList<FileRead> reads = new ObjList<>();
                for (int i = 0; i < readCount; i++) {
                    reads.add(new FileRead().of(file.fd, buffer.address + (long) i * STRIDE, LENGTH, offsetOf(i), listener));
                }
                final ObjList<CountingTask> tasks = new ObjList<>();
                for (int i = 0; i < queueCount; i++) {
                    tasks.add(new CountingTask());
                }
                final ObjList<FileReadQueue> queues = new ObjList<>(queueCount);
                for (int workerCount = 0; workerCount < 3; workerCount += 2) {
                    try (FileReadPool pool = new FileReadPool(FF, workerCount)) {
                        // the first round also builds the queues the pool hands out again
                        for (int round = 0; round < WARM_UP_ROUNDS + 6; round++) {
                            final CountDownLatch done = new CountDownLatch(readCount + queueCount);
                            listener.done = done;
                            for (int i = 0; i < queueCount; i++) {
                                tasks.getQuick(i).done = done;
                            }
                            final long allocatedBefore = bean.getCurrentThreadAllocatedBytes();
                            for (int i = 0; i < queueCount; i++) {
                                queues.add(pool.acquireQueue());
                            }
                            for (int i = 0; i < readCount; i++) {
                                queues.getQuick(i % queueCount).submit(reads.getQuick(i));
                            }
                            for (int i = 0; i < queueCount; i++) {
                                queues.getQuick(i).submit(tasks.getQuick(i));
                            }
                            final long allocatedBytes = bean.getCurrentThreadAllocatedBytes() - allocatedBefore;
                            await(done);
                            // the pool counts each read and task out of its queue before it completes it
                            final long closeBefore = bean.getCurrentThreadAllocatedBytes();
                            for (int i = 0; i < queueCount; i++) {
                                queues.getQuick(i).close();
                            }
                            final long closeBytes = bean.getCurrentThreadAllocatedBytes() - closeBefore;
                            queues.clear();
                            if (round >= WARM_UP_ROUNDS) {
                                Assert.assertEquals("submits, workerCount=" + workerCount + ", round=" + round, 0, allocatedBytes);
                                Assert.assertEquals("closes, workerCount=" + workerCount + ", round=" + round, 0, closeBytes);
                            }
                        }
                        for (int i = 0; i < readCount; i++) {
                            assertRead(reads.getQuick(i), file.fd, buffer.address + (long) i * STRIDE, LENGTH, offsetOf(i), LENGTH, STRIDE);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testTaskRunsOnTheSubmittingThreadWithoutWorkers() throws Exception {
        assertMemoryLeak(() -> {
            for (int workerCount = 0; workerCount < 2; workerCount++) {
                final FileReadPool pool = new FileReadPool(FF, workerCount);
                // a pool with workers runs the work submitted after its close on the submitting thread
                if (workerCount > 0) {
                    pool.close();
                }
                final StringBuffer order = new StringBuffer();
                final CountDownLatch done = new CountDownLatch(1);
                final OrderedTask task = new OrderedTask("t0", order, done);
                final FileReadQueue queue = pool.acquireQueue();
                queue.submit(task);
                Assert.assertEquals(0, done.getCount());
                Assert.assertSame(Thread.currentThread(), task.thread);
                Assert.assertFalse(task.isPending());
                Assert.assertFalse(queue.cancel(task));
                Assert.assertEquals("t0 ", order.toString());
                queue.close();
                pool.close();
            }
        });
    }

    @Test
    public void testThrowingListenerDoesNotStopLaterReads() throws Exception {
        assertMemoryLeak(() -> {
            try (DataFile file = new DataFile(); NativeBuffer buffer = new NativeBuffer(2 * STRIDE)) {
                for (int workerCount = 0; workerCount < 2; workerCount++) {
                    try (FileReadPool pool = new FileReadPool(FF, workerCount)) {
                        final Recorder throwing = new Recorder(new CountDownLatch(1), () -> {
                            throw new IllegalStateException("injected listener failure");
                        });
                        final FileRead throwingRead = new FileRead().of(file.fd, buffer.address, LENGTH, 11, throwing);
                        final Recorder later = new Recorder(new CountDownLatch(1));
                        final FileRead laterRead = new FileRead().of(file.fd, buffer.address + STRIDE, LENGTH, 222, later);
                        pool.submit(throwingRead);
                        pool.submit(laterRead);
                        await(later.done);
                        assertCalledOnce(throwing, workerCount);
                        assertCalledOnce(later, workerCount);
                        Assert.assertSame(throwing.thread, later.thread);
                        Assert.assertEquals(1, throwing.done.getCount());
                        assertRead(throwingRead, file.fd, buffer.address, LENGTH, 11, LENGTH, STRIDE);
                        assertRead(laterRead, file.fd, buffer.address + STRIDE, LENGTH, 222, LENGTH, STRIDE);
                    }
                    Unsafe.setMemory(buffer.address, 2 * STRIDE, SENTINEL);
                }
            }
        });
    }

    @Test
    public void testThrowingReadReportsFailure() throws Exception {
        final long failingOffset = 13;
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public int errno() {
                return INJECTED_ERRNO;
            }

            @Override
            public long read(long fd, long buf, long len, long offset) {
                if (offset == failingOffset) {
                    throw CairoException.critical(INJECTED_ERRNO).put("injected read failure");
                }
                return super.read(fd, buf, len, offset);
            }
        };
        assertMemoryLeak(() -> {
            try (DataFile file = new DataFile(); NativeBuffer buffer = new NativeBuffer(2 * STRIDE)) {
                for (int workerCount = 0; workerCount < 2; workerCount++) {
                    try (FileReadPool pool = new FileReadPool(ff, workerCount)) {
                        final Recorder failed = new Recorder(new CountDownLatch(1));
                        final FileRead failedRead = new FileRead().of(file.fd, buffer.address, LENGTH, failingOffset, failed);
                        final Recorder later = new Recorder(new CountDownLatch(1));
                        final FileRead laterRead = new FileRead().of(file.fd, buffer.address + STRIDE, LENGTH, 0, later);
                        pool.submit(failedRead);
                        pool.submit(laterRead);
                        await(failed.done);
                        await(later.done);
                        assertCalledOnce(failed, workerCount);
                        assertCalledOnce(later, workerCount);
                        Assert.assertSame(failed.thread, later.thread);
                        Assert.assertEquals(-1, failedRead.getResult());
                        Assert.assertEquals(INJECTED_ERRNO, failedRead.getErrno());
                        assertUntouched(buffer.address, 0, STRIDE);
                        assertRead(laterRead, file.fd, buffer.address + STRIDE, LENGTH, 0, LENGTH, STRIDE);
                    }
                    Unsafe.setMemory(buffer.address, 2 * STRIDE, SENTINEL);
                }
            }
        });
    }

    @Test
    public void testThrowingTaskDoesNotStopLaterWork() throws Exception {
        assertMemoryLeak(() -> {
            try (DataFile file = new DataFile(); NativeBuffer buffer = new NativeBuffer(STRIDE)) {
                for (int workerCount = 0; workerCount < 2; workerCount++) {
                    try (FileReadPool pool = new FileReadPool(FF, workerCount)) {
                        final StringBuffer order = new StringBuffer();
                        final CountDownLatch done = new CountDownLatch(2);
                        final FileReadQueue queue = pool.acquireQueue();
                        final OrderedTask failing = new OrderedTask("failing", order, done, () -> {
                            throw new IllegalStateException("injected task failure");
                        });
                        final FileTask failingCompletion = new FileTask() {
                            @Override
                            protected void complete() {
                                throw new IllegalStateException("injected completion failure");
                            }

                            @Override
                            protected void execute() {
                            }
                        };
                        final Recorder later = new Recorder(new CountDownLatch(1));
                        final FileRead laterRead = newRead(file, buffer, 0, later);
                        queue.submit(failing);
                        queue.submit(failingCompletion);
                        queue.submit(laterRead);
                        queue.submit(new OrderedTask("later", order, done));
                        await(later.done);
                        await(done);
                        // the failing execution ran no further, and its task completed all the same
                        Assert.assertEquals("failing later ", order.toString());
                        Assert.assertEquals(0, failing.executions.get());
                        Assert.assertFalse(failing.isPending());
                        Assert.assertFalse(failingCompletion.isPending());
                        assertCalledOnce(later, workerCount);
                        assertRead(laterRead, file.fd, buffer.address, LENGTH, offsetOf(0), LENGTH, STRIDE);
                        queue.close();
                    }
                    Unsafe.setMemory(buffer.address, STRIDE, SENTINEL);
                }
            }
        });
    }

    @Test
    public void testNowaitEagainTriggersColdBackoffAndRecoversAfterBackoffWindow() throws Exception {
        assertMemoryLeak(() -> {
            try (DataFile file = new DataFile(); NativeBuffer buffer = new NativeBuffer(2 * STRIDE)) {
                try (FileReadPool pool = new FileReadPool(FF, 2)) {
                    final AtomicInteger nowaitCalls = new AtomicInteger();
                    final AtomicBoolean returnEagain = new AtomicBoolean(true);
                    pool.setNowaitReaderForTesting((fd, buf, len, offset) -> {
                        nowaitCalls.incrementAndGet();
                        if (returnEagain.get()) {
                            return FileReadPool.NOWAIT_EAGAIN;
                        }
                        return FF.read(fd, buf, len, offset);
                    });
                    final FileReadQueue queue = pool.acquireQueue();
                    try {
                        queue.setTryNonBlocking(true);
                        Assert.assertTrue(queue.isWarmNonBlocking());

                        // First submit hits NOWAIT_EAGAIN: flips isWarmNonBlocking() to false and queues async read.
                        final long locksBefore = pool.getSubmitLockCount();
                        final Recorder first = new Recorder(new CountDownLatch(1));
                        final FileRead read = new FileRead().of(file.fd, buffer.address, LENGTH, offsetOf(0), first);
                        queue.submit(read);
                        await(first.done);
                        assertCalledOnce(first, 2);
                        assertRead(read, file.fd, buffer.address, LENGTH, offsetOf(0), LENGTH, STRIDE);
                        Assert.assertEquals(1, nowaitCalls.get());
                        Assert.assertEquals(locksBefore + 1, pool.getSubmitLockCount());
                        Assert.assertFalse("NOWAIT_EAGAIN must mark queue cold", queue.isWarmNonBlocking());

                        // Next 64 submissions must bypass preadNowait completely (0 wasted syscalls during backoff).
                        for (int i = 0; i < 64; i++) {
                            Unsafe.setMemory(buffer.address, STRIDE, SENTINEL);
                            final Recorder rec = new Recorder(new CountDownLatch(1));
                            queue.submit(read.of(file.fd, buffer.address, LENGTH, offsetOf(i + 1), rec));
                            await(rec.done);
                            assertCalledOnce(rec, 2);
                            assertRead(read, file.fd, buffer.address, LENGTH, offsetOf(i + 1), LENGTH, STRIDE);
                        }
                        Assert.assertEquals("backoff window must skip preadNowait for 64 reads", 1, nowaitCalls.get());
                        Assert.assertTrue("backoff must expire after 64 reads", queue.isWarmNonBlocking());

                        // 65th submission probes preadNowait again; when warm, completes inline with 0 submit locks.
                        returnEagain.set(false);
                        Unsafe.setMemory(buffer.address, STRIDE, SENTINEL);
                        final long locksBeforeWarm = pool.getSubmitLockCount();
                        final Recorder warm = new Recorder(new CountDownLatch(1));
                        queue.submit(read.of(file.fd, buffer.address, LENGTH, offsetOf(70), warm));
                        Assert.assertEquals(0, warm.done.getCount());
                        Assert.assertSame(Thread.currentThread(), warm.thread);
                        assertRead(read, file.fd, buffer.address, LENGTH, offsetOf(70), LENGTH, STRIDE);
                        Assert.assertEquals(2, nowaitCalls.get());
                        Assert.assertEquals(locksBeforeWarm, pool.getSubmitLockCount());
                        Assert.assertTrue(queue.isWarmNonBlocking());
                    } finally {
                        queue.close();
                        pool.setNowaitReaderForTesting(null);
                    }
                }
            }
        });
    }

    @Test
    public void testNowaitMultiChunkPartialHitCompletesInline() throws Exception {
        assertMemoryLeak(() -> {
            try (DataFile file = new DataFile(); NativeBuffer buffer = new NativeBuffer(STRIDE)) {
                try (FileReadPool pool = new FileReadPool(FF, 2)) {
                    final AtomicInteger nowaitCalls = new AtomicInteger();
                    pool.setNowaitReaderForTesting((fd, buf, len, offset) -> {
                        nowaitCalls.incrementAndGet();
                        // Simulate multi-folio kernel return delivering 16 bytes per non-blocking call.
                        final long chunk = Math.min(16L, len);
                        return FF.read(fd, buf, chunk, offset);
                    });
                    final FileReadQueue queue = pool.acquireQueue();
                    try {
                        queue.setTryNonBlocking(true);
                        final long locksBefore = pool.getSubmitLockCount();
                        final Recorder rec = new Recorder(new CountDownLatch(1));
                        final FileRead read = new FileRead().of(file.fd, buffer.address, LENGTH, offsetOf(3), rec);
                        queue.submit(read);
                        Assert.assertEquals("multi-chunk warm hit must complete inline", 0, rec.done.getCount());
                        Assert.assertSame(Thread.currentThread(), rec.thread);
                        assertRead(read, file.fd, buffer.address, LENGTH, offsetOf(3), LENGTH, STRIDE);
                        Assert.assertEquals(LENGTH / 16, nowaitCalls.get());
                        Assert.assertEquals(locksBefore, pool.getSubmitLockCount());
                        Assert.assertTrue("multi-chunk warm hit must keep queue warm", queue.isWarmNonBlocking());
                    } finally {
                        queue.close();
                        pool.setNowaitReaderForTesting(null);
                    }
                }
            }
        });
    }

    @Test
    public void testNowaitPartialHitThenEagainTriggersColdBackoff() throws Exception {
        assertMemoryLeak(() -> {
            try (DataFile file = new DataFile(); NativeBuffer buffer = new NativeBuffer(STRIDE)) {
                try (FileReadPool pool = new FileReadPool(FF, 2)) {
                    final AtomicInteger nowaitCalls = new AtomicInteger();
                    final long firstOffset = offsetOf(2);
                    pool.setNowaitReaderForTesting((fd, buf, len, offset) -> {
                        nowaitCalls.incrementAndGet();
                        if (offset == firstOffset) {
                            // Prefix of 16 bytes resident in page cache.
                            return FF.read(fd, buf, 16L, offset);
                        }
                        // Tail page is cold -> Linux IOCB_NOWAIT returns EAGAIN on re-probe.
                        return FileReadPool.NOWAIT_EAGAIN;
                    });
                    final FileReadQueue queue = pool.acquireQueue();
                    try {
                        queue.setTryNonBlocking(true);
                        final long locksBefore = pool.getSubmitLockCount();
                        final Recorder rec = new Recorder(new CountDownLatch(1));
                        final FileRead read = new FileRead().of(file.fd, buffer.address, LENGTH, firstOffset, rec);
                        queue.submit(read);
                        await(rec.done);
                        assertCalledOnce(rec, 2);
                        assertRead(read, file.fd, buffer.address, LENGTH, firstOffset, LENGTH, STRIDE);
                        Assert.assertEquals("must probe prefix then re-probe tail", 2, nowaitCalls.get());
                        Assert.assertEquals(locksBefore + 1, pool.getSubmitLockCount());
                        Assert.assertFalse("partial hit followed by EAGAIN must mark queue cold", queue.isWarmNonBlocking());

                        // Backoff suppresses preadNowait for the next 64 reads.
                        for (int i = 0; i < 64; i++) {
                            Unsafe.setMemory(buffer.address, STRIDE, SENTINEL);
                            final Recorder r = new Recorder(new CountDownLatch(1));
                            queue.submit(read.of(file.fd, buffer.address, LENGTH, offsetOf(i + 5), r));
                            await(r.done);
                            assertCalledOnce(r, 2);
                            assertRead(read, file.fd, buffer.address, LENGTH, offsetOf(i + 5), LENGTH, STRIDE);
                        }
                        Assert.assertEquals(2, nowaitCalls.get());
                        Assert.assertTrue(queue.isWarmNonBlocking());
                    } finally {
                        queue.close();
                        pool.setNowaitReaderForTesting(null);
                    }
                }
            }
        });
    }

    @Test
    public void testNowaitShortEofReadDoesNotTriggerColdBackoff() throws Exception {
        assertMemoryLeak(() -> {
            try (DataFile file = new DataFile(); NativeBuffer buffer = new NativeBuffer(STRIDE)) {
                try (FileReadPool pool = new FileReadPool(FF, 2)) {
                    final AtomicInteger nowaitCalls = new AtomicInteger();
                    final long eofOffset = FILE_SIZE - LENGTH + 4;
                    pool.setNowaitReaderForTesting((fd, buf, len, offset) -> {
                        nowaitCalls.incrementAndGet();
                        if (offset == eofOffset) {
                            // Resident bytes up to EOF.
                            return FF.read(fd, buf, LENGTH - 4, offset);
                        }
                        // Re-probe at EOF returns 0 -> proven warm EOF, not cold EAGAIN.
                        return 0;
                    });
                    final FileReadQueue queue = pool.acquireQueue();
                    try {
                        queue.setTryNonBlocking(true);
                        final Recorder rec = new Recorder(new CountDownLatch(1));
                        final FileRead read = new FileRead().of(file.fd, buffer.address, LENGTH, eofOffset, rec);
                        queue.submit(read);
                        await(rec.done);
                        assertCalledOnce(rec, 2);
                        assertRead(read, file.fd, buffer.address, LENGTH, eofOffset, LENGTH - 4, STRIDE);
                        Assert.assertEquals("must probe prefix and verify EOF with 0-byte re-probe", 2, nowaitCalls.get());
                        Assert.assertTrue("proven warm EOF short read must keep queue warm", queue.isWarmNonBlocking());
                    } finally {
                        queue.close();
                        pool.setNowaitReaderForTesting(null);
                    }
                }
            }
        });
    }

    @Test
    public void testNowaitUnsupportedDisablesNowaitAndFallsBackCleanly() throws Exception {
        assertMemoryLeak(() -> {
            try (DataFile file = new DataFile(); NativeBuffer buffer = new NativeBuffer(STRIDE)) {
                try (FileReadPool pool = new FileReadPool(FF, 2)) {
                    final AtomicInteger nowaitCalls = new AtomicInteger();
                    pool.setNowaitReaderForTesting((fd, buf, len, offset) -> {
                        nowaitCalls.incrementAndGet();
                        return FileReadPool.NOWAIT_UNSUPPORTED;
                    });
                    final FileReadQueue queue = pool.acquireQueue();
                    try {
                        queue.setTryNonBlocking(true);
                        final Recorder first = new Recorder(new CountDownLatch(1));
                        final FileRead read = new FileRead().of(file.fd, buffer.address, LENGTH, offsetOf(0), first);
                        queue.submit(read);
                        await(first.done);
                        Assert.assertEquals(1, first.callCount.get());
                        assertRead(read, file.fd, buffer.address, LENGTH, offsetOf(0), LENGTH, STRIDE);
                        Assert.assertEquals(1, nowaitCalls.get());

                        // Once NOWAIT_UNSUPPORTED was observed, subsequent reads must not invoke preadNowait again.
                        Unsafe.setMemory(buffer.address, STRIDE, SENTINEL);
                        final Recorder second = new Recorder(new CountDownLatch(1));
                        queue.submit(read.of(file.fd, buffer.address, LENGTH, offsetOf(1), second));
                        await(second.done);
                        Assert.assertEquals(1, second.callCount.get());
                        assertRead(read, file.fd, buffer.address, LENGTH, offsetOf(1), LENGTH, STRIDE);
                        Assert.assertEquals(1, nowaitCalls.get());
                    } finally {
                        queue.close();
                        pool.setNowaitReaderForTesting(null);
                    }
                }
            }
        });
    }

    @Test
    public void testZeroWorkersRunInlineBeforeSubmitReturns() throws Exception {
        assertMemoryLeak(() -> {
            try (DataFile file = new DataFile(); NativeBuffer buffer = new NativeBuffer(2 * STRIDE)) {
                final FileReadPool pool = new FileReadPool(FF, 0);
                Assert.assertEquals(0, pool.getWorkerCount());
                final Recorder open = new Recorder(new CountDownLatch(1));
                final FileRead openRead = new FileRead().of(file.fd, buffer.address, LENGTH, 1_000, open);
                pool.submit(openRead);
                assertCalledOnce(open, 0);
                assertRead(openRead, file.fd, buffer.address, LENGTH, 1_000, LENGTH, STRIDE);

                pool.close();
                pool.close();
                final Recorder closed = new Recorder(new CountDownLatch(1));
                final FileRead closedRead = new FileRead().of(file.fd, buffer.address + STRIDE, LENGTH, 2_000, closed);
                pool.submit(closedRead);
                assertCalledOnce(closed, 0);
                assertRead(closedRead, file.fd, buffer.address + STRIDE, LENGTH, 2_000, LENGTH, STRIDE);
            }
        });
    }

    private static void assertAssertionFails(String expectedMessage, ThrowingRunnable code) {
        final AssertionError e = Assert.assertThrows(AssertionError.class, code);
        Assert.assertEquals(expectedMessage, e.getMessage());
    }

    /**
     * Asserts that the listener ran once: on the submitting thread when the pool has no workers, on one of the pool's
     * workers otherwise.
     */
    /**
     * Asserts that the read of {@link #LENGTH} bytes at {@code offset} filled the slot at {@code address}.
     */
    private static void assertBytes(long address, long offset) {
        for (long i = 0; i < LENGTH; i++) {
            Assert.assertEquals(expectedByte(offset + i), Unsafe.getByte(address + i));
        }
        assertUntouched(address, LENGTH, STRIDE);
    }

    private static void assertCalledOnce(Recorder recorder, int workerCount) {
        Assert.assertEquals(1, recorder.callCount.get());
        final Thread thread = recorder.thread;
        if (workerCount == 0) {
            Assert.assertSame(Thread.currentThread(), thread);
        } else {
            final String name = thread.getName();
            Assert.assertTrue(name, name.startsWith(WORKER_NAME_PREFIX));
            final int index = Integer.parseInt(name.substring(WORKER_NAME_PREFIX.length()));
            Assert.assertTrue(name, index >= 0 && index < workerCount);
        }
    }

    private static void assertRead(FileRead read, long fd, long address, long length, long offset, long expectedResult, long capacity) {
        Assert.assertEquals(fd, read.getFd());
        Assert.assertEquals(address, read.getAddress());
        Assert.assertEquals(length, read.getLength());
        Assert.assertEquals(offset, read.getOffset());
        Assert.assertEquals(expectedResult, read.getResult());
        Assert.assertEquals(0, read.getErrno());
        for (long i = 0; i < expectedResult; i++) {
            if (Unsafe.getByte(address + i) != expectedByte(offset + i)) {
                Assert.fail("wrong byte [offset=" + (offset + i) + ", expected=" + expectedByte(offset + i)
                        + ", actual=" + Unsafe.getByte(address + i) + ']');
            }
        }
        assertUntouched(address, expectedResult, capacity);
    }

    private static void assertReadsAt(DataFile file, int workerCount, long[][] ranges) {
        long stride = GUARD;
        for (long[] range : ranges) {
            stride = Math.max(stride, range[1] + GUARD);
        }
        final int readCount = ranges.length;
        final CountDownLatch done = new CountDownLatch(readCount);
        final ObjList<Recorder> recorders = new ObjList<>();
        final ObjList<FileRead> reads = new ObjList<>();
        try (NativeBuffer buffer = new NativeBuffer(readCount * stride); FileReadPool pool = new FileReadPool(FF, workerCount)) {
            Assert.assertEquals(workerCount, pool.getWorkerCount());
            for (int i = 0; i < readCount; i++) {
                final Recorder recorder = new Recorder(done);
                recorders.add(recorder);
                reads.add(new FileRead().of(file.fd, buffer.address + i * stride, ranges[i][1], ranges[i][0], recorder));
            }
            for (int i = 0; i < readCount; i++) {
                pool.submit(reads.getQuick(i));
            }
            await(done);
            for (int i = 0; i < readCount; i++) {
                assertRead(reads.getQuick(i), file.fd, buffer.address + i * stride, ranges[i][1], ranges[i][0], ranges[i][2], stride);
                assertCalledOnce(recorders.getQuick(i), workerCount);
            }
        }
    }

    private static void assertUntouched(long address, long from, long capacity) {
        for (long i = from; i < capacity; i++) {
            Assert.assertEquals("byte past the read at " + i, SENTINEL, Unsafe.getByte(address + i));
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            Assert.assertTrue("timed out", latch.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }

    private static byte expectedByte(long position) {
        return (byte) (position * 31);
    }

    /**
     * The read of {@link #LENGTH} bytes at {@code offsetOf(slot)} into slot {@code slot} of {@code buffer}.
     */
    private static FileRead newRead(DataFile file, NativeBuffer buffer, int slot, FileReadListener listener) {
        return new FileRead().of(file.fd, buffer.address + (long) slot * STRIDE, LENGTH, offsetOf(slot), listener);
    }

    private static long offsetOf(int i) {
        return (i * 37L) % (FILE_SIZE - LENGTH);
    }

    /**
     * Reads of {@link #LENGTH} bytes, one per {@link #STRIDE}-sized slot of a buffer, each with its own recorder.
     */
    private static final class Batch {
        private final NativeBuffer buffer;
        private final CountDownLatch done;
        private final DataFile file;
        private final ObjList<FileRead> reads = new ObjList<>();
        private final ObjList<Recorder> recorders = new ObjList<>();

        private Batch(DataFile file, NativeBuffer buffer, int readCount) {
            this.file = file;
            this.buffer = buffer;
            this.done = new CountDownLatch(readCount);
            for (int i = 0; i < readCount; i++) {
                final Recorder recorder = new Recorder(done);
                recorders.add(recorder);
                reads.add(new FileRead().of(file.fd, addressOf(i), LENGTH, offsetOf(i), recorder));
            }
        }

        private long addressOf(int i) {
            return buffer.address + (long) i * STRIDE;
        }

        private void assertCompleted(int workerCount) {
            for (int i = 0, n = reads.size(); i < n; i++) {
                assertCalledOnce(recorders.getQuick(i), workerCount);
                assertRead(reads.getQuick(i), file.fd, addressOf(i), LENGTH, offsetOf(i), LENGTH, STRIDE);
            }
        }

        private int countCalls() {
            int count = 0;
            for (int i = 0, n = recorders.size(); i < n; i++) {
                count += recorders.getQuick(i).callCount.get();
            }
            return count;
        }

        private void submitAll(FileReadPool pool) {
            for (int i = 0, n = reads.size(); i < n; i++) {
                pool.submit(reads.getQuick(i));
            }
        }
    }

    /**
     * Holds the first {@code blockedReadCount} reads inside {@link #read} until the test counts down {@link #release}.
     */
    private static final class BlockingFacade extends TestFilesFacadeImpl {
        private final int blockedReadCount;
        private final CountDownLatch blockedReads;
        private final Set<Thread> blockedThreads = ConcurrentHashMap.newKeySet();
        private final AtomicInteger readCount = new AtomicInteger();
        private final CountDownLatch release = new CountDownLatch(1);

        private BlockingFacade(int blockedReadCount) {
            this.blockedReadCount = blockedReadCount;
            this.blockedReads = new CountDownLatch(blockedReadCount);
        }

        @Override
        public long read(long fd, long buf, long len, long offset) {
            if (readCount.getAndIncrement() < blockedReadCount) {
                blockedThreads.add(Thread.currentThread());
                blockedReads.countDown();
                TestUtils.await(release);
            }
            return super.read(fd, buf, len, offset);
        }
    }

    private static final class CountingListener implements FileReadListener {
        private volatile CountDownLatch done;

        @Override
        public void onReadComplete(FileRead read) {
            done.countDown();
        }
    }

    /**
     * A task that does nothing and counts down {@code done} as it completes.
     */
    private static final class CountingTask extends FileTask {
        private volatile CountDownLatch done;

        @Override
        protected void complete() {
            done.countDown();
        }

        @Override
        protected void execute() {
        }
    }

    /**
     * A file of {@link #FILE_SIZE} bytes whose byte at position {@code i} is {@code (byte) (i * 31)}, open for reading.
     */
    private static final class DataFile implements QuietCloseable {
        private final long fd;

        private DataFile() throws IOException {
            final File file = new File(root, "file-read-pool.d");
            final byte[] bytes = new byte[FILE_SIZE];
            for (int i = 0; i < FILE_SIZE; i++) {
                bytes[i] = expectedByte(i);
            }
            try (FileOutputStream out = new FileOutputStream(file)) {
                out.write(bytes);
            }
            try (Path path = new Path()) {
                fd = FF.openRO(path.of(file.getAbsolutePath()).$());
            }
            Assert.assertTrue(fd > -1);
        }

        @Override
        public void close() {
            FF.close(fd);
        }
    }

    /**
     * A read that {@link OffsetHolds} holds in the facade until {@link #release()}.
     */
    private static final class Hold {
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);

        private void awaitEntered() {
            await(entered);
        }

        private void release() {
            release.countDown();
        }
    }

    private static final class NativeBuffer implements QuietCloseable {
        private final long address;
        private final long size;

        private NativeBuffer(long size) {
            this.size = size;
            this.address = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT);
            Unsafe.setMemory(address, size, SENTINEL);
        }

        @Override
        public void close() {
            Unsafe.free(address, size, MemoryTag.NATIVE_DEFAULT);
        }
    }

    /**
     * Holds the first read at each offset that {@link #hold} armed until the test releases its hold, or for
     * {@link #TIMEOUT_SECONDS}, so a test whose release never comes fails rather than hangs.
     */
    private static final class OffsetHolds extends TestFilesFacadeImpl {
        private final ConcurrentHashMap<Long, Hold> holds = new ConcurrentHashMap<>();
        private final Set<Hold> taken = ConcurrentHashMap.newKeySet();

        @Override
        public long read(long fd, long buf, long len, long offset) {
            final Hold hold = holds.remove(offset);
            if (hold != null) {
                taken.add(hold);
                hold.entered.countDown();
                await(hold.release);
            }
            return super.read(fd, buf, len, offset);
        }

        private Hold hold(long offset) {
            final Hold hold = new Hold();
            holds.put(offset, hold);
            return hold;
        }

        private void releaseAll() {
            for (Hold hold : taken) {
                hold.release();
            }
            holds.clear();
        }
    }

    /**
     * Appends its name to {@code order} as its read completes, then counts down {@code done}.
     */
    private static final class Ordered implements FileReadListener {
        private final CountDownLatch done;
        private final String name;
        private final StringBuffer order;

        private Ordered(String name, StringBuffer order, CountDownLatch done) {
            this.name = name;
            this.order = order;
            this.done = done;
        }

        @Override
        public void onReadComplete(FileRead read) {
            order.append(name).append(' ');
            done.countDown();
        }
    }

    /**
     * A task that runs {@code action} and counts its executions that return, then, as it completes, records the thread
     * that ran it, appends its name to {@code order} and counts down {@code done}.
     */
    private static final class OrderedTask extends FileTask {
        private final Runnable action;
        private final AtomicInteger executions = new AtomicInteger();
        private final String name;
        private final StringBuffer order;
        private CountDownLatch done;
        private volatile Thread thread;

        private OrderedTask(String name, StringBuffer order, CountDownLatch done) {
            this(name, order, done, () -> {
            });
        }

        private OrderedTask(String name, StringBuffer order, CountDownLatch done, Runnable action) {
            this.name = name;
            this.order = order;
            this.done = done;
            this.action = action;
        }

        @Override
        protected void complete() {
            order.append(name).append(' ');
            done.countDown();
        }

        @Override
        protected void execute() {
            thread = Thread.currentThread();
            action.run();
            executions.incrementAndGet();
        }

        private OrderedTask of(CountDownLatch done) {
            this.done = done;
            return this;
        }
    }

    /**
     * Records each call and the thread it ran on, runs {@code action}, then counts down {@code done}. An action that
     * throws skips the count down.
     */
    private static final class Recorder implements FileReadListener {
        private final Runnable action;
        private final AtomicInteger callCount = new AtomicInteger();
        private final CountDownLatch done;
        private volatile boolean isInterrupted;
        private volatile Thread thread;

        private Recorder(CountDownLatch done) {
            this(done, () -> {
            });
        }

        private Recorder(CountDownLatch done, Runnable action) {
            this.done = done;
            this.action = action;
        }

        @Override
        public void onReadComplete(FileRead read) {
            final Thread current = Thread.currentThread();
            thread = current;
            isInterrupted = current.isInterrupted();
            callCount.incrementAndGet();
            action.run();
            done.countDown();
        }
    }
}
