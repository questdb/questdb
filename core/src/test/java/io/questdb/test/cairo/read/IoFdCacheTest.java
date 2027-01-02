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

import io.questdb.cairo.AbstractPartitionFrameCursorFactory;
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.FullPartitionFrameCursorFactory;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.read.ColumnWindow;
import io.questdb.cairo.read.FileReadPool;
import io.questdb.cairo.read.FileReadQueue;
import io.questdb.cairo.read.FileTask;
import io.questdb.cairo.read.IoFdCache;
import io.questdb.cairo.read.IoPartition;
import io.questdb.cairo.read.IoTableReader;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.griffin.engine.functions.table.ParquetFooterCache;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Exhaustive unit tests for {@link IoFdCache} and its integration with {@link IoTableReader}
 * and {@link FileReadPool}: warm FD reuse, zero-suspend sync opens, partial hits, bounded LRU
 * eviction with in-flight readers, stale inode invalidation, in-place appends, table eviction,
 * lifecycle teardown, fault injection, and concurrent stress.
 */
public class IoFdCacheTest extends AbstractCairoTest {
    private static final FilesFacade FF = TestFilesFacadeImpl.INSTANCE;

    @Test
    public void testCachedFdReleasePropagatesCloseFailure() throws Exception {
        assertMemoryLeak(() -> {
            final java.nio.file.Path file = java.nio.file.Path.of(root, "cached_fd_close_fail.d");
            Files.writeString(file, "close_err", StandardCharsets.UTF_8);
            final AtomicBoolean isCloseFailed = new AtomicBoolean(false);
            final FilesFacade closeFailFf = new TestFilesFacadeImpl() {
                @Override
                public boolean close(long fd) {
                    final boolean isClosed = super.close(fd);
                    if (isCloseFailed.compareAndSet(false, true)) {
                        return false;
                    }
                    return isClosed;
                }
            };
            try (IoFdCache cache = new IoFdCache(8); Path p = new Path()) {
                final IoFdCache.CachedFd cached = cache.openOrAcquire(closeFailFf, p.of(file.toString()).$(), false, "t");
                final Throwable err = cached.release(null);
                Assert.assertTrue("close failure hook must fire", isCloseFailed.get());
                Assert.assertTrue("expected CairoException on close failure", err instanceof CairoException);
                TestUtils.assertContains(((CairoException) err).getFlyweightMessage(), "could not close column file");
            }
        });
    }

    @Test
    public void testCairoConfigurationWrapperForwardsBatchReadFdCacheSize() {
        final DefaultCairoConfiguration delegate = new DefaultCairoConfiguration(root) {
            @Override
            public int getBatchReadFdCacheSize() {
                return 123;
            }
        };
        final CairoConfigurationWrapper wrapper = new CairoConfigurationWrapper(delegate);
        Assert.assertEquals(123, wrapper.getBatchReadFdCacheSize());
    }

    @Test
    public void testConcurrentAcquireEvictAndCloseIsLeakFree() throws Exception {
        assertMemoryLeak(() -> {
            final int fileCount = 4;
            final ObjList<java.nio.file.Path> files = new ObjList<>(fileCount);
            for (int i = 0; i < fileCount; i++) {
                final java.nio.file.Path f = java.nio.file.Path.of(root, "conc_fd_" + i + ".d");
                Files.writeString(f, "payload_" + i + "_0123456789abcdef", StandardCharsets.UTF_8);
                files.add(f);
            }
            final int threads = 8;
            final int iterations = 200;
            final CountDownLatch start = new CountDownLatch(1);
            final CountDownLatch done = new CountDownLatch(threads);
            final AtomicReference<Throwable> error = new AtomicReference<>();
            try (IoFdCache cache = new IoFdCache(2)) {
                for (int t = 0; t < threads; t++) {
                    final int tid = t;
                    final Thread worker = new Thread(() -> {
                        final long buf = Unsafe.malloc(64, MemoryTag.NATIVE_DEFAULT);
                        final long statBuf = Unsafe.malloc(ParquetFooterCache.FILE_IDENTITY_BYTES, MemoryTag.NATIVE_DEFAULT);
                        try (Path p = new Path()) {
                            Assert.assertTrue(start.await(10, TimeUnit.SECONDS));
                            for (int iter = 0; iter < iterations; iter++) {
                                final int idx = (tid + iter) % fileCount;
                                p.of(files.getQuick(idx).toString());
                                final IoFdCache.CachedFd cached = cache.openOrAcquire(FF, p.$(), false, "t_" + (idx % 2), statBuf);
                                try {
                                    final long read = FF.read(cached.getFd(), buf, 8, 0);
                                    Assert.assertEquals(8L, read);
                                } finally {
                                    CairoException.rethrowCleanupFailure(cached.release(null));
                                }
                                if ((iter & 31) == 0 && tid == 0) {
                                    cache.evictTable("t_0");
                                }
                                if ((iter & 63) == 0 && tid == 1) {
                                    cache.releaseInactive();
                                }
                            }
                        } catch (Throwable th) {
                            error.compareAndSet(null, th);
                        } finally {
                            Unsafe.free(statBuf, ParquetFooterCache.FILE_IDENTITY_BYTES, MemoryTag.NATIVE_DEFAULT);
                            Unsafe.free(buf, 64, MemoryTag.NATIVE_DEFAULT);
                            done.countDown();
                        }
                    }, "io-fd-cache-stress-" + tid);
                    worker.start();
                }
                start.countDown();
                Assert.assertTrue("stress threads timed out", done.await(30, TimeUnit.SECONDS));
                if (error.get() != null) {
                    throw new AssertionError("concurrent stress failed", error.get());
                }
            }
        });
    }

    @Test
    public void testEvictTableReleaseInactiveAndClose() throws Exception {
        assertMemoryLeak(() -> {
            final java.nio.file.Path fA1 = java.nio.file.Path.of(root, "ev_a1.d");
            final java.nio.file.Path fA2 = java.nio.file.Path.of(root, "ev_a2.d");
            final java.nio.file.Path fB1 = java.nio.file.Path.of(root, "ev_b1.d");
            Files.writeString(fA1, "a1", StandardCharsets.UTF_8);
            Files.writeString(fA2, "a2", StandardCharsets.UTF_8);
            Files.writeString(fB1, "b1", StandardCharsets.UTF_8);

            final AtomicLong nowUs = new AtomicLong(1_000_000L);
            try (IoFdCache cache = new IoFdCache(8, nowUs::get, 60_000L); Path p = new Path()) {
                final IoFdCache.CachedFd cA1 = cache.openOrAcquire(FF, p.of(fA1.toString()).$(), false, "tableA~1");
                final IoFdCache.CachedFd cA2 = cache.openOrAcquire(FF, p.of(fA2.toString()).$(), false, "tableA~1");
                final IoFdCache.CachedFd cB1 = cache.openOrAcquire(FF, p.of(fB1.toString()).$(), false, "tableB~2");
                CairoException.rethrowCleanupFailure(cA1.release(null));
                CairoException.rethrowCleanupFailure(cA2.release(null));
                CairoException.rethrowCleanupFailure(cB1.release(null));

                if (!Os.isWindows()) {
                    Assert.assertEquals(3, cache.getSize());
                    Assert.assertEquals(0, cache.evictTable(null));
                    Assert.assertEquals(0, cache.evictTable("missing~9"));
                    Assert.assertEquals(2, cache.evictTable("tableA~1"));
                    Assert.assertEquals(1, cache.getSize());

                    // tableA entries evicted, tableB entry still hits.
                    Assert.assertNull(cache.tryAcquire(FF, p.of(fA1.toString()).$(), false));
                    final IoFdCache.CachedFd bHit = cache.tryAcquire(FF, p.of(fB1.toString()).$(), false);
                    Assert.assertNotNull(bHit);
                    CairoException.rethrowCleanupFailure(bHit.release(null));

                    // Hot entry accessed within the 60s TTL survives periodic releaseInactive() sweeps.
                    nowUs.addAndGet(30_000_000L);
                    Assert.assertFalse("hot entry within TTL must survive idle sweep", cache.releaseInactive());
                    Assert.assertEquals(1, cache.getSize());

                    // Re-accessing refreshes lastAccessUs, extending its lifetime past the original expiry.
                    final IoFdCache.CachedFd bTouch = cache.tryAcquire(FF, p.of(fB1.toString()).$(), false);
                    Assert.assertNotNull(bTouch);
                    CairoException.rethrowCleanupFailure(bTouch.release(null));
                    nowUs.addAndGet(45_000_000L);
                    Assert.assertFalse("re-accessed entry must survive idle sweep", cache.releaseInactive());
                    Assert.assertEquals(1, cache.getSize());

                    // Once idle longer than the 60s TTL, releaseInactive() evicts it cleanly; a subsequent sweep is a no-op.
                    nowUs.addAndGet(20_000_000L);
                    Assert.assertTrue("expired entry must be evicted on idle sweep", cache.releaseInactive());
                    Assert.assertEquals(0, cache.getSize());
                    Assert.assertFalse(cache.releaseInactive());
                }

                // After close(), cache refuses new caching and closes descriptors cleanly on caller release.
                cache.close();
                Assert.assertFalse(cache.isEnabled(FF));
                Assert.assertNull(cache.tryAcquire(FF, p.of(fB1.toString()).$(), false));
                final IoFdCache.CachedFd afterClose = cache.openOrAcquire(FF, p.of(fB1.toString()).$(), false, "tableB~2");
                Assert.assertEquals(0, cache.getSize());
                CairoException.rethrowCleanupFailure(afterClose.release(null));
            }

            // Default negative-TTL constructor (matching DefaultCairoConfiguration) evicts immediately on single sweep.
            if (!Os.isWindows()) {
                try (IoFdCache immediateCache = new IoFdCache(8); Path p = new Path()) {
                    final IoFdCache.CachedFd c = immediateCache.openOrAcquire(FF, p.of(fB1.toString()).$(), false, "tableB~2");
                    CairoException.rethrowCleanupFailure(c.release(null));
                    Assert.assertEquals(1, immediateCache.getSize());
                    Assert.assertTrue(immediateCache.releaseInactive());
                    Assert.assertEquals(0, immediateCache.getSize());
                }
            }
        });
    }

    @Test
    public void testIoTableReaderSynchronousWarmOpenAndPartialHitAndObserverBypass() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE fd_reader_t AS (
                        SELECT x a, (x * 2)::LONG b, ('s_' || x)::VARCHAR v,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(500)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

            final IntList twoCols = new IntList();
            twoCols.add(0);
            twoCols.add(1);
            final IntList threeCols = new IntList();
            threeCols.add(0);
            threeCols.add(1);
            threeCols.add(2);

            try (IoFdCache fdCache = new IoFdCache(32);
                 FileReadPool pool = new FileReadPool(FF, 2, fdCache);
                 TableReader metaReader = getReader("fd_reader_t");
                 FullPartitionFrameCursorFactory frames = new FullPartitionFrameCursorFactory(
                         metaReader.getTableToken(),
                         metaReader.getMetadataVersion(),
                         TestUtils.tableDescriptor(metaReader.getMetadata()),
                         PartitionFrameCursorFactory.ORDER_ASC,
                         null,
                         false
                 )) {
                final AbstractPartitionFrameCursorFactory.Snapshot snapshot = new AbstractPartitionFrameCursorFactory.Snapshot();
                frames.setSnapshotColumns(threeCols, true);
                frames.setSnapshot(snapshot);
                final TableReader tr = frames.openReader(sqlExecutionContext, threeCols);
                final FileReadQueue queue = pool.acquireQueue();
                final AtomicReference<CountDownLatch> openDone = new AtomicReference<>();
                try (IoTableReader io = new IoTableReader(configuration, () -> {
                    final CountDownLatch latch = openDone.get();
                    if (latch != null) {
                        latch.countDown();
                    }
                })) {
                    // 1. Cold open of 2 fixed columns: submits 1 FileTask to FileReadPool and populates IoFdCache.
                    io.of(tr, twoCols, false, false, queue);
                    final long locksBeforeCold = pool.getSubmitLockCount();
                    openDone.set(new CountDownLatch(1));
                    final IoPartition coldPart = io.acquirePartition(0);
                    final FileTask pendingCold = coldPart.getPendingOpen();
                    if (pendingCold != null) {
                        Assert.assertTrue(openDone.get().await(10, TimeUnit.SECONDS));
                        Assert.assertNull(coldPart.getPendingOpen());
                    }
                    coldPart.checkFiles();
                    final long coldFd0 = coldPart.getDataFd(0);
                    final long coldFd1 = coldPart.getDataFd(1);
                    coldPart.release();
                    io.clear();
                    Assert.assertEquals("cold open must submit 1 task", locksBeforeCold + 1, pool.getSubmitLockCount());
                    if (!Os.isWindows()) {
                        Assert.assertEquals(2, fdCache.getSize());
                        Assert.assertEquals(2, fdCache.getMisses());
                        Assert.assertEquals(0, fdCache.getHits());
                    }

                    // 2. Warm open of same 2 columns: completes SYNCHRONOUSLY with 0 FileReadPool lock hops!
                    io.of(tr, twoCols, false, false, queue);
                    final long locksBeforeWarm = pool.getSubmitLockCount();
                    openDone.set(new CountDownLatch(1));
                    final IoPartition warmPart = io.acquirePartition(0);
                    if (!Os.isWindows()) {
                        Assert.assertNull("warm full hit must complete synchronously without pending open", warmPart.getPendingOpen());
                        Assert.assertEquals("warm full hit must not touch FileReadPool lock", locksBeforeWarm, pool.getSubmitLockCount());
                        Assert.assertEquals(coldFd0, warmPart.getDataFd(0));
                        Assert.assertEquals(coldFd1, warmPart.getDataFd(1));
                        Assert.assertEquals(2, fdCache.getHits());
                        Assert.assertEquals(2, fdCache.getMisses());
                    } else if (warmPart.getPendingOpen() != null) {
                        Assert.assertTrue(openDone.get().await(10, TimeUnit.SECONDS));
                    }
                    warmPart.checkFiles();
                    warmPart.release();
                    io.clear();

                    // 3. Partial hit (adds VARCHAR column 2 -> .d + .i miss while columns 0..1 hit):
                    //    must submit 1 async task opening ONLY the 2 missing files, NOT re-opening columns 0..1!
                    io.of(tr, threeCols, false, false, queue);
                    final long missesBeforePartial = fdCache.getMisses();
                    final long hitsBeforePartial = fdCache.getHits();
                    final long locksBeforePartial = pool.getSubmitLockCount();
                    openDone.set(new CountDownLatch(1));
                    final IoPartition partialPart = io.acquirePartition(0);
                    if (partialPart.getPendingOpen() != null) {
                        Assert.assertTrue(openDone.get().await(10, TimeUnit.SECONDS));
                    }
                    partialPart.checkFiles();
                    partialPart.release();
                    io.clear();
                    Assert.assertEquals(locksBeforePartial + 1, pool.getSubmitLockCount());
                    if (!Os.isWindows()) {
                        Assert.assertEquals("columns 0..1 must hit cache", hitsBeforePartial + 2, fdCache.getHits());
                        Assert.assertEquals("only missing .d and .i must miss", missesBeforePartial + 2, fdCache.getMisses());
                        Assert.assertEquals(4, fdCache.getSize());
                    }

                    // 4. Fourth open with all 3 columns: full synchronous hit (0 submit locks, 4 hits)!
                    io.of(tr, threeCols, false, false, queue);
                    final long locksBeforeFull3 = pool.getSubmitLockCount();
                    final IoPartition full3Part = io.acquirePartition(0);
                    if (!Os.isWindows()) {
                        Assert.assertNull(full3Part.getPendingOpen());
                        Assert.assertEquals(locksBeforeFull3, pool.getSubmitLockCount());
                    }
                    full3Part.checkFiles();
                    full3Part.release();
                    io.clear();

                    // 5. Installing a TaskReleaseObserver bypasses synchronous fast path so hand-off observers still run.
                    final AtomicInteger observerEvents = new AtomicInteger();
                    pool.setTaskReleaseObserver(new FileTask.ReleaseObserver() {
                        @Override
                        public void onHandOff(FileTask task) {
                            observerEvents.incrementAndGet();
                        }

                        @Override
                        public void onSettled(FileTask task) {
                            observerEvents.incrementAndGet();
                        }
                    });
                    try {
                        io.of(tr, twoCols, false, false, queue);
                        final long locksBeforeObs = pool.getSubmitLockCount();
                        openDone.set(new CountDownLatch(1));
                        final IoPartition obsPart = io.acquirePartition(0);
                        if (obsPart.getPendingOpen() != null) {
                            Assert.assertTrue(openDone.get().await(10, TimeUnit.SECONDS));
                        }
                        obsPart.checkFiles();
                        obsPart.release();
                        io.clear();
                        Assert.assertEquals("observer must force async submission", locksBeforeObs + 1, pool.getSubmitLockCount());
                    } finally {
                        pool.setTaskReleaseObserver(null);
                    }
                } finally {
                    queue.close();
                    tr.releaseFrameCursor();
                    Misc.free(snapshot);
                }
            }
        });
    }

    @Test
    public void testLruEvictionKeepsInFlightReaderValidUntilFinalRelease() throws Exception {
        if (Os.isWindows()) {
            return;
        }
        assertMemoryLeak(() -> {
            final java.nio.file.Path fA = java.nio.file.Path.of(root, "lru_a.d");
            final java.nio.file.Path fB = java.nio.file.Path.of(root, "lru_b.d");
            final java.nio.file.Path fC = java.nio.file.Path.of(root, "lru_c.d");
            Files.writeString(fA, "AAAAAAAA", StandardCharsets.UTF_8);
            Files.writeString(fB, "BBBBBBBB", StandardCharsets.UTF_8);
            Files.writeString(fC, "CCCCCCCC", StandardCharsets.UTF_8);

            final long buf = Unsafe.malloc(16, MemoryTag.NATIVE_DEFAULT);
            try (IoFdCache cache = new IoFdCache(2); Path p = new Path()) {
                // Acquire A and KEEP caller ref active throughout evictions.
                final IoFdCache.CachedFd heldA = cache.openOrAcquire(FF, p.of(fA.toString()).$(), false, "t");
                final IoFdCache.CachedFd tempB = cache.openOrAcquire(FF, p.of(fB.toString()).$(), false, "t");
                CairoException.rethrowCleanupFailure(tempB.release(null));
                Assert.assertEquals(2, cache.getSize());

                // Touch A so A becomes MRU and B becomes LRU tail.
                final IoFdCache.CachedFd hitA = cache.tryAcquire(FF, p.of(fA.toString()).$(), false);
                Assert.assertNotNull(hitA);
                Assert.assertSame(heldA, hitA);
                CairoException.rethrowCleanupFailure(hitA.release(null));

                // Insert C: must evict B (LRU) while keeping A.
                final IoFdCache.CachedFd tempC = cache.openOrAcquire(FF, p.of(fC.toString()).$(), false, "t");
                CairoException.rethrowCleanupFailure(tempC.release(null));
                Assert.assertEquals(2, cache.getSize());
                Assert.assertNull("B must have been evicted as LRU", cache.tryAcquire(FF, p.of(fB.toString()).$(), false));

                // Now insert B again: must evict A from the cache while heldA still pins its OS descriptor!
                final IoFdCache.CachedFd tempB2 = cache.openOrAcquire(FF, p.of(fB.toString()).$(), false, "t");
                CairoException.rethrowCleanupFailure(tempB2.release(null));
                Assert.assertEquals(2, cache.getSize());
                Assert.assertNull("A must now be evicted from cache", cache.tryAcquire(FF, p.of(fA.toString()).$(), false));

                // In-flight reader holding heldA must still read cleanly without EBADF!
                Assert.assertEquals(8L, FF.read(heldA.getFd(), buf, 8, 0));
                for (int i = 0; i < 8; i++) {
                    Assert.assertEquals((byte) 'A', Unsafe.getByte(buf + i));
                }

                // Final release of heldA closes A's OS fd; cache.close() closes B and C -> 0 leaked FDs!
                CairoException.rethrowCleanupFailure(heldA.release(null));
            } finally {
                Unsafe.free(buf, 16, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testNowaitMidBatchEagainCompletesPrefixAndBacksOffSuffix() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE mid_batch_t AS (
                        SELECT x a, (x * 3)::LONG b,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(1_024)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

            final IntList cols = new IntList();
            cols.add(0);
            cols.add(1);
            try (FileReadPool pool = new FileReadPool(FF, 2);
                 TableReader metaReader = getReader("mid_batch_t");
                 FullPartitionFrameCursorFactory frames = new FullPartitionFrameCursorFactory(
                         metaReader.getTableToken(),
                         metaReader.getMetadataVersion(),
                         TestUtils.tableDescriptor(metaReader.getMetadata()),
                         PartitionFrameCursorFactory.ORDER_ASC,
                         null,
                         false
                 );
                 IoTableReader ioReader = new IoTableReader(configuration);
                 ColumnWindow window = new ColumnWindow()) {
                final AbstractPartitionFrameCursorFactory.Snapshot snapshot = new AbstractPartitionFrameCursorFactory.Snapshot();
                frames.setSnapshotColumns(cols, true);
                frames.setSnapshot(snapshot);
                final TableReader tr = frames.openReader(sqlExecutionContext, cols);
                final FileReadQueue queue = pool.acquireQueue();
                try {
                    queue.setTryNonBlocking(true);
                    ioReader.of(tr, cols, false, false, null);
                    final IoPartition part = ioReader.acquirePartition(0);
                    try {
                        part.checkFiles();
                        final long fd0 = part.getDataFd(0);
                        final long fd1 = part.getDataFd(1);

                        final AtomicInteger nowaitCalls = new AtomicInteger();
                        final AtomicBoolean eagainOnCol1 = new AtomicBoolean(true);
                        pool.setNowaitReaderForTesting((fd, buf, len, offset) -> {
                            nowaitCalls.incrementAndGet();
                            if (fd == fd0) {
                                return FF.read(fd0, buf, len, offset);
                            }
                            if (fd == fd1 && eagainOnCol1.get()) {
                                return FileReadPool.NOWAIT_EAGAIN;
                            }
                            return FF.read(fd1, buf, len, offset);
                        });

                        // 1. Batch submit of [col0, col1]: col0 succeeds inline via preadNowait, col1 returns NOWAIT_EAGAIN
                        //    -> marks queue cold (isWarmNonBlocking() == false) and submits suffix [col1] asynchronously!
                        final CountDownLatch done1 = new CountDownLatch(1);
                        window.of(ioReader, queue, null, w -> done1.countDown(), false, 0, 256);
                        window.read(part, 0, 256, null, null);
                        Assert.assertTrue(done1.await(10, TimeUnit.SECONDS));
                        Assert.assertTrue(window.advance());
                        Assert.assertEquals(2, nowaitCalls.get());
                        Assert.assertFalse("mid-batch NOWAIT_EAGAIN must flip queue cold", queue.isWarmNonBlocking());
                        for (int r = 0; r < 256; r++) {
                            Assert.assertEquals(r + 1L, Unsafe.getLong(window.getDataAddress(0) + (long) r * Long.BYTES));
                            Assert.assertEquals((r + 1L) * 3L, Unsafe.getLong(window.getDataAddress(1) + (long) r * Long.BYTES));
                        }

                        // 2. Next 64 batch submits skip preadNowait completely (0 calls during backoff).
                        for (int b = 0; b < 64; b++) {
                            final CountDownLatch doneB = new CountDownLatch(1);
                            window.of(ioReader, queue, null, w -> doneB.countDown(), false, 0, 16);
                            window.read(part, 0, 16, null, null);
                            Assert.assertTrue(doneB.await(10, TimeUnit.SECONDS));
                            Assert.assertTrue(window.advance());
                        }
                        Assert.assertEquals("backoff must suppress preadNowait for 64 batches", 2, nowaitCalls.get());
                        Assert.assertTrue("backoff must expire after 64 batches", queue.isWarmNonBlocking());

                        // 3. 65th batch probes warm again and completes BOTH reads inline with 0 submit locks!
                        eagainOnCol1.set(false);
                        final long locksBeforeWarm = pool.getSubmitLockCount();
                        final CountDownLatch doneWarm = new CountDownLatch(1);
                        window.of(ioReader, queue, null, w -> doneWarm.countDown(), false, 0, 256);
                        window.read(part, 256, 512, null, null);
                        Assert.assertEquals(0, doneWarm.getCount());
                        Assert.assertTrue(window.advance());
                        Assert.assertEquals(locksBeforeWarm, pool.getSubmitLockCount());
                        Assert.assertEquals(4, nowaitCalls.get());
                        Assert.assertTrue(queue.isWarmNonBlocking());
                        for (int r = 0; r < 256; r++) {
                            Assert.assertEquals(r + 257L, Unsafe.getLong(window.getDataAddress(0) + (long) r * Long.BYTES));
                            Assert.assertEquals((r + 257L) * 3L, Unsafe.getLong(window.getDataAddress(1) + (long) r * Long.BYTES));
                        }
                    } finally {
                        part.release();
                        pool.setNowaitReaderForTesting(null);
                    }
                } finally {
                    ioReader.clear();
                    queue.close();
                    tr.releaseFrameCursor();
                    Misc.free(snapshot);
                }
            }
        });
    }

    @Test
    public void testStaleInodeDetectedOnDeleteAndReplaceWhileAppendStaysCached() throws Exception {
        if (Os.isWindows()) {
            return;
        }
        assertMemoryLeak(() -> {
            final java.nio.file.Path target = java.nio.file.Path.of(root, "stale_inode.d");
            final java.nio.file.Path tmp = java.nio.file.Path.of(root, "stale_inode.d.tmp");
            Files.writeString(target, "01234567", StandardCharsets.UTF_8);

            final long buf = Unsafe.malloc(32, MemoryTag.NATIVE_DEFAULT);
            try (IoFdCache cache = new IoFdCache(8); Path p = new Path()) {
                p.of(target.toString());
                final IoFdCache.CachedFd v1 = cache.openOrAcquire(FF, p.$(), false, "t");
                final long v1Fd = v1.getFd();
                CairoException.rethrowCleanupFailure(v1.release(null));
                Assert.assertEquals(1, cache.getSize());

                // 1. In-place append keeps the same inode: cache MUST HIT and pread sees appended bytes immediately!
                Files.writeString(target, "89ABCDEF", StandardCharsets.UTF_8, StandardOpenOption.APPEND);
                final IoFdCache.CachedFd afterAppend = cache.tryAcquire(FF, p.$(), false);
                Assert.assertNotNull("in-place append must hit cached fd", afterAppend);
                Assert.assertEquals(v1Fd, afterAppend.getFd());
                Assert.assertEquals(16L, FF.read(afterAppend.getFd(), buf, 16, 0));
                Assert.assertEquals((byte) '8', Unsafe.getByte(buf + 8));
                Assert.assertEquals((byte) 'F', Unsafe.getByte(buf + 15));
                CairoException.rethrowCleanupFailure(afterAppend.release(null));

                // 2. Atomic replace with a new inode at same path: MUST detect mismatch, evict v1, and serve v2!
                Files.writeString(tmp, "ZZZZZZZZ", StandardCharsets.UTF_8);
                Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
                Assert.assertNull("replaced inode must not hit stale entry", cache.tryAcquire(FF, p.$(), false));
                Assert.assertEquals("stale entry must be evicted immediately", 0, cache.getSize());

                final IoFdCache.CachedFd v2 = cache.openOrAcquire(FF, p.$(), false, "t");
                Assert.assertEquals(8L, FF.read(v2.getFd(), buf, 8, 0));
                Assert.assertEquals((byte) 'Z', Unsafe.getByte(buf));
                CairoException.rethrowCleanupFailure(v2.release(null));
                Assert.assertEquals(1, cache.getSize());

                // 3. File deletion (ENOENT): MUST return null and evict entry cleanly!
                Files.delete(target);
                Assert.assertNull("deleted file must not hit cache", cache.tryAcquire(FF, p.$(), false));
                Assert.assertEquals(0, cache.getSize());
            } finally {
                Unsafe.free(buf, 32, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testTryAcquireStatExceptionReleasesRetainedFdWithoutLeak() throws Exception {
        if (Os.isWindows()) {
            return;
        }
        assertMemoryLeak(() -> {
            final java.nio.file.Path file = java.nio.file.Path.of(root, "stat_throw.d");
            Files.writeString(file, "stat_throw_data", StandardCharsets.UTF_8);
            final AtomicInteger closeCount = new AtomicInteger();
            final FilesFacade countingFf = new TestFilesFacadeImpl() {
                @Override
                public boolean close(long fd) {
                    closeCount.incrementAndGet();
                    return super.close(fd);
                }

                @Override
                public boolean isCachingSafe() {
                    return true;
                }
            };
            final AtomicLong nowUs = new AtomicLong(1_000_000L);
            try (IoFdCache cache = new IoFdCache(8, nowUs::get, 60_000L); Path realPath = new Path()) {
                realPath.of(file.toString());
                final IoFdCache.CachedFd initial = cache.openOrAcquire(countingFf, realPath.$(), false, "t");
                CairoException.rethrowCleanupFailure(initial.release(null));
                Assert.assertEquals(1, cache.getSize());

                // Advance clock to 55s (still within initial 60s TTL).
                nowUs.set(55_000_000L);

                // Throwing LPSZ delegates all Utf8Sequence comparisons to realPath so map lookup succeeds,
                // retain() runs and updates lastAccessUs to 55s, and only statMatchesIdentity() calls ptr().
                final LPSZ throwingPath = new LPSZ() {
                    @Override
                    public @NotNull CharSequence asAsciiCharSequence() {
                        return realPath.asAsciiCharSequence();
                    }

                    @Override
                    public byte byteAt(int index) {
                        return realPath.byteAt(index);
                    }

                    @Override
                    public int intAt(int offset) {
                        return realPath.intAt(offset);
                    }

                    @Override
                    public boolean isAscii() {
                        return realPath.isAscii();
                    }

                    @Override
                    public long longAt(int offset) {
                        return realPath.longAt(offset);
                    }

                    @Override
                    public long ptr() {
                        throw new RuntimeException("injected stat failure");
                    }

                    @Override
                    public short shortAt(int offset) {
                        return realPath.shortAt(offset);
                    }

                    @Override
                    public int size() {
                        return realPath.size();
                    }

                    @Override
                    public long zeroPaddedSixPrefix() {
                        return realPath.zeroPaddedSixPrefix();
                    }
                };
                final RuntimeException err = Assert.assertThrows(
                        RuntimeException.class,
                        () -> cache.tryAcquire(countingFf, throwingPath, false)
                );
                Assert.assertEquals("injected stat failure", err.getMessage());

                // At t=70s (past initial 1s + 60s, before 55s + 60s), surviving releaseInactive() proves
                // map lookup matched and executed retain() + lastAccessUs update before ptr() threw.
                nowUs.set(70_000_000L);
                Assert.assertFalse(cache.releaseInactive());
                Assert.assertEquals(1, cache.getSize());
                Assert.assertEquals(0, closeCount.get());

                // Proves the retained reference was released in catch: clear() drops the sole cache ref and closes FD.
                cache.clear();
                Assert.assertEquals(0, cache.getSize());
                Assert.assertEquals(1, closeCount.get());
            }
        });
    }

    @Test
    public void testWarmHitReusesFdAndSeparatesBufferedFromDirectKeys() throws Exception {
        assertMemoryLeak(() -> {
            final java.nio.file.Path file = java.nio.file.Path.of(root, "warm_reuse.d");
            Files.write(file, new byte[4096]);
            final long statBuf = Unsafe.malloc(ParquetFooterCache.FILE_IDENTITY_BYTES, MemoryTag.NATIVE_DEFAULT);
            try (IoFdCache cache = new IoFdCache(8); Path p = new Path()) {
                p.of(file.toString());
                // Buffered open -> miss, populates cache
                final IoFdCache.CachedFd b1 = cache.openOrAcquire(FF, p.$(), false, "t1", statBuf);
                final long b1Fd = b1.getFd();
                CairoException.rethrowCleanupFailure(b1.release(null));
                Assert.assertEquals(1, cache.getMisses());
                Assert.assertEquals(0, cache.getHits());

                // Second buffered open -> exact same FD on POSIX
                final IoFdCache.CachedFd b2 = cache.openOrAcquire(FF, p.$(), false, "t1", statBuf);
                if (!Os.isWindows()) {
                    Assert.assertEquals(b1Fd, b2.getFd());
                    Assert.assertEquals(1, cache.getHits());
                    Assert.assertEquals(1, cache.getMisses());
                    Assert.assertEquals(1, cache.getSize());
                }
                CairoException.rethrowCleanupFailure(b2.release(null));

                // Direct open on the exact same path -> MUST NOT collide with buffered key!
                final IoFdCache.CachedFd d1 = cache.openOrAcquire(FF, p.$(), true, "t1", statBuf);
                final long d1Fd = d1.getFd();
                Assert.assertNotEquals(b1Fd, d1Fd);
                CairoException.rethrowCleanupFailure(d1.release(null));
                if (!Os.isWindows()) {
                    Assert.assertEquals(2, cache.getSize());
                    final IoFdCache.CachedFd d2 = cache.tryAcquire(FF, p.$(), true, statBuf);
                    Assert.assertNotNull(d2);
                    Assert.assertEquals(d1Fd, d2.getFd());
                    CairoException.rethrowCleanupFailure(d2.release(null));
                }
            } finally {
                Unsafe.free(statBuf, ParquetFooterCache.FILE_IDENTITY_BYTES, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testZeroCapacityAndCustomFilesFacadeBypassCache() throws Exception {
        assertMemoryLeak(() -> {
            final java.nio.file.Path file = java.nio.file.Path.of(root, "bypass_cache.d");
            Files.writeString(file, "hello", StandardCharsets.UTF_8);

            // 1. maxEntries == 0 disables caching completely.
            try (IoFdCache disabled = new IoFdCache(0); Path p = new Path()) {
                p.of(file.toString());
                Assert.assertFalse(disabled.isEnabled(FF));
                Assert.assertNull(disabled.tryAcquire(FF, p.$(), false));
                final IoFdCache.CachedFd c = disabled.openOrAcquire(FF, p.$(), false, "t");
                Assert.assertEquals(0, disabled.getSize());
                CairoException.rethrowCleanupFailure(c.release(null));
            }

            // 2. Custom FilesFacade subclass (!isCachingSafe()) bypasses cache and propagates faults cleanly.
            final AtomicBoolean failOpen = new AtomicBoolean(false);
            final AtomicInteger openCalls = new AtomicInteger();
            final FilesFacade customFf = new TestFilesFacadeImpl() {
                @Override
                public long openRONoCache(LPSZ name) {
                    openCalls.incrementAndGet();
                    if (failOpen.get()) {
                        return -1;
                    }
                    return super.openRONoCache(name);
                }
            };
            Assert.assertFalse(customFf.isCachingSafe());
            try (IoFdCache cache = new IoFdCache(16); Path p = new Path()) {
                p.of(file.toString());
                Assert.assertFalse(cache.isEnabled(customFf));
                final IoFdCache.CachedFd c1 = cache.openOrAcquire(customFf, p.$(), false, "t");
                CairoException.rethrowCleanupFailure(c1.release(null));
                final IoFdCache.CachedFd c2 = cache.openOrAcquire(customFf, p.$(), false, "t");
                CairoException.rethrowCleanupFailure(c2.release(null));
                Assert.assertEquals(2, openCalls.get());
                Assert.assertEquals(0, cache.getSize());

                failOpen.set(true);
                final CairoException err = Assert.assertThrows(CairoException.class, () -> cache.openOrAcquire(customFf, p.$(), false, "t"));
                TestUtils.assertContains(err.getFlyweightMessage(), "could not open column file");
            }
        });
    }

    @Test
    public void testRandomAccessFadviseOnlyOnBufferedMissAndNeverForNativeOrDirect() throws Exception {
        assertMemoryLeak(() -> {
            final java.nio.file.Path pqFile = java.nio.file.Path.of(root, "fadvise_data.parquet");
            final java.nio.file.Path colFile = java.nio.file.Path.of(root, "fadvise_col.d");
            Files.write(pqFile, new byte[4096]);
            Files.write(colFile, new byte[4096]);

            final CopyOnWriteArrayList<long[]> fadviseCalls = new CopyOnWriteArrayList<>();
            final AtomicBoolean allowCache = new AtomicBoolean(true);
            final AtomicBoolean throwOnFadvise = new AtomicBoolean(false);
            final AtomicBoolean failCloseOnThrow = new AtomicBoolean(false);
            final AtomicLong lastOpenedFd = new AtomicLong(-1);
            final AtomicLong lastClosedFd = new AtomicLong(-1);

            final FilesFacade spyFf = new TestFilesFacadeImpl() {
                @Override
                public boolean close(long fd) {
                    lastClosedFd.set(fd);
                    final boolean closed = super.close(fd);
                    if (throwOnFadvise.get() && failCloseOnThrow.get()) {
                        return false;
                    }
                    return closed;
                }

                @Override
                public void fadvise(long fd, long offset, long len, int advise) {
                    fadviseCalls.add(new long[]{fd, offset, len, advise});
                    if (throwOnFadvise.get()) {
                        throw new RuntimeException("injected cache fadvise failure");
                    }
                    super.fadvise(fd, offset, len, advise);
                }

                @Override
                public boolean isCachingSafe() {
                    return allowCache.get();
                }

                @Override
                public long openRONoCache(LPSZ name) {
                    final long fd = super.openRONoCache(name);
                    lastOpenedFd.set(fd);
                    return fd;
                }
            };

            try (IoFdCache cache = new IoFdCache(8); Path p = new Path()) {
                // 1. Native column files (isRandomAccess=false across all overloads) NEVER call fadvise.
                p.of(colFile.toString());
                final IoFdCache.CachedFd n1 = cache.openOrAcquire(spyFf, p.$(), false, "t_native");
                CairoException.rethrowCleanupFailure(n1.release(null));
                final IoFdCache.CachedFd n2 = cache.openOrAcquire(spyFf, p.$(), false, "t_native", 0);
                CairoException.rethrowCleanupFailure(n2.release(null));
                final IoFdCache.CachedFd n3 = cache.openOrAcquire(spyFf, p.$(), true, "t_native", 0, false);
                CairoException.rethrowCleanupFailure(n3.release(null));
                Assert.assertEquals("native column opens must never call fadvise", 0, fadviseCalls.size());

                // 2. Buffered random-access (Parquet) calls fadvise(fd, 0, 0, POSIX_FADV_RANDOM) ONCE on miss,
                //    and zero extra times on warm hits; direct_io never calls fadvise.
                p.of(pqFile.toString());
                final IoFdCache.CachedFd pq1 = cache.openOrAcquire(spyFf, p.$(), false, "t_pq", 0, true);
                final long pqFd1 = pq1.getFd();
                CairoException.rethrowCleanupFailure(pq1.release(null));
                Assert.assertEquals(1, fadviseCalls.size());
                Assert.assertEquals(pqFd1, fadviseCalls.get(0)[0]);
                Assert.assertEquals(0L, fadviseCalls.get(0)[1]);
                Assert.assertEquals(0L, fadviseCalls.get(0)[2]);
                Assert.assertEquals(io.questdb.std.Files.POSIX_FADV_RANDOM, fadviseCalls.get(0)[3]);

                if (!Os.isWindows()) {
                    final IoFdCache.CachedFd pqHit = cache.openOrAcquire(spyFf, p.$(), false, "t_pq", 0, true);
                    Assert.assertEquals(pqFd1, pqHit.getFd());
                    CairoException.rethrowCleanupFailure(pqHit.release(null));
                    Assert.assertEquals("warm cache hit must not repeat fadvise", 1, fadviseCalls.size());

                    final IoFdCache.CachedFd pqTry = cache.tryAcquire(spyFf, p.$(), false);
                    Assert.assertNotNull(pqTry);
                    Assert.assertEquals(pqFd1, pqTry.getFd());
                    CairoException.rethrowCleanupFailure(pqTry.release(null));
                    Assert.assertEquals(1, fadviseCalls.size());

                    // After eviction, a fresh miss opens a new fd and advises POSIX_FADV_RANDOM once.
                    Assert.assertEquals(1, cache.evictTable("t_pq"));
                    final IoFdCache.CachedFd pqAfterEvict = cache.openOrAcquire(spyFf, p.$(), false, "t_pq", 0, true);
                    final long pqFd2 = pqAfterEvict.getFd();
                    CairoException.rethrowCleanupFailure(pqAfterEvict.release(null));
                    Assert.assertEquals(2, fadviseCalls.size());
                    Assert.assertEquals(pqFd2, fadviseCalls.get(1)[0]);
                    Assert.assertEquals(io.questdb.std.Files.POSIX_FADV_RANDOM, fadviseCalls.get(1)[3]);
                }

                final int callsBeforeDirect = fadviseCalls.size();
                final IoFdCache.CachedFd pqDirect = cache.openOrAcquire(spyFf, p.$(), true, "t_pq", 0, true);
                CairoException.rethrowCleanupFailure(pqDirect.release(null));
                Assert.assertEquals("direct_io random-access open must not call fadvise", callsBeforeDirect, fadviseCalls.size());
            }

            // 3. When caching is disabled (maxEntries == 0 or !isCachingSafe()), buffered random-access
            //    STILL calls fadvise on every open, and native still never calls it.
            fadviseCalls.clear();
            try (IoFdCache disabled = new IoFdCache(0); Path p = new Path()) {
                p.of(pqFile.toString());
                final IoFdCache.CachedFd c1 = disabled.openOrAcquire(spyFf, p.$(), false, "t", 0, true);
                final long fd1 = c1.getFd();
                CairoException.rethrowCleanupFailure(c1.release(null));
                final IoFdCache.CachedFd c2 = disabled.openOrAcquire(spyFf, p.$(), false, "t", 0, true);
                final long fd2 = c2.getFd();
                CairoException.rethrowCleanupFailure(c2.release(null));
                Assert.assertEquals(2, fadviseCalls.size());
                Assert.assertEquals(fd1, fadviseCalls.get(0)[0]);
                Assert.assertEquals(fd2, fadviseCalls.get(1)[0]);

                p.of(colFile.toString());
                final IoFdCache.CachedFd nativeDisabled = disabled.openOrAcquire(spyFf, p.$(), false, "t", 0, false);
                CairoException.rethrowCleanupFailure(nativeDisabled.release(null));
                Assert.assertEquals(2, fadviseCalls.size());
            }

            fadviseCalls.clear();
            allowCache.set(false);
            try (IoFdCache uncached = new IoFdCache(8); Path p = new Path()) {
                Assert.assertFalse(uncached.isEnabled(spyFf));
                p.of(pqFile.toString());
                final IoFdCache.CachedFd u1 = uncached.openOrAcquire(spyFf, p.$(), false, "t", 0, true);
                final long uFd1 = u1.getFd();
                CairoException.rethrowCleanupFailure(u1.release(null));
                final IoFdCache.CachedFd u2 = uncached.openOrAcquire(spyFf, p.$(), false, "t", 0, true);
                final long uFd2 = u2.getFd();
                CairoException.rethrowCleanupFailure(u2.release(null));
                Assert.assertEquals(0, uncached.getSize());
                Assert.assertEquals(2, fadviseCalls.size());
                Assert.assertEquals(uFd1, fadviseCalls.get(0)[0]);
                Assert.assertEquals(io.questdb.std.Files.POSIX_FADV_RANDOM, fadviseCalls.get(0)[3]);
                Assert.assertEquals(uFd2, fadviseCalls.get(1)[0]);
                Assert.assertEquals(io.questdb.std.Files.POSIX_FADV_RANDOM, fadviseCalls.get(1)[3]);

                p.of(colFile.toString());
                final IoFdCache.CachedFd nativeUncached = uncached.openOrAcquire(spyFf, p.$(), false, "t", 0, false);
                CairoException.rethrowCleanupFailure(nativeUncached.release(null));
                Assert.assertEquals(0, uncached.getSize());
                Assert.assertEquals(2, fadviseCalls.size());
            } finally {
                allowCache.set(true);
            }

            // 4. Fault injection: if fadvise throws, opened fd is closed (folding close failure if close
            //    also fails), misses is not incremented, cache stays empty, and next open succeeds cleanly.
            try (IoFdCache faultCache = new IoFdCache(8); Path p = new Path()) {
                p.of(pqFile.toString());
                for (boolean failClose : new boolean[]{false, true}) {
                    lastOpenedFd.set(-1);
                    lastClosedFd.set(-1);
                    throwOnFadvise.set(true);
                    failCloseOnThrow.set(failClose);
                    try {
                        final RuntimeException err = Assert.assertThrows(
                                RuntimeException.class,
                                () -> faultCache.openOrAcquire(spyFf, p.$(), false, "t_fault", 0, true)
                        );
                        Assert.assertEquals("injected cache fadvise failure", err.getMessage());
                        Assert.assertTrue(lastOpenedFd.get() >= 0);
                        Assert.assertEquals(lastOpenedFd.get(), lastClosedFd.get());
                        Assert.assertEquals(0, faultCache.getMisses());
                        Assert.assertEquals(0, faultCache.getSize());
                        if (failClose) {
                            Assert.assertEquals(1, err.getSuppressed().length);
                            Assert.assertTrue(err.getSuppressed()[0] instanceof CairoException);
                            TestUtils.assertContains(((CairoException) err.getSuppressed()[0]).getFlyweightMessage(), "could not close column file");
                        } else {
                            Assert.assertEquals(0, err.getSuppressed().length);
                        }
                    } finally {
                        throwOnFadvise.set(false);
                        failCloseOnThrow.set(false);
                    }
                }
                final IoFdCache.CachedFd recovered = faultCache.openOrAcquire(spyFf, p.$(), false, "t_fault", 0, true);
                CairoException.rethrowCleanupFailure(recovered.release(null));
                Assert.assertEquals(1, faultCache.getMisses());
            }
        });
    }
}
