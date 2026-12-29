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

package io.questdb.test.cairo.pool;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoError;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.EntryUnavailableException;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableReaderMetadata;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TxnScoreboard;
import io.questdb.cairo.pool.PoolListener;
import io.questdb.cairo.pool.ReaderPool;
import io.questdb.cairo.pool.ex.EntryLockedException;
import io.questdb.cairo.pool.ex.PoolClosedException;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.mp.SOCountDownLatch;
import io.questdb.std.CharSequenceObjHashMap;
import io.questdb.std.Chars;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.cairo.TableModel;
import io.questdb.test.cairo.TestFilesFacade;
import io.questdb.test.cairo.TestTableReaderRecordCursor;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.Map;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.fail;

@SuppressWarnings("CallToPrintStackTrace")
public class ReaderPoolTest extends AbstractCairoTest {
    private TableToken uTableToken;

    @Before
    public void setUpInstance() {
        TableModel model = new TableModel(configuration, "u", PartitionBy.NONE).col("ts", ColumnType.DATE);
        AbstractCairoTest.create(model);
        uTableToken = engine.verifyTableName("u");
    }

    @Test
    public void testAllocate() throws Exception {
        assertWithPool(pool -> {
            // has to be less than the available entries in the pool, default is 160
            final int numOfThreads = 50;

            final java.util.concurrent.ConcurrentHashMap<Integer, Throwable> errors = new ConcurrentHashMap<>();
            final CyclicBarrier start = new CyclicBarrier(numOfThreads);
            final SOCountDownLatch end = new SOCountDownLatch(numOfThreads);
            final AtomicInteger readerCount = new AtomicInteger();

            for (int i = 0; i < numOfThreads; i++) {
                final int threadIndex = i;
                new Thread(() -> {
                    TestUtils.await(start);
                    try {
                        try (TableReader ignored = pool.get(uTableToken)) {
                            readerCount.incrementAndGet();
                        }
                    } catch (Throwable th) {
                        errors.put(threadIndex, th);
                    } finally {
                        Path.clearThreadLocals();
                    }
                    end.countDown();
                }).start();
            }
            end.await();

            if (!errors.isEmpty()) {
                for (Map.Entry<Integer, Throwable> entry : errors.entrySet()) {
                    LOG.error().$("Error in thread [id=").$(entry.getKey()).$("] ").$(entry.getValue()).$();
                }
                fail("Error in threads");
            }

            Assert.assertEquals(numOfThreads, readerCount.get());
        });
    }

    @Test
    public void testAllocateAndClear() throws Exception {
        assertWithPool(pool -> {
            int n = 2;
            final CyclicBarrier barrier = new CyclicBarrier(n);
            final CountDownLatch halt = new CountDownLatch(n);
            final AtomicInteger errors = new AtomicInteger();
            final AtomicInteger readerCount = new AtomicInteger();

            new Thread(() -> {
                try {
                    for (int i = 0; i < 1000; i++) {
                        try (TableReader ignored = pool.get(uTableToken)) {
                            readerCount.incrementAndGet();
                        } catch (EntryUnavailableException ignored) {
                        }

                        if (i == 1) {
                            barrier.await();
                        }
                        Os.pause();
                    }
                } catch (Exception e) {
                    e.printStackTrace();
                    errors.incrementAndGet();
                } finally {
                    Path.clearThreadLocals();
                    halt.countDown();
                }
            }).start();

            new Thread(() -> {
                try {
                    barrier.await();

                    for (int i = 0; i < 1000; i++) {
                        pool.releaseInactive();
                        Os.pause();
                    }
                } catch (Exception e) {
                    e.printStackTrace();
                    errors.incrementAndGet();
                } finally {
                    Path.clearThreadLocals();
                    halt.countDown();
                }
            }).start();

            halt.await();

            Assert.assertTrue(readerCount.get() > 0);
            Assert.assertEquals(0, errors.get());
        });
    }

    @Test
    public void testBasicCharSequence() throws Exception {
        TableModel model = new TableModel(configuration, "x", PartitionBy.NONE).col("ts", ColumnType.DATE);
        AbstractCairoTest.create(model);
        sink.clear();
        sink.put("x");
        TableToken xTableToken = engine.verifyTableName(sink);
        assertWithPool(pool -> {
            sink.clear();
            sink.put("x");

            TableReader reader1 = pool.get(engine.verifyTableName(sink));
            Assert.assertNotNull(reader1);
            reader1.close();

            // mutate sink
            sink.clear();
            sink.put("y");

            try (TableReader reader2 = pool.get(xTableToken)) {
                Assert.assertSame(reader1, reader2);
            }
        });
    }

    @Test
    public void testCloseAndExpelClosesResourcesWhenGoPassiveThrows() throws Exception {
        execute("CREATE TABLE fp AS (SELECT timestamp_sequence('2024-01-01', 3_600_000_000L) ts, x v FROM long_sequence(48)) TIMESTAMP(ts) PARTITION BY DAY");
        final TableToken tableToken = engine.verifyTableName("fp");
        final AtomicBoolean isArmed = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public void munmap(long address, long size, int memoryTag) {
                if (isArmed.compareAndSet(true, false)) {
                    throw CairoException.critical(0).put("injected munmap failure");
                }
                super.munmap(address, size, memoryTag);
            }
        };
        assertWithPool(pool -> {
            final ReaderPool.R reader = pool.get(tableToken);
            Assert.assertEquals(2, reader.getPartitionCount());
            reader.openPartition(0);
            reader.openPartition(1);
            isArmed.set(true);
            try {
                reader.closeAndExpel();
                Assert.fail();
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "injected munmap failure");
            }
            Assert.assertFalse(reader.isOpen());
            Assert.assertFalse(reader.isActive());
            Assert.assertEquals(0, pool.getBusyCount());

            try (ReaderPool.R next = pool.get(tableToken)) {
                Assert.assertNotSame(reader, next);
                Assert.assertEquals(48, next.size());
                // A late close on the expelled reader must be a no-op and leave next intact.
                reader.close();
                Assert.assertTrue(next.isOpen());
                Assert.assertTrue(next.isActive());
                Assert.assertEquals(1, pool.getBusyCount());
            }
            Assert.assertEquals(0, pool.getBusyCount());
        }, new DefaultTestCairoConfiguration(root) {
            @Override
            public @NotNull FilesFacade getFilesFacade() {
                return ff;
            }

            @Override
            public int getInactiveReaderMaxOpenPartitions() {
                return 1;
            }
        });
    }

    @Test
    public void testCloseAndExpelDetachedReaderPreservesRefCount() throws Exception {
        assertWithPool(pool -> {
            ReaderPool.R reader = pool.get(uTableToken);
            pool.detach(reader);
            pool.incDetachedRefCount(reader);
            Assert.assertEquals(1, pool.getDetachedRefCount(reader));

            reader.closeAndExpel();
            Assert.assertTrue(reader.isOpen());
            Assert.assertEquals(0, pool.getDetachedRefCount(reader));
            Assert.assertEquals(1, pool.getBusyCount());

            pool.attach(reader);
            reader.close();
            Assert.assertEquals(0, pool.getBusyCount());
        });
    }

    @Test
    public void testCloseAndExpelDetachesReaderFromPool() throws Exception {
        assertWithPool(pool -> {
            ReaderPool.R reader1 = pool.get(uTableToken);
            Assert.assertEquals(1, pool.getBusyCount());
            Assert.assertTrue(reader1.isOpen());

            reader1.closeAndExpel();
            Assert.assertFalse(reader1.isOpen());
            Assert.assertFalse(reader1.isActive());
            Assert.assertEquals(0, pool.getBusyCount());

            try (ReaderPool.R reader2 = pool.get(uTableToken)) {
                Assert.assertNotSame(reader1, reader2);
                Assert.assertEquals(1, pool.getBusyCount());

                // A late close on the expelled reader must be a no-op and leave reader2 intact.
                reader1.close();
                Assert.assertEquals(1, pool.getBusyCount());
                Assert.assertTrue(reader2.isOpen());
                Assert.assertTrue(reader2.isActive());
            }
            Assert.assertEquals(0, pool.getBusyCount());
        });
    }

    @Test
    public void testCloseAndExpelRetryWhenBothGoPassiveAndTeardownThrow() throws Exception {
        execute("CREATE TABLE fp AS (SELECT timestamp_sequence('2024-01-01', 3_600_000_000L) ts, x v FROM long_sequence(48)) TIMESTAMP(ts) PARTITION BY DAY");
        final TableToken tableToken = engine.verifyTableName("fp");
        final AtomicBoolean isFailing = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public void munmap(long address, long size, int memoryTag) {
                if (isFailing.get()) {
                    throw CairoException.critical(0).put("injected munmap failure");
                }
                super.munmap(address, size, memoryTag);
            }
        };
        assertWithPool(pool -> {
            final ReaderPool.R failed = pool.get(tableToken);
            failed.openPartition(0);
            failed.openPartition(1);
            isFailing.set(true);
            try {
                failed.closeAndExpel();
                Assert.fail();
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "injected munmap failure");
                Assert.assertEquals(1, e.getSuppressed().length);
            } finally {
                isFailing.set(false);
            }
            Assert.assertTrue(failed.isOpen());
            Assert.assertFalse(failed.isActive());
            Assert.assertEquals(0, pool.getBusyCount());

            try (ReaderPool.R borrowed = pool.get(tableToken)) {
                Assert.assertNotSame(failed, borrowed);
                Assert.assertEquals(failed.getIndex(), borrowed.getIndex());
                Assert.assertEquals(1, pool.getBusyCount());

                // Retrying close on the expelled reader must finish teardown without affecting borrowed.
                failed.close();
                Assert.assertFalse(failed.isOpen());
                Assert.assertEquals(1, pool.getBusyCount());
                Assert.assertTrue(borrowed.isOpen());
                Assert.assertEquals(48, borrowed.size());
            }
            Assert.assertEquals(0, pool.getBusyCount());
        }, new DefaultTestCairoConfiguration(root) {
            @Override
            public @NotNull FilesFacade getFilesFacade() {
                return ff;
            }

            @Override
            public int getInactiveReaderMaxOpenPartitions() {
                return 1;
            }
        });
    }

    @Test
    public void testCloseAndExpelPromotesTeardownErrorOverGoPassiveAndConstructorFoldsCloseFailure() throws Exception {
        execute("CREATE TABLE fp_expel (s SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO fp_expel VALUES ('a', 1, '2024-01-01T00:00:00.000000Z'), ('b', 2, '2024-01-02T00:00:00.000000Z')");
        final TableToken tableToken = engine.verifyTableName("fp_expel");
        final AtomicBoolean isGoPassiveFailing = new AtomicBoolean();
        final AtomicBoolean isMetaErrorFailing = new AtomicBoolean();
        final AtomicBoolean isTxnOpenFailing = new AtomicBoolean();
        final AtomicBoolean isCtorCloseErrorFailing = new AtomicBoolean();
        final AtomicBoolean isCtorCloseNonErrorFailing = new AtomicBoolean();
        final ConcurrentHashMap<Long, String> openFds = new ConcurrentHashMap<>();
        final ConcurrentHashMap<Long, String> mappedAddrs = new ConcurrentHashMap<>();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                final String path = openFds.remove(fd);
                final boolean isClosed = super.close(fd);
                if (isCtorCloseErrorFailing.get() && path != null && path.endsWith(TableUtils.META_FILE_NAME)
                        && isCalledFrom("TableReader.closeAndFold")
                        && isCtorCloseErrorFailing.compareAndSet(true, false)) {
                    throw new CairoError("injected constructor rollback Error");
                }
                if (isCtorCloseNonErrorFailing.get() && path != null && path.endsWith(TableUtils.COLUMN_VERSION_FILE_NAME)
                        && isCalledFrom("TableReader.closeAndFold")
                        && isCtorCloseNonErrorFailing.compareAndSet(true, false)) {
                    throw CairoException.critical(0).put("injected copy constructor rollback non-error");
                }
                return isClosed;
            }

            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                final long addr = super.mmap(fd, len, offset, flags, memoryTag);
                final String path = openFds.get(fd);
                if (addr != -1 && path != null) {
                    mappedAddrs.put(addr, path);
                }
                return addr;
            }

            @Override
            public void munmap(long address, long size, int memoryTag) {
                final String path = mappedAddrs.get(address);
                if (isGoPassiveFailing.get() && isCalledFrom("TableReader.goPassive")
                        && isGoPassiveFailing.compareAndSet(true, false)) {
                    throw CairoException.critical(0).put("injected closeAndExpel goPassive failure");
                }
                if (isMetaErrorFailing.get() && path != null && path.endsWith(TableUtils.META_FILE_NAME)
                        && isCalledFrom("TableReaderMetadata.close")
                        && isMetaErrorFailing.compareAndSet(true, false)) {
                    throw new CairoError("injected closeAndExpel teardown Error");
                }
                mappedAddrs.remove(address);
                super.munmap(address, size, memoryTag);
            }

            @Override
            public long openRO(LPSZ name) {
                if (isTxnOpenFailing.get() && Utf8s.endsWithAscii(name, TableUtils.TXN_FILE_NAME)
                        && isTxnOpenFailing.compareAndSet(true, false)) {
                    return -1;
                }
                final long fd = super.openRO(name);
                if (fd > -1) {
                    openFds.put(fd, name.asAsciiCharSequence().toString());
                }
                return fd;
            }
        };

        final CairoConfiguration customConfig = new DefaultTestCairoConfiguration(root) {
            @Override
            public @NotNull FilesFacade getFilesFacade() {
                return ff;
            }

            @Override
            public int getInactiveReaderMaxOpenPartitions() {
                return 1;
            }
        };

        assertWithPool(pool -> {
            // Case 1: closeAndExpel() -> TableReader.close0(true) promotes teardown CairoError over
            // goPassive()'s non-Error CairoException and retains failed _meta for retry close.
            final ReaderPool.R reader = pool.get(tableToken);
            reader.openPartition(0);
            reader.openPartition(1);
            isGoPassiveFailing.set(true);
            isMetaErrorFailing.set(true);
            try {
                reader.closeAndExpel();
                Assert.fail("expected CairoError promoted from TableReader.close0(true)");
            } catch (CairoError expected) {
                TestUtils.assertContains(expected.getFlyweightMessage(), "injected closeAndExpel teardown Error");
                Assert.assertEquals(1, expected.getSuppressed().length);
                TestUtils.assertContains(((CairoException) expected.getSuppressed()[0]).getFlyweightMessage(),
                        "injected closeAndExpel goPassive failure");
            } finally {
                isGoPassiveFailing.set(false);
                isMetaErrorFailing.set(false);
            }
            Assert.assertTrue(reader.isOpen());
            reader.close();
            Assert.assertFalse(reader.isOpen());
            Assert.assertTrue("all fds must be closed after retry: " + openFds.values(), openFds.isEmpty());

            // Case 2: Standard TableReader.<init> failing while rollback close() throws Error must
            // promote the rollback Error, suppress the primary open failure, and free tempMem8b.
            final long readerMemBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TABLE_READER);
            isTxnOpenFailing.set(true);
            isCtorCloseErrorFailing.set(true);
            try {
                //noinspection resource
                new TableReader(0, customConfig, tableToken, engine.getTxnScoreboardPool(), null, messageBus, null);
                Assert.fail("expected CairoError from TableReader.<init> rollback");
            } catch (CairoError expected) {
                TestUtils.assertContains(expected.getFlyweightMessage(), "injected constructor rollback Error");
                Assert.assertEquals(1, expected.getSuppressed().length);
                Assert.assertTrue(expected.getSuppressed()[0] instanceof CairoException);
                Assert.assertFalse(isTxnOpenFailing.get());
                Assert.assertFalse(isCtorCloseErrorFailing.get());
            } finally {
                isTxnOpenFailing.set(false);
                isCtorCloseErrorFailing.set(false);
            }
            Assert.assertEquals("failed constructor must free tempMem8b even when rollback close throws",
                    readerMemBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TABLE_READER));

            // Case 3: Copy TableReader.<init> failing while rollback close() throws non-Error must
            // preserve the primary open failure, suppress rollback failure, and free tempMem8b.
            try (TableReader srcReader = new TableReader(0, customConfig, tableToken, engine.getTxnScoreboardPool(), null, messageBus, null)) {
                final long copyMemBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TABLE_READER);
                isTxnOpenFailing.set(true);
                isCtorCloseNonErrorFailing.set(true);
                try {
                    //noinspection resource
                    new TableReader(1, customConfig, srcReader, engine.getTxnScoreboardPool(), null, messageBus, null);
                    Assert.fail("expected CairoException from copy TableReader.<init>");
                } catch (CairoException expected) {
                    Assert.assertEquals(1, expected.getSuppressed().length);
                    TestUtils.assertContains(((CairoException) expected.getSuppressed()[0]).getFlyweightMessage(),
                            "injected copy constructor rollback non-error");
                    Assert.assertFalse(isTxnOpenFailing.get());
                    Assert.assertFalse(isCtorCloseNonErrorFailing.get());
                } finally {
                    isTxnOpenFailing.set(false);
                    isCtorCloseNonErrorFailing.set(false);
                }
                Assert.assertEquals("failed copy constructor must free tempMem8b even when rollback close throws",
                        copyMemBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TABLE_READER));
            }
            Assert.assertTrue("all fds must be closed after constructor rollback tests: " + openFds.values(), openFds.isEmpty());
        }, customConfig);
    }

    @Test
    public void testCloseIsolatesMetadataFailureAndPromotesError() throws Exception {
        execute("CREATE TABLE fp_iso (s SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO fp_iso VALUES ('a', 1, '2024-01-01T00:00:00.000000Z'), ('b', 2, '2024-01-02T00:00:00.000000Z')");
        final TableToken tableToken = engine.verifyTableName("fp_iso");
        final AtomicBoolean isMetaMunmapFailing = new AtomicBoolean();
        final AtomicBoolean isGoPassiveMunmapFailing = new AtomicBoolean();
        final AtomicBoolean isMetaMunmapErrorFailing = new AtomicBoolean();
        final ConcurrentHashMap<Long, String> openFds = new ConcurrentHashMap<>();
        final ConcurrentHashMap<Long, String> mappedAddrs = new ConcurrentHashMap<>();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                openFds.remove(fd);
                return super.close(fd);
            }

            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                final long addr = super.mmap(fd, len, offset, flags, memoryTag);
                final String path = openFds.get(fd);
                if (addr != -1 && path != null) {
                    mappedAddrs.put(addr, path);
                }
                return addr;
            }

            @Override
            public void munmap(long address, long size, int memoryTag) {
                final String path = mappedAddrs.get(address);
                if (isMetaMunmapFailing.get() && path != null && path.endsWith(TableUtils.META_FILE_NAME)
                        && isCalledFrom("TableReaderMetadata.close")
                        && isMetaMunmapFailing.compareAndSet(true, false)) {
                    throw CairoException.critical(0).put("injected reader metadata munmap failure");
                }
                if (isGoPassiveMunmapFailing.get() && isCalledFrom("TableReader.goPassive")
                        && isGoPassiveMunmapFailing.compareAndSet(true, false)) {
                    throw CairoException.critical(0).put("injected goPassive non-error failure");
                }
                if (isMetaMunmapErrorFailing.get() && path != null && path.endsWith(TableUtils.META_FILE_NAME)
                        && isCalledFrom("TableReaderMetadata.close")
                        && isMetaMunmapErrorFailing.compareAndSet(true, false)) {
                    throw new CairoError("injected closeWithoutGoPassive metadata Error");
                }
                mappedAddrs.remove(address);
                super.munmap(address, size, memoryTag);
            }

            @Override
            public long openRO(LPSZ name) {
                final long fd = super.openRO(name);
                if (fd > -1) {
                    openFds.put(fd, name.asAsciiCharSequence().toString());
                }
                return fd;
            }
        };

        assertWithPool(pool -> {
            // Case 1: TableReader.close0() when metadata.close() throws on munmap must still close txFile,
            // columns, symbolMapReaders, txnScoreboard, path, and columnVersionReader immediately, while keeping
            // isOpen() == true so retry finishes metadata and tempMem8b without double-closing txnScoreboard.
            final ReaderPool.R reader = pool.get(tableToken);
            reader.openPartition(0);
            reader.openPartition(1);
            reader.getSymbolMapReader(0).valueOf(0);
            isMetaMunmapFailing.set(true);
            try {
                reader.closeAndExpel();
                Assert.fail("expected CairoException from TableReaderMetadata.close()");
            } catch (CairoException expected) {
                TestUtils.assertContains(expected.getFlyweightMessage(), "injected reader metadata munmap failure");
                Assert.assertFalse("metadata munmap fault must have fired", isMetaMunmapFailing.get());
            } finally {
                isMetaMunmapFailing.set(false);
            }
            Assert.assertTrue("reader must remain open for retry while metadata is still mapped", reader.isOpen());
            Assert.assertFalse("reader must no longer hold active txn", reader.isActive());
            Assert.assertEquals(0, pool.getBusyCount());
            // All non-metadata fds (txFile, columns, _cv, symbol map) must already be closed.
            for (String openPath : openFds.values()) {
                Assert.assertTrue(
                        "only _meta fd may remain open after metadata close failure, found: " + openPath,
                        openPath.endsWith(TableUtils.META_FILE_NAME)
                );
            }
            // Retry finishes metadata and tempMem8b without double-decrementing txnScoreboard.
            reader.close();
            Assert.assertFalse(reader.isOpen());
            Assert.assertTrue("all fds must be closed after retry: " + openFds.values(), openFds.isEmpty());

            // Case 2: ReaderPool.R.close() where goPassive() throws non-Error CairoException and
            // closeWithoutGoPassive() throws CairoError must promote CairoError with goPassive()'s exception
            // suppressed, expel the reader, and allow retry close to release remaining resources cleanly.
            final ReaderPool.R reader2 = pool.get(tableToken);
            reader2.openPartition(0);
            reader2.openPartition(1);
            isGoPassiveMunmapFailing.set(true);
            isMetaMunmapErrorFailing.set(true);
            try {
                reader2.close();
                Assert.fail("expected CairoError promoted from ReaderPool.R.close()");
            } catch (CairoError expected) {
                TestUtils.assertContains(expected.getFlyweightMessage(), "injected closeWithoutGoPassive metadata Error");
                Assert.assertEquals("goPassive failure must be suppressed under Error", 1, expected.getSuppressed().length);
                TestUtils.assertContains(((CairoException) expected.getSuppressed()[0]).getFlyweightMessage(), "injected goPassive non-error failure");
                Assert.assertFalse("goPassive fault must have fired", isGoPassiveMunmapFailing.get());
                Assert.assertFalse("metadata Error fault must have fired", isMetaMunmapErrorFailing.get());
            } finally {
                isGoPassiveMunmapFailing.set(false);
                isMetaMunmapErrorFailing.set(false);
            }
            Assert.assertEquals(0, pool.getBusyCount());
            reader2.close();
            Assert.assertFalse(reader2.isOpen());
            Assert.assertTrue("all fds must be closed after Case 2 retry: " + openFds.values(), openFds.isEmpty());

            // Verify scoreboard and pool remain healthy for subsequent readers.
            try (ReaderPool.R fresh = pool.get(tableToken)) {
                Assert.assertEquals(2, fresh.size());
            }
        }, new DefaultTestCairoConfiguration(root) {
            @Override
            public @NotNull FilesFacade getFilesFacade() {
                return ff;
            }

            @Override
            public int getInactiveReaderMaxOpenPartitions() {
                return 1;
            }
        });
    }

    @Test
    public void testCloseRetriesColumnVersionReaderAfterTempMemFreed() throws Exception {
        execute("CREATE TABLE fp_cv (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO fp_cv VALUES (1, '2024-01-01T00:00:00.000000Z')");
        final TableToken tableToken = engine.verifyTableName("fp_cv");
        final AtomicBoolean isCvMunmapFailing = new AtomicBoolean();
        final AtomicBoolean isOpenDuringCvMunmap = new AtomicBoolean(true);
        final AtomicReference<TableReader> targetReader = new AtomicReference<>();
        final ConcurrentHashMap<Long, String> openFds = new ConcurrentHashMap<>();
        final ConcurrentHashMap<Long, String> mappedAddrs = new ConcurrentHashMap<>();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                openFds.remove(fd);
                return super.close(fd);
            }

            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                final long addr = super.mmap(fd, len, offset, flags, memoryTag);
                final String path = openFds.get(fd);
                if (addr != -1 && path != null) {
                    mappedAddrs.put(addr, path);
                }
                return addr;
            }

            @Override
            public void munmap(long address, long size, int memoryTag) {
                final String path = mappedAddrs.get(address);
                if (isCvMunmapFailing.get() && path != null && path.endsWith(TableUtils.COLUMN_VERSION_FILE_NAME)
                        && isCvMunmapFailing.compareAndSet(true, false)) {
                    final TableReader r = targetReader.get();
                    isOpenDuringCvMunmap.set(r != null && r.isOpen());
                    throw CairoException.critical(0).put("injected _cv munmap failure after freeTempMem");
                }
                mappedAddrs.remove(address);
                super.munmap(address, size, memoryTag);
            }

            @Override
            public long openRO(LPSZ name) {
                final long fd = super.openRO(name);
                if (fd > -1) {
                    openFds.put(fd, name.asAsciiCharSequence().toString());
                }
                return fd;
            }
        };

        assertWithPool(pool -> {
            final ReaderPool.R reader = pool.get(tableToken);
            targetReader.set(reader);
            reader.openPartition(0);
            isCvMunmapFailing.set(true);
            try {
                reader.closeAndExpel();
                Assert.fail("expected CairoException from columnVersionReader.close()");
            } catch (CairoException expected) {
                TestUtils.assertContains(expected.getFlyweightMessage(), "injected _cv munmap failure after freeTempMem");
                Assert.assertFalse("cv munmap fault must have fired", isCvMunmapFailing.get());
            } finally {
                isCvMunmapFailing.set(false);
            }
            // Concurrent refresh-disposal contract: isOpen() was false when _cv munmap began.
            Assert.assertFalse("isOpen() must be false while _cv munmap starts", isOpenDuringCvMunmap.get());
            // Retry contract: once _cv close fails, reader remains retry-open until _cv closes cleanly.
            Assert.assertTrue("reader must report isOpen() == true while _cv teardown is pending", reader.isOpen());
            Assert.assertTrue("columnVersionReader must still be open for retry", reader.getColumnVersionReader().isOpen());
            for (String openPath : openFds.values()) {
                Assert.assertTrue("only _cv fd may remain open, found: " + openPath,
                        openPath.endsWith(TableUtils.COLUMN_VERSION_FILE_NAME));
            }
            reader.close();
            Assert.assertFalse(reader.isOpen());
            Assert.assertFalse(reader.getColumnVersionReader().isOpen());
            Assert.assertTrue("all fds must be closed after retry: " + openFds.values(), openFds.isEmpty());
        }, new DefaultTestCairoConfiguration(root) {
            @Override
            public @NotNull FilesFacade getFilesFacade() {
                return ff;
            }
        });
    }

    @Test
    public void testCloseReaderWhenPoolClosed() throws Exception {
        assertWithPool(pool -> {
            TableReader reader = pool.get(uTableToken);
            Assert.assertNotNull(reader);
            try {
                pool.close();
                Assert.fail();
            } catch (CairoException ex) {
                TestUtils.assertContains(ex.getFlyweightMessage(),
                        "table is left behind on pool shutdown [table=" + reader.getTableToken().getDirName() + "]");
            }
            Assert.assertTrue(reader.isOpen());
            reader.close();
            reader.close();
        });
    }

    @Test
    public void testCloseWithActiveReader() throws Exception {
        assertWithPool(pool -> {
            TableReader reader = pool.get(uTableToken);
            Assert.assertNotNull(reader);
            try {
                pool.close();
                Assert.fail();
            } catch (CairoException ex) {
                TestUtils.assertContains(ex.getFlyweightMessage(), "is left behind");
            }

            Assert.assertTrue(reader.isOpen());
            reader.close();
            Assert.assertFalse(reader.isOpen());
        });
    }

    @Test
    public void testCloseWithInactiveReader() throws Exception {
        assertWithPool(pool -> {
            TableReader reader = pool.get(uTableToken);
            Assert.assertNotNull(reader);
            reader.close();
            Assert.assertTrue(reader.isOpen());
            pool.close();
            Assert.assertFalse(reader.isOpen());
        });
    }

    @Test
    public void testConcurrentGetAndGetCopyOfFuzz() throws Exception {
        final int readerThreadCount = 4;
        final int readerIterations = 200;
        final int writerIterations = 50;
        final int writerBatchSize = 10;
        final String tableName = "test";

        final Rnd seedRnd = TestUtils.generateRandom(LOG);

        assertWithPool((ReaderPool pool) -> {
            TableModel model = new TableModel(configuration, tableName, PartitionBy.HOUR)
                    .col("sym", ColumnType.SYMBOL)
                    .timestamp("ts");
            AbstractCairoTest.create(model);

            final CyclicBarrier barrier = new CyclicBarrier(readerThreadCount + 1);
            final CountDownLatch halt = new CountDownLatch(readerThreadCount + 1);
            final AtomicInteger errors = new AtomicInteger();

            final Rnd writerRnd = new Rnd(seedRnd.nextLong(), seedRnd.nextLong());
            new Thread(() -> {
                try {
                    barrier.await();
                    try (TableWriter writer = newOffPoolWriter(configuration, tableName)) {
                        boolean columnsAdded = false;
                        boolean columnTypeChanged = false;
                        boolean columnRenamed = false;
                        for (int i = 0; i < writerIterations; i++) {
                            final int prob = writerRnd.nextInt(100);
                            if (prob >= 95 && columnsAdded) {
                                writer.removeColumn("sym2");
                                writer.removeColumn("int2");
                                writer.removeColumn(columnRenamed ? "bool3" : "bool2");
                                columnsAdded = false;
                                columnTypeChanged = false;
                                columnRenamed = false;
                            } else if (prob >= 90 && !columnsAdded) {
                                writer.addColumn("sym2", ColumnType.SYMBOL, 256, true, IndexType.BITMAP, 256, false, AllowAllSecurityContext.INSTANCE);
                                writer.addColumn("int2", ColumnType.INT, AllowAllSecurityContext.INSTANCE);
                                writer.addColumn("bool2", ColumnType.BOOLEAN, AllowAllSecurityContext.INSTANCE);
                                columnsAdded = true;
                            } else if (prob >= 85 && columnsAdded && !columnTypeChanged) {
                                writer.changeColumnType("sym2", ColumnType.STRING, 0, false, IndexType.NONE, 0, false, null);
                                columnTypeChanged = true;
                            } else if (prob >= 80 && columnsAdded && !columnRenamed) {
                                writer.renameColumn("bool2", "bool3");
                                columnRenamed = true;
                            } else {
                                for (int j = 0; j < writerBatchSize; j++) {
                                    TableWriter.Row r = writer.newRow(Micros.SECOND_MICROS * i);
                                    r.putSym(0, writerRnd.nextString(writerRnd.nextInt(32)));
                                    r.append();
                                }
                                writer.commit();
                            }
                        }
                    }
                } catch (Exception e) {
                    errors.incrementAndGet();
                    e.printStackTrace(System.out);
                } finally {
                    Path.clearThreadLocals();
                    halt.countDown();
                }
            }).start();

            final TableToken tableToken = engine.verifyTableName(tableName);
            for (int t = 0; t < readerThreadCount; t++) {
                final Rnd readerRnd = new Rnd(seedRnd.nextLong(), seedRnd.nextLong());
                new Thread(() -> {
                    final StringSink sink = new StringSink();
                    try (TestTableReaderRecordCursor cursor = new TestTableReaderRecordCursor()) {
                        barrier.await();
                        for (int i = 0; i < readerIterations; i++) {
                            TableReader copiedReader = null;
                            TableReader reader = null;
                            try {
                                if (readerRnd.nextBoolean()) {
                                    reader = pool.get(tableToken);
                                } else {
                                    copiedReader = pool.get(tableToken);
                                    Os.sleep(1); // wait a bit
                                    reader = pool.getCopyOf(copiedReader, null);
                                }

                                // Just read the table contents.
                                cursor.of(reader);
                                println(reader.getMetadata(), cursor, sink);
                            } finally {
                                Misc.free(copiedReader);
                                Misc.free(reader);
                            }
                        }
                    } catch (Exception e) {
                        errors.incrementAndGet();
                        e.printStackTrace(System.out);
                    } finally {
                        Path.clearThreadLocals();
                        halt.countDown();
                    }
                }).start();
            }

            halt.await();
            Assert.assertEquals(0, halt.getCount());
            Assert.assertEquals(0, errors.get());
        });
    }

    // Covers the refreshAt()/getCopyOf() half of the same fix as
    // testConcurrentGetRefreshFailureDoesNotHandOutDisposedReader. PR #7251 removed the failure-path
    // close() from BOTH R.refresh() and R.refreshAt(); this exercises the refreshAt() branch.
    //
    // getCopyOf(src) requires src to be a pooled R holding its own slot, and get0()'s copyOf branch
    // only calls tenant.refreshAt(supervisor, copyOfTenant) when the CAS-acquired slot already holds a
    // returned tenant. So this uses a 2-slot pool: src holds slot 0 (kept checked out for the whole
    // test) while a second reader R1 - opened at a newer txn and returned to the pool - holds slot 1.
    // getCopyOf(src) lands on slot 1, sees R1.txn > src.txn, takes goActiveAtTxn()'s downgrade branch
    // (init() -> openSymbolMaps()), and the injected fault makes the symbol-offset (.o) open throw. If
    // refreshAt() were to close() on that failure it would returnToPool() the half-dead reader before
    // get0() disposes it, letting a concurrent get() acquire a reader whose _txn mapping is already
    // gone and dereference it - the "roTxMemBase is null" NPE. A correct pool keeps the slot owned by
    // the disposing thread until it is fully gone, so the contender only ever sees
    // EntryUnavailableException and never an NPE.
    @Test
    public void testConcurrentGetCopyOfRefreshFailureDoesNotHandOutDisposedReader() throws Exception {
        final AtomicReference<TableReader> pooledReader = new AtomicReference<>();
        final AtomicLong disposingThreadId = new AtomicLong(-1);
        final AtomicBoolean isSymbolFaultEnabled = new AtomicBoolean();
        final AtomicBoolean hasGateFired = new AtomicBoolean();
        final AtomicReference<Throwable> refreshError = new AtomicReference<>();
        final AtomicReference<Throwable> contenderError = new AtomicReference<>();
        final CountDownLatch readerReleased = new CountDownLatch(1);
        final CountDownLatch contenderDone = new CountDownLatch(1);

        final TestFilesFacade ff = new TestFilesFacade() {
            boolean isCalled = false;

            @Override
            public void munmap(long address, long size, int memoryTag) {
                final TableReader r = pooledReader.get();
                // The disposing thread frees _txn (nulling roTxMemBase) before it stops being open.
                // The first munmap once isOpen() is false (the _cv unmap) is past that point: park
                // here so the contender grabs a reader whose _txn mapping is already gone.
                if (r != null
                        && Thread.currentThread().threadId() == disposingThreadId.get()
                        && !r.isOpen()
                        && hasGateFired.compareAndSet(false, true)) {
                    readerReleased.countDown();
                    try {
                        contenderDone.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                super.munmap(address, size, memoryTag);
            }

            @Override
            public long openRO(LPSZ name) {
                // Fault only the open of the symbol-offset (.o) file on the disposing thread, reached
                // via init() -> openSymbolMaps() inside goActiveAtTxn()'s downgrade. exists() is left
                // to pass so only a real file's open fails.
                if (isSymbolFaultEnabled.get()
                        && Thread.currentThread().threadId() == disposingThreadId.get()
                        && Utf8s.endsWithAscii(name, ".o")) {
                    isCalled = true;
                    return -1;
                }
                return super.openRO(name);
            }

            @Override
            public boolean wasCalled() {
                return isCalled;
            }
        };

        final CairoConfiguration poolConfig = new DefaultTestCairoConfiguration(root) {
            @Override
            public @NotNull FilesFacade getFilesFacade() {
                return ff;
            }

            @Override
            public int getPoolSegmentSize() {
                return 2;
            }

            @Override
            public int getReaderPoolMaxSegments() {
                return 1;
            }

            @Override
            public long getSpinLockTimeout() {
                return 250;
            }
        };

        assertWithPool(pool -> {
            final String tableName = "copyOfRefreshFailure";
            TableModel model = new TableModel(configuration, tableName, PartitionBy.DAY)
                    .col("sym", ColumnType.SYMBOL)
                    .timestamp("ts");
            AbstractCairoTest.create(model);
            final TableToken tableToken = engine.verifyTableName(tableName);

            // Keep the table's scoreboard memory alive across the disposal so the contender's
            // acquireTxn() reads a live scoreboard and fails on the null _txn, not a freed scoreboard.
            final TxnScoreboard scoreboardHold = engine.getTxnScoreboardPool().getTxnScoreboard(tableToken);
            TableReader src = null;
            try {
                // T1: one row in the first partition.
                try (TableWriter w = newOffPoolWriter(configuration, tableName)) {
                    TableWriter.Row r = w.newRow(1);
                    r.putSym(0, "foo");
                    r.append();
                    w.commit();
                }

                // src opens at T1 and takes slot 0; keep it checked out for the whole test so the
                // contender is forced onto slot 1 and never onto slot 0.
                src = pool.get(tableToken);

                // T2: a second row in a NEW partition, so a copyOf onto a T2 reader must downgrade.
                try (TableWriter w = newOffPoolWriter(configuration, tableName)) {
                    TableWriter.Row r = w.newRow(Micros.DAY_MICROS + 1);
                    r.putSym(0, "bar");
                    r.append();
                    w.commit();
                }

                // R1 opens at T2 and takes slot 1, then returns to the pool (stays open, R1.txn == T2).
                final TableReader r1 = pool.get(tableToken);
                pooledReader.set(r1);
                r1.close();

                final Thread contender = new Thread(() -> {
                    try {
                        if (!readerReleased.await(10, TimeUnit.SECONDS)) {
                            return;
                        }
                        final long deadline = configuration.getMillisecondClock().getTicks() + 1000;
                        while (configuration.getMillisecondClock().getTicks() < deadline) {
                            try (TableReader r = pool.get(tableToken)) {
                                Assert.assertTrue(r.isOpen());
                                break;
                            } catch (EntryUnavailableException retry) {
                                Os.pause();
                            }
                        }
                    } catch (Throwable th) {
                        contenderError.set(th);
                    } finally {
                        Path.clearThreadLocals();
                        contenderDone.countDown();
                    }
                });
                contender.start();

                final TableReader srcRef = src;
                final Thread disposer = new Thread(() -> {
                    disposingThreadId.set(Thread.currentThread().threadId());
                    isSymbolFaultEnabled.set(true);
                    // getCopyOf(src) lands on slot 1's R1 (R1.txn T2 > src.txn T1), downgrades via
                    // init() -> openSymbolMaps(), and the faulted .o open throws out of refreshAt().
                    try (TableReader ignore = pool.getCopyOf(srcRef, null)) {
                        Assert.fail("getCopyOf refresh should have failed");
                    } catch (Throwable th) {
                        refreshError.set(th);
                    } finally {
                        isSymbolFaultEnabled.set(false);
                        Path.clearThreadLocals();
                        // Safety net so the contender never blocks if the disposal misses the gate.
                        readerReleased.countDown();
                    }
                });
                disposer.start();

                disposer.join();
                contender.join();

                Assert.assertTrue("injected symbol fault never fired", ff.wasCalled());
                Assert.assertTrue("reader disposal never reached the parked munmap", hasGateFired.get());
                Assert.assertNotNull("the getCopyOf refresh should have failed", refreshError.get());

                final Throwable contenderErr = contenderError.get();
                if (contenderErr != null) {
                    throw new AssertionError(
                            "ReaderPool handed a being-disposed reader to a concurrent get()", contenderErr);
                }

                // The disposing thread must leave the slot cleanly reclaimable: once it is gone,
                // a fresh get() returns a usable, open reader rather than a leaked or stuck slot.
                try (TableReader reclaimed = pool.get(tableToken)) {
                    Assert.assertTrue("pool slot was not cleanly reclaimed after disposal", reclaimed.isOpen());
                }
            } finally {
                // src (slot 0) is held for the whole window; close it only after both threads join.
                Misc.free(src);
                Misc.free(scoreboardHold);
            }
        }, poolConfig);
    }

    // When goActive()/reload() throws while a pooled reader is being refreshed, ReaderPool.R.refresh()
    // catches it and calls close(), which returnToPool()'s the reader: its slot is released while the
    // reader is still assigned and still open. get0()'s own catch then disposes the same reader via
    // goodbye()+close(). Between the release and the dispose a concurrent get() can acquire the
    // half-dead reader and dereference its already-freed _txn mapping, producing the
    // "roTxMemBase is null" NPE. This drives that exact interleaving deterministically.
    //
    // A single-slot pool forces both threads onto the same reader. The injected fault makes the
    // refreshing thread's metadata reload throw; the FilesFacade then parks that thread inside its
    // disposal - at the first munmap after the reader stops reporting open, i.e. after _txn was
    // freed - and releases the second thread to contend for the just-released slot. A correct pool
    // keeps the slot owned by the disposing thread until it is fully gone, so the second thread only
    // ever sees EntryUnavailableException and never an NPE.
    @Test
    public void testConcurrentGetRefreshFailureDoesNotHandOutDisposedReader() throws Exception {
        final AtomicReference<TableReader> pooledReader = new AtomicReference<>();
        final AtomicLong disposingThreadId = new AtomicLong(-1);
        final AtomicBoolean isMetaFaultEnabled = new AtomicBoolean();
        final AtomicBoolean hasGateFired = new AtomicBoolean();
        final AtomicReference<Throwable> refreshError = new AtomicReference<>();
        final AtomicReference<Throwable> contenderError = new AtomicReference<>();
        final CountDownLatch readerReleased = new CountDownLatch(1);
        final CountDownLatch contenderDone = new CountDownLatch(1);

        final TestFilesFacade ff = new TestFilesFacade() {
            boolean isCalled = false;

            @Override
            public void munmap(long address, long size, int memoryTag) {
                final TableReader r = pooledReader.get();
                // The disposing thread frees _txn (nulling roTxMemBase) before it stops being open.
                // The first munmap once isOpen() is false (the _cv unmap) is past that point: park
                // here so the contender grabs a reader whose _txn mapping is already gone.
                if (r != null
                        && Thread.currentThread().threadId() == disposingThreadId.get()
                        && !r.isOpen()
                        && hasGateFired.compareAndSet(false, true)) {
                    readerReleased.countDown();
                    try {
                        contenderDone.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                super.munmap(address, size, memoryTag);
            }

            @Override
            public long openRO(LPSZ name) {
                if (isMetaFaultEnabled.get()
                        && Thread.currentThread().threadId() == disposingThreadId.get()
                        && Utf8s.endsWithAscii(name, TableUtils.META_FILE_NAME)) {
                    isCalled = true;
                    return -1;
                }
                return super.openRO(name);
            }

            @Override
            public boolean wasCalled() {
                return isCalled;
            }
        };

        final CairoConfiguration poolConfig = new DefaultTestCairoConfiguration(root) {
            @Override
            public @NotNull FilesFacade getFilesFacade() {
                return ff;
            }

            @Override
            public int getPoolSegmentSize() {
                return 1;
            }

            @Override
            public int getReaderPoolMaxSegments() {
                return 1;
            }

            @Override
            public long getSpinLockTimeout() {
                return 250;
            }
        };

        assertWithPool(pool -> {
            // Keep the table's scoreboard memory alive across the disposal so the contender's
            // acquireTxn() reads a live scoreboard and fails on the null _txn, not a freed scoreboard.
            final TxnScoreboard scoreboardHold = engine.getTxnScoreboardPool().getTxnScoreboard(uTableToken);
            try {
                // Prime the single slot: open a reader and return it; it stays open in the pool.
                final TableReader primed = pool.get(uTableToken);
                pooledReader.set(primed);
                primed.close();

                // Bump the metadata version so the refresh takes the slow metadata-reload path, where
                // the injected _meta fault makes goActive() throw. Written via the unfaulted config.
                try (TableWriter w = newOffPoolWriter(configuration, "u")) {
                    w.addColumn("x", ColumnType.INT, AllowAllSecurityContext.INSTANCE);
                }

                final Thread contender = new Thread(() -> {
                    try {
                        if (!readerReleased.await(10, TimeUnit.SECONDS)) {
                            return;
                        }
                        final long deadline = configuration.getMillisecondClock().getTicks() + 1000;
                        while (configuration.getMillisecondClock().getTicks() < deadline) {
                            try (TableReader r = pool.get(uTableToken)) {
                                Assert.assertTrue(r.isOpen());
                                break;
                            } catch (EntryUnavailableException retry) {
                                Os.pause();
                            }
                        }
                    } catch (Throwable th) {
                        contenderError.set(th);
                    } finally {
                        Path.clearThreadLocals();
                        contenderDone.countDown();
                    }
                });
                contender.start();

                final Thread refresher = new Thread(() -> {
                    disposingThreadId.set(Thread.currentThread().threadId());
                    isMetaFaultEnabled.set(true);
                    try (TableReader ignore = pool.get(uTableToken)) {
                        Assert.fail("refresh-get should have failed");
                    } catch (Throwable th) {
                        refreshError.set(th);
                    } finally {
                        isMetaFaultEnabled.set(false);
                        Path.clearThreadLocals();
                        // Safety net so the contender never blocks if the disposal misses the gate.
                        readerReleased.countDown();
                    }
                });
                refresher.start();

                refresher.join();
                contender.join();

                Assert.assertTrue("injected metadata fault never fired", ff.wasCalled());
                Assert.assertTrue("reader disposal never reached the parked munmap", hasGateFired.get());
                Assert.assertNotNull("the refresh-get should have failed", refreshError.get());

                final Throwable contenderErr = contenderError.get();
                if (contenderErr != null) {
                    throw new AssertionError(
                            "ReaderPool handed a being-disposed reader to a concurrent get()", contenderErr);
                }

                // The disposing thread must leave the slot cleanly reclaimable: once it is gone,
                // a fresh get() returns a usable, open reader rather than a leaked or stuck slot.
                try (TableReader reclaimed = pool.get(uTableToken)) {
                    Assert.assertTrue("pool slot was not cleanly reclaimed after disposal", reclaimed.isOpen());
                }
            } finally {
                Misc.free(scoreboardHold);
            }
        }, poolConfig);
    }

    @Test
    public void testConcurrentOpenAndClose() throws Exception {
        final int readerCount = 5;
        int threadCount = 2;
        final int iterations = 1000;

        final TableToken[] names = new TableToken[readerCount];
        for (int i = 0; i < readerCount; i++) {
            String name = "x" + i;
            TableModel model = new TableModel(configuration, name, PartitionBy.NONE).col("ts", ColumnType.DATE);
            AbstractCairoTest.create(model);
            names[i] = engine.verifyTableName(name);
        }

        assertWithPool(pool -> {
            final CyclicBarrier barrier = new CyclicBarrier(threadCount);
            final CountDownLatch halt = new CountDownLatch(threadCount);
            final AtomicInteger errors = new AtomicInteger();

            for (int i = 0; i < threadCount; i++) {
                final int x = i;
                new Thread(() -> {
                    Rnd rnd = new Rnd(x, -x);
                    try {
                        barrier.await();

                        for (int i1 = 0; i1 < iterations; i1++) {
                            TableToken m = names[rnd.nextPositiveInt() % readerCount];
                            try (TableReader ignored = pool.get(m)) {
                                Os.pause();
                            }
                        }
                    } catch (Exception e) {
                        e.printStackTrace();
                        errors.incrementAndGet();
                    } finally {
                        Path.clearThreadLocals();
                        halt.countDown();
                    }
                }).start();
            }

            halt.await();
            Assert.assertEquals(0, errors.get());
        });
    }

    @Test
    public void testConcurrentRead() throws Exception {
        final int readerCount = 5;
        int threadCount = 2;
        final int iterations = 1000;
        Rnd dataRnd = new Rnd();

        final TableToken[] names = new TableToken[readerCount];
        final String[] expectedRows = new String[readerCount];
        final CharSequenceObjHashMap<String> expectedRowsMap = new CharSequenceObjHashMap<>();

        for (int i = 0; i < readerCount; i++) {
            String name = "x" + i;
            TableModel model = new TableModel(configuration, name, PartitionBy.NONE).col("ts", ColumnType.DATE);
            AbstractCairoTest.create(model);

            try (TableWriter writer = newOffPoolWriter(configuration, name)) {
                for (int k = 0; k < 10; k++) {
                    TableWriter.Row r = writer.newRow();
                    r.putDate(0, dataRnd.nextLong());
                    r.append();
                }
                writer.commit();
            }

            try (
                    TableReader reader = newOffPoolReader(configuration, name);
                    TestTableReaderRecordCursor cursor = new TestTableReaderRecordCursor().of(reader)
            ) {
                println(reader.getMetadata(), cursor);
            }
            expectedRows[i] = sink.toString();
            expectedRowsMap.put(name, expectedRows[i]);
            names[i] = engine.verifyTableName(name);
        }

        assertWithPool((ReaderPool pool) -> {
            final CyclicBarrier barrier = new CyclicBarrier(threadCount);
            final CountDownLatch halt = new CountDownLatch(threadCount);
            final AtomicInteger errors = new AtomicInteger();

            for (int k = 0; k < threadCount; k++) {
                new Thread(new Runnable() {
                    final ObjHashSet<TableReader> readers = new ObjHashSet<>();
                    final StringSink sink = new StringSink();

                    @Override
                    public void run() {
                        Rnd rnd = new Rnd();
                        try {
                            barrier.await();
                            TableToken name;

                            // on each iteration thread will do between 1 and 3 things:
                            // 1. it will open a random reader
                            // 2. it will read from one of readers it has opened
                            // 3. it will close one of readers it has opened
                            for (int i = 0; i < iterations; i++) {
                                if (readers.isEmpty() || (readers.size() < 40 && rnd.nextPositiveInt() % 4 == 0)) {
                                    name = names[rnd.nextPositiveInt() % readerCount];
                                    try {
                                        Assert.assertTrue(readers.add(pool.get(name)));
                                    } catch (EntryUnavailableException ignore) {
                                    }
                                }

                                Os.pause();

                                if (readers.isEmpty()) {
                                    continue;
                                }

                                int index = rnd.nextPositiveInt() % readers.size();
                                TableReader reader = readers.get(index);
                                Assert.assertTrue(reader.isOpen());

                                // read rows
                                String expectedRows = expectedRowsMap.get(reader.getTableToken().getTableName());
                                Assert.assertNotNull(expectedRows);
                                TestUtils.assertReader(
                                        expectedRows,
                                        reader,
                                        sink
                                );

                                Os.pause();

                                if (!readers.isEmpty() && rnd.nextPositiveInt() % 4 == 0) {
                                    TableReader r2 = readers.get(rnd.nextPositiveInt() % readers.size());
                                    Assert.assertTrue(r2.isOpen());
                                    r2.close();
                                    Assert.assertTrue(readers.remove(r2));
                                }

                                Os.pause();
                            }
                        } catch (Exception e) {
                            errors.incrementAndGet();
                            e.printStackTrace();
                        } finally {
                            for (int i = 0; i < readers.size(); i++) {
                                readers.get(i).close();
                            }
                            Path.clearThreadLocals();
                            halt.countDown();
                        }
                    }
                }).start();
            }

            halt.await();
            Assert.assertEquals(0, halt.getCount());
            Assert.assertEquals(0, errors.get());
        });
    }

    @Test
    public void testCopyOfCreatesNewReader() throws Exception {
        assertWithPool(pool -> {
            final String tableName = "test";
            TableModel model = new TableModel(configuration, tableName, PartitionBy.DAY)
                    .col("sym", ColumnType.SYMBOL)
                    .timestamp("ts");
            AbstractCairoTest.create(model);

            try (TableWriter writer = newOffPoolWriter(configuration, tableName)) {
                TableWriter.Row r = writer.newRow(1);
                r.putSym(0, "foo");
                r.append();
                writer.commit();
            }

            final TableToken tableToken = engine.verifyTableName(tableName);
            try (
                    TableReader ogReader = pool.get(tableToken);
                    TestTableReaderRecordCursor cursor = new TestTableReaderRecordCursor()
            ) {
                try (TableWriter writer = newOffPoolWriter(configuration, tableName)) {
                    TableWriter.Row r = writer.newRow(Micros.DAY_MICROS + 1);
                    r.putSym(0, "bar");
                    r.append();
                    writer.commit();
                }

                cursor.of(ogReader);
                println(ogReader.getMetadata(), cursor);
                final String expected = sink.toString();

                TableReader copyReaderRef;
                try (TableReader copyReader = pool.getCopyOf(ogReader, null)) {
                    copyReaderRef = copyReader;
                    cursor.of(copyReader);
                    println(copyReader.getMetadata(), cursor);
                    final String copyActual = sink.toString();

                    Assert.assertEquals(expected, copyActual);
                }

                // This is the same instance as copyReader, but this time it's fully up-to-date.
                try (TableReader newerTxnReader = pool.get(tableToken)) {
                    Assert.assertSame(copyReaderRef, newerTxnReader);
                    cursor.of(newerTxnReader);
                    println(newerTxnReader.getMetadata(), cursor);
                    final String newerTxnActual = sink.toString();

                    Assert.assertNotEquals(expected, newerTxnActual);
                }
            }
        });
    }

    @Test
    public void testCopyOfEmptyTable() throws Exception {
        assertWithPool(pool -> {
            final String tableName = "test";
            TableModel model = new TableModel(configuration, tableName, PartitionBy.DAY)
                    .col("sym", ColumnType.SYMBOL)
                    .timestamp("ts");
            AbstractCairoTest.create(model);

            final TableToken tableToken = engine.verifyTableName(tableName);
            try (
                    TableReader ogReader = pool.get(tableToken);
                    TestTableReaderRecordCursor cursor = new TestTableReaderRecordCursor()
            ) {
                cursor.of(ogReader);
                println(ogReader.getMetadata(), cursor);
                final String expected = sink.toString();

                try (TableReader copyReader = pool.getCopyOf(ogReader, null)) {
                    cursor.of(copyReader);
                    println(copyReader.getMetadata(), cursor);
                    final String copyActual = sink.toString();

                    Assert.assertEquals(expected, copyActual);
                }
            }
        });
    }

    @Test
    public void testCopyOfReloadsNewerTxnReader() throws Exception {
        assertWithPool(pool -> {
            final String tableName = "test";
            TableModel model = new TableModel(configuration, tableName, PartitionBy.DAY)
                    .col("sym", ColumnType.SYMBOL)
                    .timestamp("ts");
            AbstractCairoTest.create(model);

            try (TableWriter writer = newOffPoolWriter(configuration, tableName)) {
                TableWriter.Row r = writer.newRow(1);
                r.putSym(0, "foo");
                r.append();
                writer.commit();
            }

            final TableToken tableToken = engine.verifyTableName(tableName);
            try (
                    TableReader ogReader = pool.get(tableToken);
                    TestTableReaderRecordCursor cursor = new TestTableReaderRecordCursor()
            ) {
                cursor.of(ogReader);
                println(ogReader.getMetadata(), cursor);
                final String expected = sink.toString();

                try (TableWriter writer = newOffPoolWriter(configuration, tableName)) {
                    TableWriter.Row r = writer.newRow(Micros.DAY_MICROS + 1);
                    r.putSym(0, "bar");
                    r.append();
                    writer.commit();
                }

                TableReader newerTxnReaderRef;
                try (TableReader newerTxnReader = pool.get(tableToken)) {
                    newerTxnReaderRef = newerTxnReader;
                    cursor.of(newerTxnReader);
                    println(newerTxnReader.getMetadata(), cursor);
                    final String newerTxnActual = sink.toString();

                    Assert.assertNotEquals(expected, newerTxnActual);
                }

                try (TableReader copyReader = pool.getCopyOf(ogReader, null)) {
                    Assert.assertSame(newerTxnReaderRef, copyReader);
                    cursor.of(copyReader);
                    println(copyReader.getMetadata(), cursor);
                    final String copyActual = sink.toString();

                    Assert.assertEquals(expected, copyActual);
                }
            }
        });
    }

    @Test
    public void testCopyOfReloadsOlderTxnReader() throws Exception {
        assertWithPool(pool -> {
            final String tableName = "test";
            TableModel model = new TableModel(configuration, tableName, PartitionBy.DAY)
                    .col("sym", ColumnType.SYMBOL)
                    .timestamp("ts");
            AbstractCairoTest.create(model);

            try (TableWriter writer = newOffPoolWriter(configuration, tableName)) {
                TableWriter.Row r = writer.newRow(1);
                r.putSym(0, "foo");
                r.append();
                writer.commit();
            }

            final TableToken tableToken = engine.verifyTableName(tableName);
            // Grab a couple of readers, so that we have a stale reader when we acquire the OG reader.
            try (
                    TableReader ignore1 = pool.get(tableToken);
                    TableReader ignore2 = pool.get(tableToken)
            ) {
            }

            try (TableWriter writer = newOffPoolWriter(configuration, tableName)) {
                TableWriter.Row r = writer.newRow(Micros.DAY_MICROS + 1);
                r.putSym(0, "bar");
                r.append();
                writer.commit();
            }

            try (
                    TableReader ogReader = pool.get(tableToken);
                    TestTableReaderRecordCursor cursor = new TestTableReaderRecordCursor()
            ) {
                try (TableWriter writer = newOffPoolWriter(configuration, tableName)) {
                    TableWriter.Row r = writer.newRow(2 * Micros.DAY_MICROS + 1);
                    r.putSym(0, "baz");
                    r.append();
                    writer.commit();
                }

                cursor.of(ogReader);
                println(ogReader.getMetadata(), cursor);
                final String expected = sink.toString();

                try (TableReader copyReader = pool.getCopyOf(ogReader, null)) {
                    cursor.of(copyReader);
                    println(copyReader.getMetadata(), cursor);
                    final String copyActual = sink.toString();

                    Assert.assertEquals(expected, copyActual);
                }
            }
        });
    }

    @Test
    public void testCopyOfReturnsSameTxnReader() throws Exception {
        assertWithPool(pool -> {
            final String tableName = "test";
            TableModel model = new TableModel(configuration, tableName, PartitionBy.DAY)
                    .col("sym", ColumnType.SYMBOL)
                    .timestamp("ts");
            AbstractCairoTest.create(model);

            try (TableWriter writer = newOffPoolWriter(configuration, tableName)) {
                TableWriter.Row r = writer.newRow(1);
                r.putSym(0, "foo");
                r.append();
                writer.commit();
            }

            final TableToken tableToken = engine.verifyTableName(tableName);
            try (
                    TableReader ogReader = pool.get(tableToken);
                    TestTableReaderRecordCursor cursor = new TestTableReaderRecordCursor()
            ) {
                cursor.of(ogReader);
                println(ogReader.getMetadata(), cursor);
                final String expected = sink.toString();

                TableReader sameTxnReaderRef;
                try (TableReader sameTxnReader = pool.get(tableToken)) {
                    sameTxnReaderRef = sameTxnReader;
                    cursor.of(sameTxnReader);
                    println(sameTxnReader.getMetadata(), cursor);
                    final String sameTxnActual = sink.toString();

                    Assert.assertEquals(expected, sameTxnActual);
                }

                // We should get the same reader as before since getCopyOf() is no-op in this case.
                try (TableReader copyReader = pool.getCopyOf(ogReader, null)) {
                    Assert.assertSame(sameTxnReaderRef, copyReader);
                    cursor.of(copyReader);
                    println(copyReader.getMetadata(), cursor);
                    final String copyActual = sink.toString();

                    Assert.assertEquals(expected, copyActual);
                }
            }
        });
    }

    @Test
    public void testCopyOfSize() throws Exception {
        // A copy reports the source row count, both as a new reader and as a pooled
        // reader that the copy moves to the source txn.
        assertWithPool(pool -> {
            final String tableName = "test";
            TableModel model = new TableModel(configuration, tableName, PartitionBy.DAY)
                    .col("sym", ColumnType.SYMBOL)
                    .timestamp("ts");
            AbstractCairoTest.create(model);

            try (TableWriter writer = newOffPoolWriter(configuration, tableName)) {
                TableWriter.Row r = writer.newRow(1);
                r.putSym(0, "foo");
                r.append();
                writer.commit();
            }

            final TableToken tableToken = engine.verifyTableName(tableName);
            TableReader copyReaderRef;
            try (
                    TableReader ogReader = pool.get(tableToken);
                    TableReader copyReader = pool.getCopyOf(ogReader, null)
            ) {
                copyReaderRef = copyReader;
                Assert.assertEquals(1, copyReader.size());
            }

            try (TableWriter writer = newOffPoolWriter(configuration, tableName)) {
                TableWriter.Row r = writer.newRow(Micros.DAY_MICROS + 1);
                r.putSym(0, "bar");
                r.append();
                writer.commit();
            }

            try (
                    TableReader ogReader = pool.get(tableToken);
                    TableReader copyReader = pool.getCopyOf(ogReader, null)
            ) {
                Assert.assertSame(copyReaderRef, copyReader);
                Assert.assertEquals(2, copyReader.size());
            }
        });
    }

    @Test
    public void testDetachedRefCount() throws Exception {
        TableModel model = new TableModel(configuration, "x", PartitionBy.NONE).col("ts", ColumnType.DATE);
        AbstractCairoTest.create(model);
        TableToken tableToken = engine.verifyTableName("x");
        assertWithPool(pool -> {
            ReaderPool.R reader = pool.get(tableToken);
            Assert.assertEquals(0, reader.getDetachedRefCount());

            pool.detach(reader);
            Assert.assertEquals(0, reader.getDetachedRefCount());

            for (int i = 0; i < 10; i++) {
                reader.incrementDetachedRefCount();
                Assert.assertEquals(i + 1, reader.getDetachedRefCount());
            }
            for (int i = 9; i > -1; i--) {
                reader.close();
                Assert.assertEquals(i, reader.getDetachedRefCount());
            }

            pool.attach(reader);
            reader.close();
            Assert.assertEquals(0, reader.getDetachedRefCount());
        });
    }

    @Test
    public void testDoubleLock() throws Exception {
        TableModel model = new TableModel(configuration, "xyz", PartitionBy.NONE).col("ts", ColumnType.DATE);
        AbstractCairoTest.create(model);
        TableToken xyzTableToken = engine.verifyTableName("xyz");

        assertWithPool(pool -> {
            Assert.assertTrue(pool.lock(xyzTableToken));
            Assert.assertTrue(pool.lock(xyzTableToken));

            try {
                pool.get(xyzTableToken);
                Assert.fail();
            } catch (EntryLockedException ignore) {
            }

            pool.unlock(xyzTableToken);

            try (TableReader reader = pool.get(xyzTableToken)) {
                Assert.assertNotNull(reader);
            }
        });
    }

    @Test
    public void testFailedCloseReleasesReader() throws Exception {
        execute("CREATE TABLE fp AS (SELECT timestamp_sequence('2024-01-01', 3_600_000_000L) ts, x v FROM long_sequence(48)) TIMESTAMP(ts) PARTITION BY DAY");
        final TableToken tableToken = engine.verifyTableName("fp");
        final AtomicBoolean isArmed = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public void munmap(long address, long size, int memoryTag) {
                if (isArmed.compareAndSet(true, false)) {
                    throw CairoException.critical(0).put("injected munmap failure");
                }
                super.munmap(address, size, memoryTag);
            }
        };
        assertWithPool(pool -> {
            final ReaderPool.R reader = pool.get(tableToken);
            Assert.assertEquals(2, reader.getPartitionCount());
            reader.openPartition(0);
            reader.openPartition(1);
            isArmed.set(true);
            try {
                reader.close();
                Assert.fail();
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "injected munmap failure");
            }
            Assert.assertFalse(reader.isOpen());
            Assert.assertEquals(0, pool.getBusyCount());

            final ReaderPool.R detached = pool.get(tableToken);
            Assert.assertNotSame(reader, detached);
            Assert.assertEquals(48, detached.size());
            pool.detach(detached);
            detached.incrementDetachedRefCount();
            detached.openPartition(0);
            detached.openPartition(1);
            isArmed.set(true);
            try {
                detached.close();
                Assert.fail();
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "injected munmap failure");
            }
            Assert.assertEquals(0, detached.getDetachedRefCount());
            pool.attach(detached);
            detached.close();
            Assert.assertEquals(0, pool.getBusyCount());
        }, new DefaultTestCairoConfiguration(root) {
            @Override
            public @NotNull FilesFacade getFilesFacade() {
                return ff;
            }

            @Override
            public int getInactiveReaderMaxOpenPartitions() {
                return 1;
            }
        });
    }

    @Test
    public void testFailedCloseRetryKeepsOtherBorrowerSlot() throws Exception {
        execute("CREATE TABLE fp AS (SELECT timestamp_sequence('2024-01-01', 3_600_000_000L) ts, x v FROM long_sequence(48)) TIMESTAMP(ts) PARTITION BY DAY");
        final TableToken tableToken = engine.verifyTableName("fp");
        final AtomicBoolean isFailing = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public void munmap(long address, long size, int memoryTag) {
                if (isFailing.get()) {
                    throw CairoException.critical(0).put("injected munmap failure");
                }
                super.munmap(address, size, memoryTag);
            }
        };
        assertWithPool(pool -> {
            final ReaderPool.R failed = pool.get(tableToken);
            failed.openPartition(0);
            failed.openPartition(1);
            isFailing.set(true);
            try {
                failed.close();
                Assert.fail();
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "injected munmap failure");
                Assert.assertEquals(1, e.getSuppressed().length);
            } finally {
                isFailing.set(false);
            }
            Assert.assertTrue(failed.isOpen());
            Assert.assertEquals(0, pool.getBusyCount());

            final ReaderPool.R borrowed = pool.get(tableToken);
            Assert.assertNotSame(failed, borrowed);
            Assert.assertEquals(failed.getIndex(), borrowed.getIndex());
            Assert.assertEquals(1, pool.getBusyCount());

            failed.close();
            Assert.assertFalse(failed.isOpen());
            Assert.assertEquals(1, pool.getBusyCount());

            final ReaderPool.R next = pool.get(tableToken);
            Assert.assertNotSame(borrowed, next);
            Assert.assertNotSame(failed, next);
            Assert.assertEquals(2, pool.getBusyCount());
            Assert.assertEquals(48, borrowed.size());
            Assert.assertEquals(48, next.size());
            next.close();
            borrowed.close();
            Assert.assertTrue(borrowed.isOpen());
            Assert.assertEquals(0, pool.getBusyCount());
        }, new DefaultTestCairoConfiguration(root) {
            @Override
            public @NotNull FilesFacade getFilesFacade() {
                return ff;
            }

            @Override
            public int getInactiveReaderMaxOpenPartitions() {
                return 1;
            }
        });
    }

    @Test
    public void testFailedLockFreesSlotsForGetAndLock() throws Exception {
        // A lock that meets a busy reader hands back the slot it took before it: get() can use every slot again, and
        // another thread can lock once the reader is closed.
        assertWithPool(pool -> {
            final TableReader idle = pool.get(uTableToken);
            final TableReader busy = pool.get(uTableToken);
            idle.close();
            Assert.assertFalse(lockAndUnlockInThread(pool, uTableToken));
            Assert.assertFalse(idle.isOpen());
            Assert.assertTrue(busy.isOpen());
            busy.close();

            // the pool holds two readers
            try (TableReader r1 = pool.get(uTableToken); TableReader r2 = pool.get(uTableToken)) {
                Assert.assertNotSame(r1, r2);
                Assert.assertEquals(2, pool.getBusyCount());
            }
            Assert.assertTrue(lockAndUnlockInThread(pool, uTableToken));
            Assert.assertEquals(0, pool.getBusyCount());
        }, poolConfiguration(2, 1));
    }

    @Test
    public void testFailedLockInSecondSegmentLeavesEntryUnlocked() throws Exception {
        // The busy reader sits past the first segment: the failed lock must still unlock the entry, whose lock sits in
        // the first segment, or no thread could take a reader of the table again.
        assertWithPool(pool -> {
            final TableReader r0 = pool.get(uTableToken);
            final TableReader r1 = pool.get(uTableToken);
            final TableReader busy = pool.get(uTableToken);
            r0.close();
            r1.close();
            Assert.assertFalse(lockAndUnlockInThread(pool, uTableToken));

            try (TableReader r = pool.get(uTableToken)) {
                Assert.assertTrue(r.isOpen());
                Assert.assertEquals(2, pool.getBusyCount());
            }
            busy.close();
            Assert.assertTrue(lockAndUnlockInThread(pool, uTableToken));
            Assert.assertEquals(0, pool.getBusyCount());
        }, poolConfiguration(2, 2));
    }

    @Test
    public void testFailedLockOnOwnBusyReaderFreesSlots() throws Exception {
        // The thread that locks holds a busy reader itself, past an idle one
        assertWithPool(pool -> {
            final TableReader idle = pool.get(uTableToken);
            final TableReader busy = pool.get(uTableToken);
            idle.close();
            Assert.assertFalse(pool.lock(uTableToken));
            Assert.assertTrue(busy.isOpen());
            busy.close();

            Assert.assertTrue(lockAndUnlockInThread(pool, uTableToken));
            try (TableReader r1 = pool.get(uTableToken); TableReader r2 = pool.get(uTableToken)) {
                Assert.assertNotSame(r1, r2);
            }
        }, poolConfiguration(2, 1));
    }

    @Test
    public void testGetAndCloseRace() throws Exception {
        TableModel model = new TableModel(configuration, "xyz", PartitionBy.NONE).col("ts", ColumnType.DATE);
        AbstractCairoTest.create(model);
        TableToken xyzTableToken = engine.verifyTableName("xyz");

        for (int i = 0; i < 100; i++) {
            assertWithPool(pool -> {
                AtomicInteger exceptionCount = new AtomicInteger();
                CyclicBarrier barrier = new CyclicBarrier(2);
                CountDownLatch stopLatch = new CountDownLatch(2);

                new Thread(() -> {
                    try {
                        barrier.await();
                        pool.close();
                    } catch (CairoException e) {
                        // "table is left behind" exception is a valid outcome, ignore it
                        if (!Chars.contains(e.getFlyweightMessage(), "table is left behind on pool shutdown")) {
                            exceptionCount.incrementAndGet();
                            e.printStackTrace();
                        }
                    } catch (Exception e) {
                        exceptionCount.incrementAndGet();
                        e.printStackTrace();
                    } finally {
                        Path.clearThreadLocals();
                        stopLatch.countDown();
                    }
                }).start();

                new Thread(() -> {
                    try {
                        barrier.await();
                        try (TableReader reader = pool.get(xyzTableToken)) {
                            Assert.assertNotNull(reader);
                        } catch (PoolClosedException ignore) {
                            // this can also happen when this thread is delayed enough for pool close to complete
                        }
                    } catch (Exception e) {
                        exceptionCount.incrementAndGet();
                        e.printStackTrace();
                    } finally {
                        Path.clearThreadLocals();
                        stopLatch.countDown();
                    }
                }).start();

                Assert.assertTrue(stopLatch.await(15, TimeUnit.SECONDS));
                Assert.assertEquals(0, exceptionCount.get());
            });
        }
    }

    @Test
    public void testGetMultipleReaders() throws Exception {
        assertWithPool(pool -> {
            ObjHashSet<TableReader> readers = new ObjHashSet<>();
            for (int i = 0; i < 64; i++) {
                Assert.assertTrue(readers.add(pool.get(uTableToken)));
            }
            for (int i = 0, n = readers.size(); i < n; i++) {
                TableReader reader = readers.get(i);
                Assert.assertTrue(reader.isOpen());
                reader.close();
            }
        });
    }

    @Test
    public void testGetOwnerThreads() throws Exception {
        // getOwnerThreads() lists the thread that holds each slot of a table, in every segment of the
        // pool, and takes no slot. It lists a reader that the calling thread holds, and leaves out the
        // slots of a lock() that the calling thread holds, which lock() on the thread passes over. A
        // failed lock() of the calling thread keeps no slot.
        final CairoConfiguration poolConfig = new DefaultTestCairoConfiguration(root) {
            @Override
            public int getPoolSegmentSize() {
                return 2;
            }
        };
        assertWithPool(pool -> {
            final LongList owners = new LongList();
            final long thread = Thread.currentThread().threadId();
            // the pool has no entry for the table
            pool.getOwnerThreads(uTableToken, owners);
            Assert.assertEquals("[]", owners.toString());

            // the first slot holds a reader that no thread holds
            pool.get(uTableToken).close();
            pool.getOwnerThreads(uTableToken, owners);
            Assert.assertEquals("[]", owners.toString());

            // this thread holds the reader in the first slot, and another thread the second slot
            final TableReader firstReader = pool.get(uTableToken);
            final CountDownLatch isHolding = new CountDownLatch(1);
            final CountDownLatch isReleased = new CountDownLatch(1);
            final AtomicLong otherThread = new AtomicLong();
            final AtomicReference<Throwable> holderError = new AtomicReference<>();
            final Thread holder = new Thread(() -> {
                try (TableReader ignore = pool.get(uTableToken)) {
                    otherThread.set(Thread.currentThread().threadId());
                    isHolding.countDown();
                    isReleased.await();
                } catch (Throwable th) {
                    holderError.set(th);
                } finally {
                    Path.clearThreadLocals();
                }
            });
            holder.start();
            try {
                Assert.assertTrue(isHolding.await(30, TimeUnit.SECONDS));
                pool.getOwnerThreads(uTableToken, owners);
                Assert.assertEquals("[" + thread + "," + otherThread.get() + "]", owners.toString());
                owners.clear();

                // a lock attempt of this thread takes the first slot, fails at the second, and frees
                // the first slot again
                firstReader.close();
                Assert.assertFalse(pool.lock(uTableToken));
                pool.getOwnerThreads(uTableToken, owners);
                Assert.assertEquals("[" + otherThread.get() + "]", owners.toString());
                owners.clear();

                // the failed lock attempt kept no slot, so this thread's next reader takes the first
                // slot again
                try (TableReader ignore = pool.get(uTableToken)) {
                    pool.getOwnerThreads(uTableToken, owners);
                    Assert.assertEquals("[" + thread + "," + otherThread.get() + "]", owners.toString());
                    owners.clear();
                }
            } finally {
                isReleased.countDown();
                holder.join();
            }
            Assert.assertNull(holderError.get());
            pool.getOwnerThreads(uTableToken, owners);
            Assert.assertEquals("[]", owners.toString());

            // the lock of this thread holds every slot with no tenant
            Assert.assertTrue(pool.lock(uTableToken));
            try {
                pool.getOwnerThreads(uTableToken, owners);
                Assert.assertEquals("[]", owners.toString());
            } finally {
                pool.unlock(uTableToken);
            }
            pool.getOwnerThreads(uTableToken, owners);
            Assert.assertEquals("[]", owners.toString());
        }, poolConfig);
    }

    @Test
    public void testGetReaderFailure() throws Exception {
        final int N = 3;
        final int K = 40;
        AtomicInteger locked = new AtomicInteger(1);

        TestFilesFacade ff = new TestFilesFacade() {
            int count = N;

            @Override
            public long openRO(LPSZ name) {
                count--;
                if (Utf8s.endsWithAscii(name, TableUtils.META_FILE_NAME) && locked.get() == 1) {
                    return -1;
                }
                return super.openRO(name);
            }

            @Override
            public boolean wasCalled() {
                return count < N;
            }
        };

        assertWithPool(pool -> {
            for (int i = 0; i < 3; i++) {
                try {
                    pool.get(uTableToken);
                    Assert.fail();
                } catch (CairoException ignored) {
                }

                Assert.assertEquals(0, pool.getBusyCount());
            }

            locked.set(0);
            ObjHashSet<TableReader> readers = new ObjHashSet<>();
            for (int i = 0; i < K; i++) {
                Assert.assertTrue(readers.add(pool.get(uTableToken)));
            }

            Assert.assertEquals(K, pool.getBusyCount());
            Assert.assertEquals(K, readers.size());

            for (int i = 0; i < K; i++) {
                TableReader reader = readers.get(i);
                Assert.assertTrue(reader.isOpen());
                reader.close();
            }
        }, new DefaultTestCairoConfiguration(root) {
            @Override
            public @NotNull FilesFacade getFilesFacade() {
                return ff;
            }

            @Override
            public long getSpinLockTimeout() {
                return 1;
            }
        });

        Assert.assertTrue(ff.wasCalled());
    }

    @Test
    public void testGetReaderWhenPoolClosed() throws Exception {
        assertWithPool(pool -> {
            pool.close();

            try {
                pool.get(uTableToken);
                Assert.fail();
            } catch (PoolClosedException ignored) {
            }
        });
    }

    @SuppressWarnings("InfiniteLoopStatement")
    @Test
    public void testGetReadersBeforeFailure() throws Exception {
        assertWithPool(pool -> {
            ObjList<TableReader> readers = new ObjList<>();
            try {
                do {
                    readers.add(pool.get(uTableToken));
                } while (true);
            } catch (EntryUnavailableException e) {
                Assert.assertEquals(pool.getMaxEntries(), readers.size());
            } finally {
                for (int i = 0, n = readers.size(); i < n; i++) {
                    readers.getQuick(i).close();
                }
            }
        });
    }

    @Test
    public void testGoActiveAtTxnDowngradeIsolatesSymbolMapFailureAndMetadataCloseIsolatesTransitionMeta() throws Exception {
        execute("CREATE TABLE fp_meta_sym (s1 SYMBOL, s2 SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO fp_meta_sym VALUES ('a', 'x', 1, '2024-01-01T00:00:00.000000Z')");
        final TableToken tableToken = engine.verifyTableName("fp_meta_sym");
        final AtomicBoolean isMetaMunmapNonError = new AtomicBoolean();
        final AtomicBoolean isTransitionMetaMunmapError = new AtomicBoolean();
        final AtomicBoolean isCopyTransitionMunmapError = new AtomicBoolean();
        final AtomicBoolean isPageSizeFailing = new AtomicBoolean();
        final AtomicBoolean isSym1MunmapFailing = new AtomicBoolean();
        final AtomicBoolean isSym2Munmapped = new AtomicBoolean();
        final AtomicInteger metaMunmapCount = new AtomicInteger();
        final ConcurrentHashMap<Long, String> openFds = new ConcurrentHashMap<>();
        final ConcurrentHashMap<Long, String> mappedAddrs = new ConcurrentHashMap<>();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                openFds.remove(fd);
                return super.close(fd);
            }

            @Override
            public long getPageSize() {
                if (isPageSizeFailing.compareAndSet(true, false)) {
                    throw CairoException.critical(0).put("injected TableReaderMetadata ctor pageSize failure");
                }
                return super.getPageSize();
            }

            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                final long addr = super.mmap(fd, len, offset, flags, memoryTag);
                final String path = openFds.get(fd);
                if (addr != -1 && path != null) {
                    mappedAddrs.put(addr, path);
                }
                return addr;
            }

            @Override
            public void munmap(long address, long size, int memoryTag) {
                final String path = mappedAddrs.get(address);
                if (path != null && path.endsWith(TableUtils.META_FILE_NAME)
                        && isCalledFrom("TableReaderMetadata.close")) {
                    if (isCopyTransitionMunmapError.compareAndSet(true, false)) {
                        throw new CairoError("injected copy transitionMeta close Error");
                    }
                    final int n = metaMunmapCount.incrementAndGet();
                    if (n == 1 && isMetaMunmapNonError.compareAndSet(true, false)) {
                        throw CairoException.critical(0).put("injected metaMem non-error close failure");
                    }
                    if (n == 2 && isTransitionMetaMunmapError.compareAndSet(true, false)) {
                        throw new CairoError("injected transitionMeta close Error");
                    }
                }
                if (path != null && path.contains("s1.")
                        && isCalledFrom("TableReader.freeSymbolMapReaders")
                        && isSym1MunmapFailing.compareAndSet(true, false)) {
                    throw CairoException.critical(0).put("injected s1 symbol map close failure");
                }
                if (path != null && path.contains("s2.")
                        && isCalledFrom("TableReader.freeSymbolMapReaders")) {
                    isSym2Munmapped.set(true);
                }
                mappedAddrs.remove(address);
                super.munmap(address, size, memoryTag);
            }

            @Override
            public long openRO(LPSZ name) {
                final long fd = super.openRO(name);
                if (fd > -1) {
                    openFds.put(fd, name.asAsciiCharSequence().toString());
                }
                return fd;
            }
        };

        final CairoConfiguration customConfig = new DefaultTestCairoConfiguration(root) {
            @Override
            public @NotNull FilesFacade getFilesFacade() {
                return ff;
            }
        };

        assertWithPool(pool -> {
            // Case 1: TableReaderMetadata.<init> failure folds cleanup and leaks neither path nor metaMem.
            isPageSizeFailing.set(true);
            try {
                //noinspection resource
                new TableReaderMetadata(customConfig, tableToken);
                Assert.fail("expected CairoException from TableReaderMetadata.<init>");
            } catch (CairoException expected) {
                TestUtils.assertContains(expected.getFlyweightMessage(), "injected TableReaderMetadata ctor pageSize failure");
            } finally {
                isPageSizeFailing.set(false);
            }

            // Case 2a: TableReaderMetadata.close() with metaMem and transitionMeta both open must still
            // attempt transitionMeta after metaMem throws, promote transitionMeta's CairoError over
            // metaMem's non-Error CairoException, and allow retry close to release both mappings cleanly.
            final TableReaderMetadata srcMeta = new TableReaderMetadata(customConfig, tableToken);
            final TableReaderMetadata targetMeta = new TableReaderMetadata(customConfig, tableToken);
            final TableReaderMetadata copyMeta = new TableReaderMetadata(customConfig, tableToken);
            try {
                srcMeta.loadMetadata();
                targetMeta.loadMetadata();
                final long v0 = targetMeta.getMetadataVersion();
                execute("ALTER TABLE fp_meta_sym ADD COLUMN extra INT");
                Assert.assertTrue(targetMeta.prepareTransition(v0 + 1));

                isMetaMunmapNonError.set(true);
                isTransitionMetaMunmapError.set(true);
                metaMunmapCount.set(0);
                try {
                    targetMeta.close();
                    Assert.fail("expected CairoError from transitionMeta.close()");
                } catch (CairoError expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "injected transitionMeta close Error");
                    Assert.assertEquals(1, expected.getSuppressed().length);
                    TestUtils.assertContains(((CairoException) expected.getSuppressed()[0]).getFlyweightMessage(),
                            "injected metaMem non-error close failure");
                } finally {
                    isMetaMunmapNonError.set(false);
                    isTransitionMetaMunmapError.set(false);
                }
                targetMeta.close();

                // Case 2b: Copy metadata with allocated metaCopyMem and open transitionMeta frees
                // metaCopyMem immediately even when transitionMeta throws.
                final long metaMemBaseline = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_METADATA_READER);
                copyMeta.loadFrom(srcMeta);
                Assert.assertTrue("loadFrom must allocate metaCopyMem",
                        Unsafe.getMemUsedByTag(MemoryTag.NATIVE_METADATA_READER) > metaMemBaseline);
                Assert.assertTrue(copyMeta.prepareTransition(v0 + 1));
                isCopyTransitionMunmapError.set(true);
                try {
                    copyMeta.close();
                    Assert.fail("expected CairoError from copy transitionMeta.close()");
                } catch (CairoError expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "injected copy transitionMeta close Error");
                } finally {
                    isCopyTransitionMunmapError.set(false);
                }
                Assert.assertEquals("metaCopyMem must be freed before retry",
                        metaMemBaseline, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_METADATA_READER));
                copyMeta.close();
            } finally {
                Misc.free(srcMeta);
                Misc.free(targetMeta);
                Misc.free(copyMeta);
            }
            Assert.assertTrue("all metadata fds must be closed: " + openFds.values(), openFds.isEmpty());

            // Case 3: TableReader.goActiveAtTxn() downgrade isolates symbol map reader failures,
            // still closes remaining symbol map readers (s2) and columns, and allows retry close to clean s1.
            try (TableReader ogReader = new TableReader(0, customConfig, tableToken, engine.getTxnScoreboardPool(), null, messageBus, null)) {
                ogReader.openPartition(0);
                execute("INSERT INTO fp_meta_sym VALUES ('b', 'y', 2, '2024-01-02T00:00:00.000000Z', 42)");
                final TableReader newerReader = new TableReader(1, customConfig, tableToken, engine.getTxnScoreboardPool(), null, messageBus, null);
                try {
                    newerReader.openPartition(0);
                    newerReader.openPartition(1);
                    newerReader.getSymbolMapReader(0).valueOf(0);
                    newerReader.getSymbolMapReader(1).valueOf(0);
                    isSym1MunmapFailing.set(true);
                    isSym2Munmapped.set(false);
                    try {
                        newerReader.goActiveAtTxn(ogReader);
                        Assert.fail("expected CairoException from s1 symbol map close during downgrade");
                    } catch (CairoException expected) {
                        TestUtils.assertContains(expected.getFlyweightMessage(), "injected s1 symbol map close failure");
                        Assert.assertFalse("s1 munmap fault must have fired", isSym1MunmapFailing.get());
                        Assert.assertTrue("s2 symbol map must still be unmapped despite s1 throwing", isSym2Munmapped.get());
                    } finally {
                        isSym1MunmapFailing.set(false);
                    }
                } finally {
                    // Retry close finishes retained s1 symbol map reader without NPE or leaks.
                    newerReader.close();
                }
            }
            Assert.assertTrue("all fds must be closed after downgrade failure test: " + openFds.values(), openFds.isEmpty());
        }, customConfig);
    }

    @Test
    public void testLockBusyReader() throws Exception {
        assertWithPool(new PoolAwareCode() {

            @Override
            public void run(ReaderPool pool) throws Exception {
                TableModel model = new TableModel(configuration, "x", PartitionBy.NONE).col("ts", ColumnType.DATE);
                AbstractCairoTest.create(model);
                final TableToken nameX = engine.verifyTableName("x");

                final int N = 10_000;
                for (int i = 0; i < N; i++) {
                    testLockBusyReaderRollTheDice(pool, nameX);
                }
            }

            private void testLockBusyReaderRollTheDice(ReaderPool pool, TableToken nameX) throws BrokenBarrierException, InterruptedException {
                final CyclicBarrier start = new CyclicBarrier(2);
                final SOCountDownLatch halt = new SOCountDownLatch(1);
                final AtomicReference<TableReader> ref = new AtomicReference<>();
                new Thread(() -> {
                    try {
                        // start together with main thread
                        start.await();
                        // try to get reader from pool
                        ref.set(pool.get(nameX));
                    } catch (Throwable ignored) {
                    } finally {
                        Path.clearThreadLocals();
                        // the end
                        halt.countDown();
                    }
                }).start();

                // start together with the thread
                start.await();

                // get a lock
                boolean couldLock = pool.lock(nameX);

                // wait until thread stops
                halt.await();

                // assert
                if (couldLock) {
                    pool.unlock(nameX);
                    Assert.assertNull(ref.get());
                } else {
                    TableReader reader = ref.get();
                    Assert.assertNotNull(reader);
                    reader.close();
                }
            }
        });
    }

    @Test
    public void testLockMultipleReaders() throws Exception {
        assertWithPool(pool -> {
            ObjHashSet<TableReader> readers = new ObjHashSet<>();
            try {
                for (int i = 0; i < 64; i++) {
                    Assert.assertTrue(readers.add(pool.get(uTableToken)));
                }
                Assert.assertEquals(64, pool.getBusyCount());

                for (int i = 0, n = readers.size(); i < n; i++) {
                    TableReader reader = readers.get(i);
                    Assert.assertTrue(reader.isOpen());
                    reader.close();
                }

                Assert.assertTrue(pool.lock(uTableToken));
                Assert.assertEquals(0, pool.getBusyCount());
                for (int i = 0, n = readers.size(); i < n; i++) {
                    Assert.assertFalse(readers.get(i).isOpen());
                }
                pool.unlock(uTableToken);
            } finally {
                // Release readers on failure
                // In OSX the number of shared memory system-wide can be quite small
                // close readers to release shared memory
                for (int i = 0, n = readers.size(); i < n; i++) {
                    TableReader reader = readers.get(i);
                    if (reader.isOpen()) {
                        reader.close();
                    }
                }
            }
        });
    }

    @Test
    public void testLockRace() throws Exception {
        assertWithPool(pool -> {
            AtomicInteger successCount = new AtomicInteger();
            AtomicInteger failureCount = new AtomicInteger();
            AtomicInteger exceptionCount = new AtomicInteger();
            CyclicBarrier barrier = new CyclicBarrier(2);
            CountDownLatch stopLatch = new CountDownLatch(2);

            TableToken xTableToken = new TableToken("x", "x", null, 123, false, false, false);

            final Runnable runnable = () -> {
                try {
                    barrier.await();
                    if (pool.lock(xTableToken)) {
                        successCount.incrementAndGet();
                    } else {
                        failureCount.incrementAndGet();
                    }
                } catch (Exception e) {
                    exceptionCount.incrementAndGet();
                    e.printStackTrace();
                } finally {
                    stopLatch.countDown();
                }
            };

            new Thread(runnable).start();
            new Thread(runnable).start();

            Assert.assertTrue(stopLatch.await(2, TimeUnit.SECONDS));
            Assert.assertEquals(0, exceptionCount.get());
            Assert.assertEquals(1, successCount.get());
            Assert.assertEquals(1, failureCount.get());
        });
    }

    @Test
    public void testLockRaceAgainstGet() throws Exception {
        assertWithPool(pool -> {
            TableModel model = new TableModel(configuration, "x", PartitionBy.NONE).col("ts", ColumnType.DATE);
            AbstractCairoTest.create(model);

            TableToken xTableToken = engine.verifyTableName("x");
            for (int k = 0; k < 10; k++) {
                // allocate 32 readers to get to the start race at edge of next entry
                int n = 64;
                TableReader[] readers = new TableReader[n];
                try {
                    for (int i = 0; i < n; i++) {
                        readers[i] = pool.get(xTableToken);
                        Assert.assertNotNull(readers[i]);
                    }

                    CyclicBarrier barrier = new CyclicBarrier(2);
                    CountDownLatch latch = new CountDownLatch(1);

                    new Thread(() -> {
                        try {
                            barrier.await();
                            boolean locked = pool.lock(xTableToken);
                            if (locked) {
                                pool.unlock(xTableToken);
                            }
                        } catch (Exception e) {
                            e.printStackTrace();
                        } finally {
                            latch.countDown();
                        }
                    }).start();

                    barrier.await();
                    try {
                        pool.get(xTableToken).close();
                    } catch (EntryLockedException ignore) {
                    }
                    Assert.assertTrue(latch.await(2, TimeUnit.SECONDS));
                } finally {
                    for (int i = 0; i < n; i++) {
                        readers[i].close();
                    }
                }
            }
        });
    }

    @Test
    public void testLockUnlock() throws Exception {
        // create tables
        AbstractCairoTest.create(new TableModel(configuration, "x", PartitionBy.NONE).col("ts", ColumnType.DATE));
        AbstractCairoTest.create(new TableModel(configuration, "y", PartitionBy.NONE).col("ts", ColumnType.DATE));

        assertWithPool(pool -> {
            TableReader x, y;
            TableToken xTableToken = engine.verifyTableName("x");
            x = pool.get(xTableToken);
            Assert.assertNotNull(x);

            y = pool.get(uTableToken);
            Assert.assertNotNull(y);

            // expect lock to fail because we have "x" open
            Assert.assertFalse(pool.lock(xTableToken));

            x.close();

            // expect lock to succeed after we closed "x"
            Assert.assertTrue(pool.lock(xTableToken));

            // expect "x" to be physically closed
            Assert.assertFalse(x.isOpen());

            // "x" is locked, expect this to fail
            try {
                Assert.assertNull(pool.get(xTableToken));
            } catch (EntryLockedException ignored) {
            }

            pool.unlock(xTableToken);

            x = pool.get(xTableToken);
            Assert.assertNotNull(x);
            x.close();

            Assert.assertTrue(x.isOpen());

            Assert.assertTrue(y.isOpen());
            y.close();

            pool.close();

            Assert.assertFalse(y.isOpen());

            // "x" was not busy and should be closed by factory
            Assert.assertFalse(x.isOpen());
        });
    }

    @Test
    public void testLockUnlockMultiple() throws Exception {
        assertWithPool(pool -> {
            TableReader r1 = pool.get(uTableToken);
            TableReader r2 = pool.get(uTableToken);
            r1.close();
            Assert.assertFalse(pool.lock(uTableToken));
            r2.close();
            Assert.assertTrue(pool.lock(uTableToken));
            pool.unlock(uTableToken);
        });
    }

    @Test
    public void testReaderDoubleClose() throws Exception {
        assertWithPool(pool -> {
            class Listener implements PoolListener {
                private final IntList events = new IntList();
                private final ObjList<TableToken> names = new ObjList<>();

                @Override
                public void onEvent(byte factoryType, long thread, TableToken tableToken, short event, short segment, short position) {
                    names.add(tableToken);
                    events.add(event);
                }
            }

            Listener listener = new Listener();
            pool.setPoolListener(listener);

            TableReader reader = pool.get(uTableToken);

            Assert.assertNotNull(reader);
            Assert.assertTrue(reader.isOpen());
            Assert.assertEquals(1, pool.getBusyCount());
            reader.close();
            Assert.assertEquals(0, pool.getBusyCount());
            try {
                reader.close();
                Assert.fail();
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "double close");
            }
        });
    }

    @Test
    public void testSerialOpenClose() throws Exception {
        assertWithPool(pool -> {
            TableReader firstReader = null;
            for (int i = 0; i < 1000; i++) {
                try (TableReader reader = pool.get(uTableToken)) {
                    if (firstReader == null) {
                        firstReader = reader;
                    }
                    Assert.assertNotNull(reader);
                    Assert.assertSame(firstReader, reader);
                }
            }
        });
    }

    @Test
    public void testUnlockByAnotherThread() throws Exception {
        assertWithPool(pool -> {
            TableToken tableToken = new TableToken("Ургант", "Ургант", null, 123, false, false, false);
            Assert.assertTrue(pool.lock(tableToken));
            AtomicInteger errors = new AtomicInteger();

            CountDownLatch latch = new CountDownLatch(1);
            new Thread(() -> {
                try {
                    try {
                        pool.unlock(tableToken);
                        Assert.fail();
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "Not the lock owner of Ургант");
                    }
                } catch (Throwable e) {
                    e.printStackTrace();
                    errors.incrementAndGet();
                } finally {
                    latch.countDown();
                }
            }).start();

            Assert.assertTrue(latch.await(2, TimeUnit.SECONDS));
            Assert.assertEquals(0, errors.get());

            try {
                pool.get(tableToken);
                Assert.fail();
            } catch (EntryLockedException ignore) {
            }
            pool.unlock(tableToken);
        });
    }

    @Test
    public void testUnlockNonExisting() throws Exception {
        assertWithPool(pool -> {
            AtomicInteger counter = new AtomicInteger();
            pool.setPoolListener((factoryType, thread, name, event, segment, position) -> {
                if (event == PoolListener.EV_NOT_LOCKED) {
                    counter.incrementAndGet();
                }
            });

            TableToken tableToken = new TableToken("xyz", "xyz", null, 123, false, false, false);
            pool.unlock(tableToken);
            Assert.assertEquals(1, counter.get());
        });
    }

    private static boolean isCalledFrom(String classAndMethod) {
        final int dotIdx = classAndMethod.indexOf('.');
        final String classSuffix = dotIdx > 0 ? "." + classAndMethod.substring(0, dotIdx) : null;
        final String methodName = dotIdx > 0 ? classAndMethod.substring(dotIdx + 1) : classAndMethod;
        for (StackTraceElement frame : Thread.currentThread().getStackTrace()) {
            if (methodName.equals(frame.getMethodName())
                    && (classSuffix == null || frame.getClassName().endsWith(classSuffix))) {
                return true;
            }
        }
        return false;
    }

    // Locks the entry of the table on another thread, and unlocks it there when locked: the thread that locks must
    // be the one that unlocks. Returns whether it locked.
    private static boolean lockAndUnlockInThread(ReaderPool pool, TableToken tableToken) throws InterruptedException {
        final AtomicBoolean isLocked = new AtomicBoolean();
        final AtomicReference<Throwable> error = new AtomicReference<>();
        final Thread thread = new Thread(() -> {
            try {
                if (pool.lock(tableToken)) {
                    isLocked.set(true);
                    pool.unlock(tableToken);
                }
            } catch (Throwable th) {
                error.set(th);
            } finally {
                Path.clearThreadLocals();
            }
        });
        thread.start();
        thread.join();
        if (error.get() != null) {
            throw new AssertionError(error.get());
        }
        return isLocked.get();
    }

    private static CairoConfiguration poolConfiguration(int segmentSize, int maxSegments) {
        return new DefaultTestCairoConfiguration(root) {
            @Override
            public int getPoolSegmentSize() {
                return segmentSize;
            }

            @Override
            public int getReaderPoolMaxSegments() {
                return maxSegments;
            }
        };
    }

    private void assertWithPool(PoolAwareCode code) throws Exception {
        assertWithPool(code, configuration);
    }

    private void assertWithPool(PoolAwareCode code, final CairoConfiguration configuration) throws Exception {
        assertMemoryLeak(() -> {
            try (ReaderPool pool = new ReaderPool(configuration, engine.getTxnScoreboardPool(), messageBus)) {
                code.run(pool);
            }
        });
    }

    private interface PoolAwareCode {
        void run(ReaderPool pool) throws Exception;
    }
}
