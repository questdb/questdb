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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.pool.PoolListener;
import io.questdb.cairo.wal.QdbrWalLocker;
import io.questdb.cairo.wal.WalLocker;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.std.FilesFacade;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

public class WalWriterPoolTest extends AbstractCairoTest {

    @Test
    public void testDroppedTableWriterCloseWhenUnpoolableDoesNotDoubleClose() throws Exception {
        assertMemoryLeak(() -> {
            final CairoConfiguration config = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath());
            try (PoolingEngine poolingEngine = new PoolingEngine(config)) {
                poolingEngine.shouldPool = false;
                poolingEngine.execute("CREATE TABLE w (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final TableToken token = poolingEngine.verifyTableName("w");
                final WalWriter writer = poolingEngine.getWalWriter(token);
                poolingEngine.execute("DROP TABLE w");
                writer.close();
                Assert.assertFalse(writer.isOpen());
                Assert.assertTrue(poolingEngine.lockWalWriters(token));
                poolingEngine.unlockWalWriters(token);
            }
        });
    }

    @Test
    public void testLockWalWritersFailsWhileDroppedTableWriterCloses() throws Exception {
        assertLockWalWritersFailsDuringClose(true, true);
    }

    @Test
    public void testLockWalWritersFailsWhileUnpoolableWriterCloses() throws Exception {
        assertLockWalWritersFailsDuringClose(false, false);
    }

    @Test
    public void testReleaseIdleUnpoolableWalWritersLeavesWriterInUse() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken token = createWalTable();
            try (PoolingEngine poolingEngine = new PoolingEngine()) {
                final WalWriter idle = poolingEngine.getWalWriter(token);
                final WalWriter busy = poolingEngine.getWalWriter(token);
                Assert.assertEquals(1, idle.getWalId());
                Assert.assertEquals(2, busy.getWalId());
                idle.close();
                Assert.assertTrue(idle.isOpen());

                Assert.assertFalse(poolingEngine.releaseIdleUnpoolableWalWriters());
                Assert.assertTrue(idle.isOpen());

                poolingEngine.shouldPool = false;
                Assert.assertTrue(poolingEngine.releaseIdleUnpoolableWalWriters());
                Assert.assertFalse(idle.isOpen());
                Assert.assertTrue(busy.isOpen());
                appendRow(busy);
                busy.commit();
                busy.close();
                Assert.assertFalse(busy.isOpen());
            }
        });
    }

    @Test
    public void testUnpoolableWriterCloseFailureStillReleasesPoolSlot() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken token = createWalTable();
            final AtomicBoolean failClose = new AtomicBoolean();
            final FilesFacade failingFf = new TestFilesFacadeImpl() {
                @Override
                public boolean close(long fd) {
                    final boolean closed = super.close(fd);
                    if (failClose.compareAndSet(true, false)) {
                        throw CairoException.critical(0).put("simulated close failure");
                    }
                    return closed;
                }
            };
            final CairoConfiguration config = new DefaultTestCairoConfiguration(root) {
                @Override
                public FilesFacade getFilesFacade() {
                    return failingFf;
                }
            };
            try (PoolingEngine poolingEngine = new PoolingEngine(config)) {
                poolingEngine.shouldPool = false;
                final WalWriter writer = poolingEngine.getWalWriter(token);
                appendRow(writer);
                writer.commit();
                failClose.set(true);
                try {
                    writer.close();
                    Assert.fail("expected simulated close failure");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "simulated close failure");
                }
                Assert.assertFalse(writer.isOpen());
                Assert.assertTrue(poolingEngine.lockWalWriters(token));
                poolingEngine.unlockWalWriters(token);
                try (WalWriter next = poolingEngine.getWalWriter(token)) {
                    Assert.assertNotSame(writer, next);
                    Assert.assertEquals(2, next.getWalId());
                }
            }
        });
    }

    @Test
    public void testUnpoolableWriterCloseWhenAnotherThreadBorrowsBeforeTakeBack() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken token = createWalTable();
            try (PoolingEngine poolingEngine = new PoolingEngine()) {
                final WalWriter writer = poolingEngine.getWalWriter(token);
                final CountDownLatch borrowed = new CountDownLatch(1);
                final CountDownLatch allowHelperClose = new CountDownLatch(1);
                final AtomicReference<WalWriter> helperWriter = new AtomicReference<>();
                final AtomicReference<Throwable> helperError = new AtomicReference<>();
                final Thread helper = new Thread(() -> {
                    try {
                        helperWriter.set(poolingEngine.getWalWriter(token));
                        borrowed.countDown();
                        TestUtils.await(allowHelperClose);
                        final WalWriter borrowedWriter = helperWriter.get();
                        appendRow(borrowedWriter);
                        borrowedWriter.commit();
                        borrowedWriter.close();
                    } catch (Throwable th) {
                        helperError.set(th);
                        borrowed.countDown();
                    }
                });

                final Thread returnThread = Thread.currentThread();
                final AtomicInteger returnCalls = new AtomicInteger();
                poolingEngine.onShouldPoolWalWriter = () -> {
                    if (Thread.currentThread() == returnThread) {
                        if (returnCalls.getAndIncrement() == 0) {
                            return true;
                        }
                        poolingEngine.shouldPool = false;
                        poolingEngine.onShouldPoolWalWriter = null;
                        helper.start();
                        TestUtils.await(borrowed);
                        return false;
                    }
                    return poolingEngine.shouldPool;
                };

                try {
                    writer.close();
                    Assert.assertEquals(2, returnCalls.get());
                    Assert.assertSame(writer, helperWriter.get());
                    Assert.assertTrue("takeBackAndClose must not close a writer borrowed by another thread", writer.isOpen());
                } finally {
                    allowHelperClose.countDown();
                    helper.join();
                }
                if (helperError.get() != null) {
                    throw new AssertionError(helperError.get());
                }
                Assert.assertFalse(writer.isOpen());
                Assert.assertTrue(poolingEngine.lockWalWriters(token));
                poolingEngine.unlockWalWriters(token);
            }
        });
    }

    @Test
    public void testUnpoolableWriterCloseWhenAnotherThreadReleasesBeforeTakeBack() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken token = createWalTable();
            try (PoolingEngine poolingEngine = new PoolingEngine()) {
                final WalWriter writer = poolingEngine.getWalWriter(token);
                final AtomicBoolean evictedByHelper = new AtomicBoolean();
                final AtomicReference<Throwable> helperError = new AtomicReference<>();

                final Thread returnThread = Thread.currentThread();
                final AtomicInteger returnCalls = new AtomicInteger();
                poolingEngine.onShouldPoolWalWriter = () -> {
                    if (Thread.currentThread() == returnThread) {
                        if (returnCalls.getAndIncrement() == 0) {
                            return true;
                        }
                        poolingEngine.shouldPool = false;
                        poolingEngine.onShouldPoolWalWriter = null;
                        final Thread helper = new Thread(() -> {
                            try {
                                evictedByHelper.set(poolingEngine.releaseIdleUnpoolableWalWriters());
                            } catch (Throwable th) {
                                helperError.set(th);
                            }
                        });
                        helper.start();
                        try {
                            helper.join();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(e);
                        }
                        return false;
                    }
                    return poolingEngine.shouldPool;
                };

                writer.close();
                if (helperError.get() != null) {
                    throw new AssertionError(helperError.get());
                }
                Assert.assertEquals(2, returnCalls.get());
                Assert.assertTrue(evictedByHelper.get());
                Assert.assertFalse(writer.isOpen());
                Assert.assertTrue(poolingEngine.lockWalWriters(token));
                poolingEngine.unlockWalWriters(token);
            }
        });
    }

    @Test
    public void testWriterTheEngineDoesNotPoolClosesOnReturn() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken token = createWalTable();
            try (PoolingEngine poolingEngine = new PoolingEngine()) {
                final WalWriter writer = poolingEngine.getWalWriter(token);
                Assert.assertEquals(1, writer.getWalId());
                writer.close();
                Assert.assertTrue(writer.isOpen());

                poolingEngine.shouldPool = false;
                Assert.assertSame(writer, poolingEngine.getWalWriter(token));
                appendRow(writer);
                writer.commit();
                writer.close();
                Assert.assertFalse(writer.isOpen());
                try (WalWriter next = poolingEngine.getWalWriter(token)) {
                    Assert.assertEquals(2, next.getWalId());
                }

                poolingEngine.shouldPool = true;
                try (WalWriter next = poolingEngine.getWalWriter(token)) {
                    Assert.assertEquals(3, next.getWalId());
                }
                try (WalWriter next = poolingEngine.getWalWriter(token)) {
                    Assert.assertEquals(3, next.getWalId());
                }
            }
        });
    }

    private static void appendRow(WalWriter writer) {
        final TableWriter.Row row = writer.newRow(0);
        row.putInt(0, 42);
        row.append();
    }

    private static void assertLockWalWritersFailsDuringClose(boolean shouldPool, boolean dropTable) throws Exception {
        assertMemoryLeak(() -> {
            final CairoConfiguration config = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath());
            final CountDownLatch inDoClose = new CountDownLatch(1);
            final CountDownLatch allowUnlock = new CountDownLatch(1);
            final AtomicBoolean sawCloseEvent = new AtomicBoolean();
            final short expectedEvent = dropTable ? PoolListener.EV_DROPPED : PoolListener.EV_OUT_OF_POOL_CLOSE;
            final PausingWalLocker locker = new PausingWalLocker(inDoClose, allowUnlock);
            try (PoolingEngine poolingEngine = new PoolingEngine(config, locker)) {
                poolingEngine.shouldPool = shouldPool;
                poolingEngine.execute("CREATE TABLE w (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final TableToken token = poolingEngine.verifyTableName("w");
                poolingEngine.setPoolListener((factoryType, thread, tableToken, event, segment, position) -> {
                    if (factoryType == PoolListener.SRC_WAL_WRITER && event == expectedEvent) {
                        sawCloseEvent.set(true);
                    }
                });
                final WalWriter writer = poolingEngine.getWalWriter(token);
                appendRow(writer);
                writer.commit();
                if (dropTable) {
                    poolingEngine.execute("DROP TABLE w");
                }

                final AtomicReference<Throwable> closerError = new AtomicReference<>();
                final Thread closer = new Thread(() -> {
                    try {
                        writer.close();
                    } catch (Throwable th) {
                        closerError.set(th);
                        inDoClose.countDown();
                    }
                });

                boolean isLockedDuringClose = false;
                closer.start();
                try {
                    TestUtils.await(inDoClose);
                    isLockedDuringClose = poolingEngine.lockWalWriters(token);
                    if (isLockedDuringClose) {
                        poolingEngine.unlockWalWriters(token);
                    }
                } finally {
                    allowUnlock.countDown();
                    closer.join();
                }

                if (closerError.get() != null) {
                    throw new AssertionError(closerError.get());
                }
                Assert.assertFalse(
                        "lockWalWriters must fail while WalWriter.doClose() still holds the WAL lock",
                        isLockedDuringClose
                );
                Assert.assertFalse(writer.isOpen());
                Assert.assertTrue(sawCloseEvent.get());
                Assert.assertTrue(poolingEngine.lockWalWriters(token));
                poolingEngine.unlockWalWriters(token);
            }
        });
    }

    private static TableToken createWalTable() throws Exception {
        execute("CREATE TABLE w (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        return engine.verifyTableName("w");
    }

    private static class PoolingEngine extends CairoEngine {
        volatile BooleanSupplier onShouldPoolWalWriter;
        volatile boolean shouldPool = true;

        PoolingEngine() {
            super(AbstractCairoTest.configuration);
        }

        PoolingEngine(CairoConfiguration configuration) {
            super(configuration);
        }

        PoolingEngine(CairoConfiguration configuration, WalLocker walLocker) {
            super(configuration, walLocker);
        }

        @Override
        public boolean shouldPoolWalWriter(TableToken tableToken) {
            final BooleanSupplier hook = onShouldPoolWalWriter;
            if (hook != null) {
                return hook.getAsBoolean();
            }
            return shouldPool;
        }
    }

    private static class PausingWalLocker implements WalLocker {
        private final CountDownLatch allowUnlock;
        private final WalLocker delegate = new QdbrWalLocker();
        private final CountDownLatch inDoClose;

        PausingWalLocker(CountDownLatch inDoClose, CountDownLatch allowUnlock) {
            this.inDoClose = inDoClose;
            this.allowUnlock = allowUnlock;
        }

        @Override
        public void clear() {
            delegate.clear();
        }

        @Override
        public void clearTable(TableToken token) {
            delegate.clearTable(token);
        }

        @Override
        public void close() {
            delegate.close();
        }

        @Override
        public boolean isSegmentLocked(TableToken token, int walId, int segmentId) {
            return delegate.isSegmentLocked(token, walId, segmentId);
        }

        @Override
        public boolean isWalLocked(TableToken token, int walId) {
            return delegate.isWalLocked(token, walId);
        }

        @Override
        public int lockPurge(TableToken token, int walId) {
            return delegate.lockPurge(token, walId);
        }

        @Override
        public void lockWriter(TableToken token, int walId, int minSegmentId) {
            delegate.lockWriter(token, walId, minSegmentId);
        }

        @Override
        public void setWalSegmentMinId(TableToken token, int walId, int newMinSegmentId) {
            delegate.setWalSegmentMinId(token, walId, newMinSegmentId);
        }

        @Override
        public void unlockPurge(TableToken token, int walId) {
            delegate.unlockPurge(token, walId);
        }

        @Override
        public void unlockWriter(TableToken token, int walId) {
            inDoClose.countDown();
            TestUtils.await(allowUnlock);
            delegate.unlockWriter(token, walId);
        }
    }
}
