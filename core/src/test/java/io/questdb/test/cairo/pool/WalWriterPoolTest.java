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
import java.util.concurrent.atomic.AtomicReference;

public class WalWriterPoolTest extends AbstractCairoTest {

    @Test
    public void testDroppedTableWriterCloseWhenNotKeptDoesNotDoubleClose() throws Exception {
        assertMemoryLeak(() -> {
            final CairoConfiguration config = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath());
            try (KeepingEngine keepingEngine = new KeepingEngine(config)) {
                keepingEngine.isKept = false;
                keepingEngine.execute("CREATE TABLE w (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final TableToken token = keepingEngine.verifyTableName("w");
                final WalWriter writer = keepingEngine.getWalWriter(token);
                keepingEngine.execute("DROP TABLE w");
                writer.close();
                Assert.assertFalse(writer.isOpen());
                Assert.assertTrue(keepingEngine.lockWalWriters(token));
                keepingEngine.unlockWalWriters(token);
            }
        });
    }

    @Test
    public void testLockWalWritersFailsWhileDroppedTableWriterCloses() throws Exception {
        assertLockWalWritersFailsDuringClose(true, true);
    }

    @Test
    public void testLockWalWritersFailsWhileNonKeptWriterCloses() throws Exception {
        assertLockWalWritersFailsDuringClose(false, false);
    }

    @Test
    public void testNonKeptWriterCloseFailureStillReleasesPoolSlot() throws Exception {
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
            try (KeepingEngine keepingEngine = new KeepingEngine(config)) {
                keepingEngine.isKept = false;
                final WalWriter writer = keepingEngine.getWalWriter(token);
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
                Assert.assertTrue(keepingEngine.lockWalWriters(token));
                keepingEngine.unlockWalWriters(token);
                try (WalWriter next = keepingEngine.getWalWriter(token)) {
                    Assert.assertNotSame(writer, next);
                    Assert.assertEquals(2, next.getWalId());
                }
            }
        });
    }

    @Test
    public void testNonKeptWriterCloseWhenAnotherThreadBorrowsBeforeTakeBack() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken token = createWalTable();
            try (KeepingEngine keepingEngine = new KeepingEngine()) {
                final WalWriter writer = keepingEngine.getWalWriter(token);
                final CountDownLatch borrowed = new CountDownLatch(1);
                final CountDownLatch allowHelperClose = new CountDownLatch(1);
                final AtomicReference<WalWriter> helperWriter = new AtomicReference<>();
                final AtomicReference<Throwable> helperError = new AtomicReference<>();
                final Thread helper = new Thread(() -> {
                    try {
                        helperWriter.set(keepingEngine.getWalWriter(token));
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

                keepingEngine.isKept = false;
                keepingEngine.onIsIdleWalWriterKept = () -> {
                    keepingEngine.onIsIdleWalWriterKept = null;
                    helper.start();
                    TestUtils.await(borrowed);
                };

                try {
                    writer.close();
                    Assert.assertSame(writer, helperWriter.get());
                    Assert.assertTrue("takeBack must not close a writer borrowed by another thread", writer.isOpen());
                } finally {
                    allowHelperClose.countDown();
                    helper.join();
                }
                if (helperError.get() != null) {
                    throw new AssertionError(helperError.get());
                }
                Assert.assertFalse(writer.isOpen());
                Assert.assertTrue(keepingEngine.lockWalWriters(token));
                keepingEngine.unlockWalWriters(token);
            }
        });
    }

    @Test
    public void testNonKeptWriterCloseWhenAnotherThreadReleasesBeforeTakeBack() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken token = createWalTable();
            try (KeepingEngine keepingEngine = new KeepingEngine()) {
                final WalWriter writer = keepingEngine.getWalWriter(token);
                final AtomicReference<Throwable> helperError = new AtomicReference<>();

                keepingEngine.isKept = false;
                keepingEngine.onIsIdleWalWriterKept = () -> {
                    keepingEngine.onIsIdleWalWriterKept = null;
                    final Thread helper = new Thread(() -> {
                        try {
                            keepingEngine.releaseIdleWalWriters();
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
                };

                writer.close();
                if (helperError.get() != null) {
                    throw new AssertionError(helperError.get());
                }
                Assert.assertFalse(writer.isOpen());
                Assert.assertTrue(keepingEngine.lockWalWriters(token));
                keepingEngine.unlockWalWriters(token);
            }
        });
    }

    @Test
    public void testReleaseIdleWalWritersLeavesWriterInUse() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken token = createWalTable();
            try (KeepingEngine keepingEngine = new KeepingEngine()) {
                final WalWriter idle = keepingEngine.getWalWriter(token);
                final WalWriter busy = keepingEngine.getWalWriter(token);
                Assert.assertEquals(1, idle.getWalId());
                Assert.assertEquals(2, busy.getWalId());
                idle.close();
                Assert.assertTrue(idle.isOpen());

                keepingEngine.releaseIdleWalWriters();
                Assert.assertFalse(idle.isOpen());
                Assert.assertTrue(busy.isOpen());
                appendRow(busy);
                busy.commit();
                busy.close();
                Assert.assertTrue(busy.isOpen());
            }
        });
    }

    @Test
    public void testWriterTheEngineDoesNotKeepClosesOnReturn() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken token = createWalTable();
            try (KeepingEngine keepingEngine = new KeepingEngine()) {
                final WalWriter writer = keepingEngine.getWalWriter(token);
                Assert.assertEquals(1, writer.getWalId());
                writer.close();
                Assert.assertTrue(writer.isOpen());

                keepingEngine.isKept = false;
                Assert.assertSame(writer, keepingEngine.getWalWriter(token));
                appendRow(writer);
                writer.commit();
                writer.close();
                Assert.assertFalse(writer.isOpen());
                try (WalWriter next = keepingEngine.getWalWriter(token)) {
                    Assert.assertEquals(2, next.getWalId());
                }

                keepingEngine.isKept = true;
                try (WalWriter next = keepingEngine.getWalWriter(token)) {
                    Assert.assertEquals(3, next.getWalId());
                }
                try (WalWriter next = keepingEngine.getWalWriter(token)) {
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

    private static void assertLockWalWritersFailsDuringClose(boolean isKept, boolean dropTable) throws Exception {
        assertMemoryLeak(() -> {
            final CairoConfiguration config = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath());
            final CountDownLatch inDoClose = new CountDownLatch(1);
            final CountDownLatch allowUnlock = new CountDownLatch(1);
            final AtomicBoolean sawCloseEvent = new AtomicBoolean();
            final short expectedEvent = dropTable ? PoolListener.EV_DROPPED : PoolListener.EV_OUT_OF_POOL_CLOSE;
            final PausingWalLocker locker = new PausingWalLocker(inDoClose, allowUnlock);
            try (KeepingEngine keepingEngine = new KeepingEngine(config, locker)) {
                keepingEngine.isKept = isKept;
                keepingEngine.execute("CREATE TABLE w (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final TableToken token = keepingEngine.verifyTableName("w");
                keepingEngine.setPoolListener((factoryType, thread, tableToken, event, segment, position) -> {
                    if (factoryType == PoolListener.SRC_WAL_WRITER && event == expectedEvent) {
                        sawCloseEvent.set(true);
                    }
                });
                final WalWriter writer = keepingEngine.getWalWriter(token);
                appendRow(writer);
                writer.commit();
                if (dropTable) {
                    keepingEngine.execute("DROP TABLE w");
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
                    isLockedDuringClose = keepingEngine.lockWalWriters(token);
                    if (isLockedDuringClose) {
                        keepingEngine.unlockWalWriters(token);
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
                Assert.assertTrue(keepingEngine.lockWalWriters(token));
                keepingEngine.unlockWalWriters(token);
            }
        });
    }

    private static TableToken createWalTable() throws Exception {
        execute("CREATE TABLE w (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        return engine.verifyTableName("w");
    }

    private static class KeepingEngine extends CairoEngine {
        volatile boolean isKept = true;
        volatile Runnable onIsIdleWalWriterKept;

        KeepingEngine() {
            super(AbstractCairoTest.configuration);
        }

        KeepingEngine(CairoConfiguration configuration) {
            super(configuration);
        }

        KeepingEngine(CairoConfiguration configuration, WalLocker walLocker) {
            super(configuration, walLocker);
        }

        @Override
        public boolean isIdleWalWriterKept(TableToken tableToken) {
            final Runnable hook = onIsIdleWalWriterKept;
            if (hook != null) {
                hook.run();
            }
            return isKept;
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
