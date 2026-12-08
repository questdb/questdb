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
import io.questdb.cairo.SymbolMapReader;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.pool.PoolListener;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.wal.QdbrWalLocker;
import io.questdb.cairo.wal.WalLocker;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.std.FilesFacade;
import io.questdb.std.str.DirectUtf8Sink;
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
    public void testRawRemoteMutatorsRollbackOnPoolReturn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE w (x INT, s STRING, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("w");

            final WalWriter firstWriter;
            try (WalWriter writer = engine.getWalWriter(token)) {
                firstWriter = writer;
                final TableWriter.Row row = writer.newRow(parseFloorPartialTimestamp("2026-01-01T00:00:00.000000Z"));
                row.putInt(0, 1);
                row.putStr(1, "base");
                row.putSym(2, "s0");
                row.append();
                writer.commit();
            }

            // Borrow the same pooled writer and poison every raw remote mutator without calling
            // finishRemoteColumnarWrite() or commit(), simulating a failure mid-copy before pool return.
            try (WalWriter writer = engine.getWalWriter(token)) {
                Assert.assertSame(firstWriter, writer);
                writer.getColumnPrimaryMemory(0).putInt(999);
                writer.getColumnPrimaryMemory(1).putStr("poison_str");
                writer.getColumnSecondaryMemory(1).putLong(12345L);
                writer.getDesignatedTimestampMemory().putLong128(parseFloorPartialTimestamp("2026-01-01T00:05:00.000000Z"), 1L);
                writer.resolveSymbolForRemote(2, "poisoned_sym");
                writer.resolveSymbolForRemote(2, null);
            }

            final AtomicReference<Throwable> threadError = new AtomicReference<>();
            final Thread secondThread = new Thread(() -> {
                try (WalWriter writer = engine.getWalWriter(token)) {
                    Assert.assertSame(firstWriter, writer);
                    final TableWriter.Row row = writer.newRow(parseFloorPartialTimestamp("2026-01-01T00:01:00.000000Z"));
                    row.putInt(0, 2);
                    row.putStr(1, "clean");
                    row.putSym(2, "s1");
                    row.append();
                    writer.commit();
                } catch (Throwable th) {
                    threadError.set(th);
                }
            });
            secondThread.start();
            secondThread.join();
            if (threadError.get() != null) {
                throw new AssertionError(threadError.get());
            }

            drainWalQueue();
            assertQuery("SELECT x, s, sym, ts FROM w ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\ts\tsym\tts
                            1\tbase\ts0\t2026-01-01T00:00:00.000000Z
                            2\tclean\ts1\t2026-01-01T00:01:00.000000Z
                            """);

            try (TableReader reader = getReader(token)) {
                final SymbolMapReader symReader = reader.getSymbolMapReader(2);
                Assert.assertEquals(2, symReader.getSymbolCount());
                Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, symReader.keyOf("poisoned_sym"));
                Assert.assertFalse("null flag must not leak from rolled-back resolveSymbolForRemote(null)", symReader.containsNullValue());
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
    public void testRowCancelOnRowZeroClearsSymbolMapsOnPoolReturn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE w (sym1 SYMBOL, sym2 SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("w");

            final WalWriter firstWriter;
            try (WalWriter writer = engine.getWalWriter(token)) {
                firstWriter = writer;
                final TableWriter.Row row = writer.newRow(parseFloorPartialTimestamp("2026-01-01T00:00:00.000000Z"));
                row.putSym(0, "ghost");
                row.putSym(1, (CharSequence) null);
                row.cancel();
            }

            final AtomicReference<Throwable> threadError = new AtomicReference<>();
            final Thread secondThread = new Thread(() -> {
                try (WalWriter writer = engine.getWalWriter(token)) {
                    Assert.assertSame(firstWriter, writer);
                    final TableWriter.Row row = writer.newRow(parseFloorPartialTimestamp("2026-01-01T00:01:00.000000Z"));
                    row.putSym(0, "real1");
                    row.putSym(1, "real2");
                    row.append();
                    writer.commit();
                } catch (Throwable th) {
                    threadError.set(th);
                }
            });
            secondThread.start();
            secondThread.join();
            if (threadError.get() != null) {
                throw new AssertionError(threadError.get());
            }

            drainWalQueue();
            assertQuery("SELECT sym1, sym2, ts FROM w ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            sym1\tsym2\tts
                            real1\treal2\t2026-01-01T00:01:00.000000Z
                            """);

            try (TableReader reader = getReader(token)) {
                final SymbolMapReader sym1Reader = reader.getSymbolMapReader(0);
                Assert.assertEquals(1, sym1Reader.getSymbolCount());
                Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, sym1Reader.keyOf("ghost"));
                Assert.assertEquals(0, sym1Reader.keyOf("real1"));

                final SymbolMapReader sym2Reader = reader.getSymbolMapReader(1);
                Assert.assertEquals(1, sym2Reader.getSymbolCount());
                Assert.assertFalse("null flag must not leak from cancelled row 0", sym2Reader.containsNullValue());
                Assert.assertEquals(0, sym2Reader.keyOf("real2"));
            }

            // Second sub-case: row.cancel() after putSymUtf8 on pool return.
            try (WalWriter writer = engine.getWalWriter(token);
                 DirectUtf8Sink utf8 = new DirectUtf8Sink(16)) {
                utf8.put("ghost_utf8");
                final TableWriter.Row row = writer.newRow(parseFloorPartialTimestamp("2026-01-01T00:02:00.000000Z"));
                row.putSymUtf8(0, utf8);
                row.cancel();
            }
            // Third sub-case: row.cancel() after null-only symbol (dirtied symbolMapNullFlagsChanged only) on pool return.
            try (WalWriter writer = engine.getWalWriter(token)) {
                final TableWriter.Row row = writer.newRow(parseFloorPartialTimestamp("2026-01-01T00:02:00.000000Z"));
                row.putSym(1, (CharSequence) null);
                row.cancel();
            }
            try (WalWriter writer = engine.getWalWriter(token)) {
                final TableWriter.Row row = writer.newRow(parseFloorPartialTimestamp("2026-01-01T00:03:00.000000Z"));
                row.putSym(0, "real3");
                row.putSym(1, "real4");
                row.append();
                writer.commit();
            }
            drainWalQueue();
            try (TableReader reader = getReader(token)) {
                final SymbolMapReader sym1Reader = reader.getSymbolMapReader(0);
                Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, sym1Reader.keyOf("ghost_utf8"));
                Assert.assertEquals(2, sym1Reader.getSymbolCount());

                final SymbolMapReader sym2Reader = reader.getSymbolMapReader(1);
                Assert.assertFalse("null-only cancel must not leak null flag", sym2Reader.containsNullValue());
                Assert.assertEquals(2, sym2Reader.getSymbolCount());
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
