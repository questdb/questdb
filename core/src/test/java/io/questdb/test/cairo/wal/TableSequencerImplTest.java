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

package io.questdb.test.cairo.wal;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableReaderMetadata;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.TableRecordMetadata;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCMARW;
import io.questdb.cairo.wal.DefaultWalListener;
import io.questdb.cairo.wal.WalPurgeJob;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cairo.wal.seq.MetadataServiceStub;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.cairo.wal.seq.SequencerMetadata;
import io.questdb.cairo.wal.seq.TableMetadataChangeLog;
import io.questdb.cairo.wal.seq.TableSequencerAPI;
import io.questdb.cairo.wal.seq.TableSequencerImpl;
import io.questdb.cairo.wal.seq.TableTransactionLog;
import io.questdb.cairo.wal.seq.TableTransactionLogFile;
import io.questdb.cairo.wal.seq.TransactionLogCursor;
import io.questdb.std.ConcurrentHashMap;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.TableModel;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public class TableSequencerImplTest extends AbstractCairoTest {
    @BeforeClass
    public static void setUpStatic() throws Exception {
        setProperty(PropertyKey.CAIRO_WAL_RECREATE_DISTRESSED_SEQUENCER_ATTEMPTS, Integer.MAX_VALUE);
        AbstractCairoTest.setUpStatic();
    }

    @Test
    public void testCanReadStructureVersionV1() {
        testTableTransactionLogCanReadStructureVersion();
    }

    @Test
    public void testCanReadStructureVersionV2() {
        Rnd rnd = TestUtils.generateRandom(LOG);
        node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, rnd.nextInt(20) + 10);
        testTableTransactionLogCanReadStructureVersion();
    }

    @Test
    public void testCloseDroppedSequencerOutsideWriteLock() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE close_dropped (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("close_dropped");
            final var api = engine.getTableSequencerAPI();
            final var field = api.getClass().getDeclaredField("seqRegistry");
            field.setAccessible(true);
            @SuppressWarnings("unchecked") final var registry = (ConcurrentHashMap<TableSequencerImpl>) field.get(api);
            final TableSequencerImpl entry = registry.get(token.getDirName());
            // Leave a dropped entry in the pool: close() now takes its conditional checkClose path.
            // There is no other thread; production dropTable normally closes the entry itself.
            entry.dropTable();
            Assert.assertFalse(entry.isClosed());
            api.closeSequencer(token);
            Assert.assertTrue(entry.isClosed());
            Assert.assertTrue(TableSequencerImpl.assertNoWriteLocksHeld());
        });
    }

    @Test
    public void testConstructorWriteLockOwnershipBeforePublication() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean observed = new AtomicBoolean();
            final var listener = engine.getWalListener();
            engine.setWalListener(new DefaultWalListener() {
                @Override
                public void tableCreated(TableToken token, long timestamp) {
                    observed.set(true);
                    Assert.assertThrows(AssertionError.class, () -> engine.getTableSequencerAPI().fdatasyncTxnLog(token));
                    // The table token is not registered until the constructor returns.
                    Assert.assertThrows(AssertionError.class, () -> engine.getWriterUnsafe(token, "constructor callback"));
                }
            });
            try {
                execute("CREATE TABLE ownership (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                Assert.assertTrue(observed.get());
                Assert.assertTrue(TableSequencerImpl.assertNoWriteLocksHeld());
            } finally {
                engine.setWalListener(listener);
            }
        });
    }

    @Test
    public void testCopyMetadataRace() throws Exception {
        CyclicBarrier barrier = new CyclicBarrier(2);
        final String tableName = testName.getMethodName();
        AtomicReference<Throwable> exception = new AtomicReference<>();
        int iterations = 100;
        int initialColumnCount = 2;

        runAddColumnRace(
                barrier, tableName, iterations, 1, exception,
                () -> {
                    try {
                        TestUtils.await(barrier);

                        TableToken tableToken = engine.verifyTableName(tableName);
                        int metadataColumnCount;
                        do {
                            try (TableRecordMetadata metadata = engine.getSequencerMetadata(tableToken)) {
                                Assert.assertEquals(metadata.getColumnCount() - initialColumnCount, metadata.getMetadataVersion());
                                metadataColumnCount = metadata.getColumnCount();
                            }
                        } while (metadataColumnCount < initialColumnCount + iterations && exception.get() == null);
                    } catch (Throwable e) {
                        exception.set(e);
                    } finally {
                        Path.clearThreadLocals();
                    }
                }
        );
    }

    @Test
    public void testEvictSequencerAndReleaseInactive() throws Exception {
        final Set<Long> txnLogFds = java.util.concurrent.ConcurrentHashMap.newKeySet();
        final AtomicInteger txnLogOpenCount = new AtomicInteger();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                txnLogFds.remove(fd);
                return super.close(fd);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                final long fd = super.openRW(name, opts);
                if (fd > -1 && Utf8s.endsWithAscii(name, WalUtils.TXNLOG_FILE_NAME_META_INX)) {
                    txnLogFds.add(fd);
                    txnLogOpenCount.incrementAndGet();
                }
                return fd;
            }
        };
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE evict_normal (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO evict_normal VALUES (1, '2024-01-01')");
            drainWalQueue();

            final TableToken token = engine.verifyTableName("evict_normal");
            final TableSequencerAPI api = engine.getTableSequencerAPI();
            final long lastTxn = api.lastTxn(token);
            Assert.assertEquals(1, txnLogFds.size());

            // Evicting a cached sequencer closes its log fd while keeping the table's SeqTxnTracker.
            api.evictSequencer(token);
            Assert.assertEquals(0, txnLogFds.size());
            final SeqTxnTracker tracker = api.getTxnTrackerIfExists(token);
            Assert.assertNotNull(tracker);
            Assert.assertEquals(lastTxn, tracker.getSeqTxn());

            // Evicting an absent entry is a safe no-op.
            api.evictSequencer(token);
            Assert.assertEquals(0, txnLogFds.size());

            // The next lookup reopens a fresh sequencer from disk.
            final int opensBeforeReopen = txnLogOpenCount.get();
            Assert.assertEquals(lastTxn, api.lastTxn(token));
            Assert.assertEquals(opensBeforeReopen + 1, txnLogOpenCount.get());
            Assert.assertEquals(1, txnLogFds.size());

            // releaseInactive() closes and removes the idle sequencer.
            Assert.assertTrue(api.releaseInactive());
            Assert.assertEquals(0, txnLogFds.size());
            Assert.assertTrue(api.releaseInactive());
            Assert.assertEquals(0, txnLogFds.size());
        });
    }

    @Test
    public void testEvictSequencerRaceWithReleaseInactive() throws Exception {
        final Set<Long> txnLogFds = java.util.concurrent.ConcurrentHashMap.newKeySet();
        final AtomicInteger txnLogOpenCount = new AtomicInteger();
        final AtomicBoolean isCloseHoldArmed = new AtomicBoolean();
        final CountDownLatch closeHeld = new CountDownLatch(1);
        final CountDownLatch releaseClose = new CountDownLatch(1);
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                if (txnLogFds.remove(fd) && isCloseHoldArmed.compareAndSet(true, false)) {
                    // TableSequencerImpl.closeLocked() sets closed = true before closing the txnlog fd,
                    // so pausing here holds releaseEntries() after checkClose() marks S1 closed and before
                    // releaseEntries() removes S1 from seqRegistry.
                    closeHeld.countDown();
                    TestUtils.await(releaseClose);
                }
                return super.close(fd);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                final long fd = super.openRW(name, opts);
                if (fd > -1 && Utf8s.endsWithAscii(name, WalUtils.TXNLOG_FILE_NAME_META_INX)) {
                    txnLogFds.add(fd);
                    txnLogOpenCount.incrementAndGet();
                }
                return fd;
            }
        };
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE evict_race (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO evict_race VALUES (1, '2024-01-01')");
            drainWalQueue();

            final TableToken token = engine.verifyTableName("evict_race");
            final TableSequencerAPI api = engine.getTableSequencerAPI();
            final long lastTxn = api.lastTxn(token);
            Assert.assertEquals(1, txnLogFds.size());

            final AtomicBoolean isReleased = new AtomicBoolean();
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final Thread closer = new Thread(() -> {
                try {
                    isReleased.set(api.releaseInactive());
                } catch (Throwable th) {
                    failure.set(th);
                } finally {
                    closeHeld.countDown();
                    Path.clearThreadLocals();
                }
            });

            isCloseHoldArmed.set(true);
            closer.start();
            final int opensAfterS2;
            try {
                TestUtils.await(closeHeld);
                Assert.assertNull(failure.get());
                Assert.assertFalse("precondition: releaseInactive closed S1's txnlog fd", isCloseHoldArmed.get());

                // evictSequencer() sees S1.isClosed() == true and removes S1 from seqRegistry.
                api.evictSequencer(token);

                // A concurrent lookup inserts a live S2 under the same table directory.
                final int opensBeforeS2 = txnLogOpenCount.get();
                Assert.assertEquals(lastTxn, api.lastTxn(token));
                opensAfterS2 = txnLogOpenCount.get();
                Assert.assertEquals(opensBeforeS2 + 1, opensAfterS2);
                Assert.assertEquals(1, txnLogFds.size());
            } finally {
                releaseClose.countDown();
                closer.join();
            }
            Assert.assertNull(failure.get());
            Assert.assertTrue(isReleased.get());

            // Resuming releaseEntries() must not evict live S2; a subsequent lookup reuses S2 without
            // opening a duplicate S3.
            Assert.assertEquals(lastTxn, api.lastTxn(token));
            Assert.assertEquals("releaseEntries must not evict replacement sequencer S2", opensAfterS2, txnLogOpenCount.get());
            Assert.assertEquals(1, txnLogFds.size());

            // Writes continue through S2 without opening another sequencer.
            execute("INSERT INTO evict_race VALUES (2, '2024-01-02')");
            drainWalQueue();
            Assert.assertEquals(lastTxn + 1, api.lastTxn(token));
            Assert.assertEquals(opensAfterS2, txnLogOpenCount.get());

            // S2 remains registered, so releaseAll() closes it and leaves no leaked fds or native memory.
            Assert.assertTrue(api.releaseAll());
            Assert.assertEquals(0, txnLogFds.size());
        });
    }

    @Test
    public void testEvictSequencerRaceWithInFlightComputeIfAbsent() throws Exception {
        final Set<Long> txnLogFds = java.util.concurrent.ConcurrentHashMap.newKeySet();
        final AtomicInteger txnLogOpenCount = new AtomicInteger();
        final AtomicInteger txnLogCloseCount = new AtomicInteger();
        final AtomicBoolean isOpenHoldArmed = new AtomicBoolean();
        final CountDownLatch openHeld = new CountDownLatch(1);
        final CountDownLatch releaseOpen = new CountDownLatch(1);
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                if (txnLogFds.remove(fd)) {
                    txnLogCloseCount.incrementAndGet();
                }
                return super.close(fd);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                final long fd = super.openRW(name, opts);
                if (fd > -1 && Utf8s.endsWithAscii(name, WalUtils.TXNLOG_FILE_NAME_META_INX)) {
                    txnLogFds.add(fd);
                    txnLogOpenCount.incrementAndGet();
                    if (isOpenHoldArmed.compareAndSet(true, false)) {
                        // Holding here keeps Thread B inside ConcurrentHashMap.computeIfAbsent()
                        // while the bin holds its ReservationNode.
                        openHeld.countDown();
                        TestUtils.await(releaseOpen);
                    }
                }
                return fd;
            }
        };
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE evict_reservation_race (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO evict_reservation_race VALUES (1, '2024-01-01')");
            drainWalQueue();

            final TableToken token = engine.verifyTableName("evict_reservation_race");
            final TableSequencerAPI api = engine.getTableSequencerAPI();
            final long expectedLastTxn = api.lastTxn(token);

            // Start from an empty registry entry so Thread B installs a ReservationNode in computeIfAbsent.
            api.evictSequencer(token);
            Assert.assertEquals(0, txnLogFds.size());
            final int opensBeforeRace = txnLogOpenCount.get();
            final int closesBeforeRace = txnLogCloseCount.get();

            final AtomicLong threadBLastTxn = new AtomicLong(-1);
            final AtomicReference<Throwable> threadBFailure = new AtomicReference<>();
            final Thread opener = new Thread(() -> {
                try {
                    threadBLastTxn.set(api.lastTxn(token));
                } catch (Throwable th) {
                    threadBFailure.set(th);
                } finally {
                    openHeld.countDown();
                    Path.clearThreadLocals();
                }
            });

            final CountDownLatch evictDone = new CountDownLatch(1);
            final AtomicReference<Throwable> evictorFailure = new AtomicReference<>();
            final Thread evictor = new Thread(() -> {
                try {
                    api.evictSequencer(token);
                } catch (Throwable th) {
                    evictorFailure.set(th);
                } finally {
                    evictDone.countDown();
                    Path.clearThreadLocals();
                }
            });

            isOpenHoldArmed.set(true);
            opener.start();
            try {
                TestUtils.await(openHeld);
                Assert.assertNull(threadBFailure.get());
                Assert.assertFalse("precondition: opener is paused inside computeIfAbsent", isOpenHoldArmed.get());

                evictor.start();
                // evictSequencer() uses seqRegistry.remove(), which must synchronize on the ReservationNode
                // and block until Thread B finishes publishing S1 rather than returning early on a null get().
                final long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (evictor.getState() != Thread.State.BLOCKED && evictDone.getCount() > 0 && System.nanoTime() < deadlineNanos) {
                    Os.pause();
                }
                Assert.assertEquals("evictSequencer must block on ReservationNode instead of returning early", 1, evictDone.getCount());
                Assert.assertEquals(Thread.State.BLOCKED, evictor.getState());
            } finally {
                releaseOpen.countDown();
                opener.join();
                evictor.join();
            }

            Assert.assertNull(threadBFailure.get());
            Assert.assertNull(evictorFailure.get());
            Assert.assertEquals(expectedLastTxn, threadBLastTxn.get());
            Assert.assertEquals("in-flight sequencer S1 must be closed by evictSequencer", closesBeforeRace + 1, txnLogCloseCount.get());

            // Subsequent lookup must observe a freshly opened sequencer S2 rather than the evicted S1.
            Assert.assertEquals(expectedLastTxn, api.lastTxn(token));
            Assert.assertEquals("fresh sequencer S2 must have been opened after evicting S1", opensBeforeRace + 2, txnLogOpenCount.get());
            Assert.assertEquals(closesBeforeRace + 1, txnLogCloseCount.get());
            Assert.assertEquals(1, txnLogFds.size());

            Assert.assertTrue(api.releaseAll());
            Assert.assertEquals(0, txnLogFds.size());
            Assert.assertEquals(closesBeforeRace + 2, txnLogCloseCount.get());
        });
    }

    @Test
    public void testEvictSequencerAndTrackerAtomicAgainstConcurrentOpen() throws Exception {
        final CountDownLatch closeHeld = new CountDownLatch(1);
        final CountDownLatch releaseClose = new CountDownLatch(1);
        final AtomicBoolean isCloseHoldArmed = new AtomicBoolean(false);
        final java.util.concurrent.ConcurrentHashMap<Long, Boolean> txnLogFds = new java.util.concurrent.ConcurrentHashMap<>();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                if (txnLogFds.remove(fd) != null && isCloseHoldArmed.compareAndSet(true, false)) {
                    closeHeld.countDown();
                    TestUtils.await(releaseClose);
                }
                return super.close(fd);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                final long fd = super.openRW(name, opts);
                if (fd >= 0 && Utf8s.endsWithAscii(name, WalUtils.TXNLOG_FILE_NAME_META_INX)) {
                    txnLogFds.put(fd, Boolean.TRUE);
                }
                return fd;
            }
        };
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE evict_tracker_race (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO evict_tracker_race VALUES (1, '2024-01-01')");
            drainWalQueue();

            final TableToken token = engine.verifyTableName("evict_tracker_race");
            final TableSequencerAPI api = engine.getTableSequencerAPI();
            Assert.assertEquals(1L, api.lastTxn(token));
            final SeqTxnTracker oldTracker = api.getTxnTrackerIfExists(token);
            Assert.assertNotNull(oldTracker);

            final AtomicLong concurrentLastTxn = new AtomicLong(-1);
            final AtomicReference<Throwable> evictorFailure = new AtomicReference<>();
            final AtomicReference<Throwable> openerFailure = new AtomicReference<>();
            final Thread evictor = new Thread(() -> {
                try {
                    api.evictSequencerAndTracker(token);
                } catch (Throwable th) {
                    evictorFailure.set(th);
                } finally {
                    closeHeld.countDown();
                    Path.clearThreadLocals();
                }
            });
            final Thread opener = new Thread(() -> {
                try {
                    concurrentLastTxn.set(api.lastTxn(token));
                } catch (Throwable th) {
                    openerFailure.set(th);
                } finally {
                    Path.clearThreadLocals();
                }
            });

            isCloseHoldArmed.set(true);
            evictor.start();
            try {
                TestUtils.await(closeHeld);
                Assert.assertNull(evictorFailure.get());
                Assert.assertFalse("evictor must be paused inside checkClose", isCloseHoldArmed.get());
                // While the old sequencer is closing, a concurrent open must create and bind to a fresh
                // live tracker rather than the purged oldTracker.
                opener.start();
                opener.join();
            } finally {
                releaseClose.countDown();
                evictor.join();
            }

            Assert.assertNull(evictorFailure.get());
            Assert.assertNull(openerFailure.get());
            Assert.assertEquals(1L, concurrentLastTxn.get());

            final SeqTxnTracker liveTracker = api.getTxnTrackerIfExists(token);
            Assert.assertNotNull(liveTracker);
            Assert.assertNotSame("concurrent open must bind to a fresh live tracker", oldTracker, liveTracker);

            // Subsequent commit through the cached sequencer must notify the live tracker and apply visibly.
            execute("INSERT INTO evict_tracker_race VALUES (2, '2024-01-02')");
            Assert.assertEquals(2L, liveTracker.getSeqTxn());
            drainWalQueue();
            assertQuery("SELECT count() FROM evict_tracker_race")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n2\n");
        });
    }

    @Test
    public void testGetCurrentWalId() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            TableModel model = new TableModel(configuration, tableName, PartitionBy.HOUR)
                    .col("int", ColumnType.INT)
                    .timestamp("ts")
                    .wal();
            createTable(model);

            TableToken tableToken = engine.verifyTableName(tableName);

            // Get initial current WAL ID (should be 0 - no WALs allocated yet)
            int currentWalId = engine.getTableSequencerAPI().getCurrentWalId(tableToken);
            Assert.assertEquals("initial WAL ID should be 0", 0, currentWalId);

            // Calling getCurrentWalId() multiple times should not increment
            int currentWalId2 = engine.getTableSequencerAPI().getCurrentWalId(tableToken);
            Assert.assertEquals("getCurrentWalId should not increment", currentWalId, currentWalId2);

            // Now allocate a new WAL ID
            int nextWalId1 = engine.getTableSequencerAPI().getNextWalId(tableToken);
            Assert.assertEquals("first getNextWalId should return 1", 1, nextWalId1);

            // getCurrentWalId should now return the allocated ID
            currentWalId = engine.getTableSequencerAPI().getCurrentWalId(tableToken);
            Assert.assertEquals("getCurrentWalId should return last allocated ID", nextWalId1, currentWalId);

            // Allocate another WAL ID
            int nextWalId2 = engine.getTableSequencerAPI().getNextWalId(tableToken);
            Assert.assertEquals("second getNextWalId should return 2", 2, nextWalId2);

            // getCurrentWalId should now return the new allocated ID
            currentWalId = engine.getTableSequencerAPI().getCurrentWalId(tableToken);
            Assert.assertEquals("getCurrentWalId should return last allocated ID", nextWalId2, currentWalId);

            // Verify getCurrentWalId doesn't increment on multiple calls
            int currentWalId3 = engine.getTableSequencerAPI().getCurrentWalId(tableToken);
            int currentWalId4 = engine.getTableSequencerAPI().getCurrentWalId(tableToken);
            Assert.assertEquals("getCurrentWalId should be stable", currentWalId3, currentWalId4);
            Assert.assertEquals("getCurrentWalId should still be 2", 2, currentWalId4);
        });
    }

    @Test
    public void testGetCursorDistressedSequencerRace() throws Exception {
        int readerCount = 2;
        CyclicBarrier barrier = new CyclicBarrier(readerCount + 1);
        final String tableName = testName.getMethodName();
        AtomicReference<Throwable> exception = new AtomicReference<>();
        int iterations = 50;

        AtomicInteger threadId = new AtomicInteger();

        runAddColumnRace(
                barrier, tableName, iterations, readerCount, exception,
                () -> {
                    try {
                        TestUtils.await(barrier);
                        int threadIdValue = threadId.getAndIncrement();
                        long sv = 0;
                        TableToken tableToken = engine.verifyTableName(tableName);
                        do {
                            long sv2 = engine.getTableSequencerAPI().lastTxn(tableToken);
                            if (threadIdValue != 0) {
                                engine.getTableSequencerAPI().setDistressed(tableToken);
                                if (sv != sv2) {
                                    sv = sv2;
                                    LOG.info().$("destroyed sv ").$(sv).$();
                                }
                            } else {
                                try (TransactionLogCursor cursor = engine.getTableSequencerAPI().getCursor(tableToken, 0)) {
                                    long transactions = 0;
                                    while (cursor.hasNext()) {
                                        transactions++;
                                    }
                                    Assert.assertTrue(transactions >= sv2);
                                }
                            }
                        } while (engine.getTableSequencerAPI().lastTxn(tableToken) < iterations && exception.get() == null);
                    } catch (Throwable e) {
                        exception.set(e);
                    } finally {
                        Path.clearThreadLocals();
                    }
                }
        );
    }

    @Test
    public void testGetTxnRace() throws Exception {
        CyclicBarrier barrier = new CyclicBarrier(2);
        final String tableName = testName.getMethodName();
        AtomicReference<Throwable> exception = new AtomicReference<>();
        int iterations = 100;

        runAddColumnRace(
                barrier, tableName, iterations, 1, exception,
                () -> {
                    try {
                        TestUtils.await(barrier);
                        TableToken tableToken = engine.verifyTableName(tableName);
                        do {
                            engine.getTableSequencerAPI().lastTxn(tableToken);
                        } while (engine.getTableSequencerAPI().lastTxn(tableToken) < iterations && exception.get() == null);
                    } catch (Throwable e) {
                        exception.set(e);
                    } finally {
                        Path.clearThreadLocals();
                    }
                }
        );
    }

    @Test
    public void testOpenClosesTxnLogWhenItsSizeCannotBeReadV1() throws Exception {
        // V2 maps the log's header at a fixed size, so only V1 reads the size of the log it maps
        final AtomicBoolean isSizeCheckFailing = new AtomicBoolean();
        final AtomicLong txnLogFd = new AtomicLong(-1);
        final AtomicBoolean isTxnLogClosed = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                if (fd > -1 && fd == txnLogFd.get()) {
                    isTxnLogClosed.set(true);
                }
                return super.close(fd);
            }

            @Override
            public long length(long fd) {
                if (fd > -1 && fd == txnLogFd.get()) {
                    throw CairoException.critical(5).put("Checking file size failed");
                }
                return super.length(fd);
            }

            @Override
            public long openRWExisting(LPSZ name) {
                final long fd = super.openRWExisting(name);
                if (fd > -1 && isSizeCheckFailing.get() && Utf8s.endsWithAscii(name, WalUtils.TXNLOG_FILE_NAME)) {
                    txnLogFd.set(fd);
                    isTxnLogClosed.set(false);
                }
                return fd;
            }
        };
        assertMemoryLeak(ff, () -> {
            final TableToken tableToken = createWalTable(testName.getMethodName());
            engine.clear();

            isSizeCheckFailing.set(true);
            final CairoException ex = Assert.assertThrows(
                    CairoException.class,
                    () -> engine.getTableSequencerAPI().openSequencer(tableToken)
            );
            isSizeCheckFailing.set(false);
            TestUtils.assertContains(ex.getFlyweightMessage(), "Checking file size failed");
            Assert.assertTrue("the failed open must close the log it opened", isTxnLogClosed.get());
            txnLogFd.set(-1);

            addIntColumn(tableToken, "c1");
            assertSequencerMetadata(tableToken, 1, new String[]{"c1"}, new String[0]);
            assertMaxStructureVersion(tableToken, 1);
        });
    }

    @Test
    public void testOpenFailsClosedWhenSequencerMetaVersionIsUnsupportedV1() throws Exception {
        testOpenFailsClosedWhenSequencerMetaVersionIsUnsupported();
    }

    @Test
    public void testOpenFailsClosedWhenSequencerMetaVersionIsUnsupportedV2() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 10);
        testOpenFailsClosedWhenSequencerMetaVersionIsUnsupported();
    }

    @Test
    public void testOpenIgnoresUncommittedMetadataSidecarTailV1() throws Exception {
        testOpenIgnoresUncommittedMetadataSidecarTail();
    }

    @Test
    public void testOpenIgnoresUncommittedMetadataSidecarTailV2() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 10);
        testOpenIgnoresUncommittedMetadataSidecarTail();
    }

    @Test
    public void testOpenMetadataChangeLogOfDirectoryCopy() throws Exception {
        // A copy of the metadata change files, outside any sequencer directory, reads up to the structure version
        // the caller gives: changes past it are left out, as a copy may hold uncommitted ones.
        assertMemoryLeak(() -> {
            final TableToken created = createWalTable("t");
            renameTable("t", "t2");
            execute("alter table t2 add column y int");
            renameTable("t2", "t3");
            final TableToken tableToken = engine.verifyTableName("t3");
            Assert.assertEquals(created.getDirName(), tableToken.getDirName());
            assertMaxStructureVersion(tableToken, 3);
            final FilesFacade ff = configuration.getFilesFacade();
            try (Path from = new Path(); Path copy = new Path()) {
                copy.of(root).concat("seq_copy").slash();
                Assert.assertEquals(0, ff.mkdirs(copy, configuration.getMkDirMode()));
                final int copyLen = copy.size();
                for (String name : new String[]{WalUtils.TXNLOG_FILE_NAME_META_INX, WalUtils.TXNLOG_FILE_NAME_META_VAR}) {
                    pathToSequencerFile(from, tableToken, name);
                    Assert.assertTrue(ff.copy(from.$(), copy.trimTo(copyLen).concat(name).$()) >= 0);
                }
                copy.trimTo(copyLen);
                Assert.assertEquals("t2,t3", renamesUpTo(ff, copy, 3));
                Assert.assertEquals("t2", renamesUpTo(ff, copy, 2));
                Assert.assertEquals("t2", renamesUpTo(ff, copy, 1));
                Assert.assertEquals("", renamesUpTo(ff, copy, 0));
            }
        });
    }

    @Test
    public void testOpenRejectsCorruptTxnMetaIndexOffsets() throws Exception {
        assertMemoryLeak(() -> {
            final FilesFacade ff = configuration.getFilesFacade();

            // 1. Freshly created structureVersion == 0 table (including with 0-byte _txnlog.meta.d)
            // must open and reopen cleanly.
            TableToken v0Token = createWalTable(testName.getMethodName() + "_v0");
            engine.clear();
            try (Path p = new Path()) {
                pathToSequencerFile(p, v0Token, WalUtils.TXNLOG_FILE_NAME_META_VAR);
                long fd = ff.openRW(p.$(), configuration.getWriterFileOpenOpts());
                Assert.assertTrue(fd >= 0);
                try {
                    Assert.assertTrue(ff.truncate(fd, 0));
                } finally {
                    ff.close(fd);
                }
            }
            engine.getTableSequencerAPI().openSequencer(v0Token);
            engine.clear();
            engine.getTableSequencerAPI().openSequencer(v0Token);

            // 1b. Freshly seeded structureVersion == 0 table with both _txnlog.meta.i and
            // _txnlog.meta.d absent must initialize empty metadata change log files and support
            // subsequent schema evolution cleanly.
            TableToken v0SeededToken = createWalTable(testName.getMethodName() + "_v0_seeded");
            engine.clear();
            try (Path p = new Path()) {
                pathToSequencerFile(p, v0SeededToken, WalUtils.TXNLOG_FILE_NAME_META_INX);
                Assert.assertTrue(ff.removeQuiet(p.$()));
                pathToSequencerFile(p, v0SeededToken, WalUtils.TXNLOG_FILE_NAME_META_VAR);
                Assert.assertTrue(ff.removeQuiet(p.$()));
            }
            engine.getTableSequencerAPI().openSequencer(v0SeededToken);
            addIntColumn(v0SeededToken, "c_after_seed");
            engine.clear();
            engine.getTableSequencerAPI().openSequencer(v0SeededToken);

            // 1c. StructureVersion == 0 table with a corrupt offset in an existing _txnlog.meta.i
            // must still be rejected.
            TableToken v0CorruptToken = createWalTable(testName.getMethodName() + "_v0_corrupt");
            engine.clear();
            rewriteSequencerMetadataIndexOffset(v0CorruptToken, 0, -8L);
            CairoException v0NegEx = Assert.assertThrows(
                    CairoException.class,
                    () -> engine.getTableSequencerAPI().openSequencer(v0CorruptToken)
            );
            Assert.assertTrue(v0NegEx.isCritical());
            TestUtils.assertContains(v0NegEx.getFlyweightMessage(), "corrupt transaction metadata offset");

            // 2. Negative and huge out-of-bounds offsets in _txnlog.meta.i must throw critical CairoException.
            TableToken tableToken = createWalTable(testName.getMethodName());
            addIntColumn(tableToken, "c1");
            engine.clear();

            rewriteSequencerMetadataIndexOffset(tableToken, 1, -1L);
            CairoException negEx = Assert.assertThrows(
                    CairoException.class,
                    () -> engine.getTableSequencerAPI().openSequencer(tableToken)
            );
            Assert.assertTrue(negEx.isCritical());
            TestUtils.assertContains(negEx.getFlyweightMessage(), "corrupt transaction metadata offset");

            rewriteSequencerMetadataIndexOffset(tableToken, 1, 100L * 1024L * 1024L * 1024L);
            CairoException hugeEx = Assert.assertThrows(
                    CairoException.class,
                    () -> engine.getTableSequencerAPI().openSequencer(tableToken)
            );
            Assert.assertTrue(hugeEx.isCritical());
            TestUtils.assertContains(hugeEx.getFlyweightMessage(), "corrupt transaction metadata offset");

            // 3. 0-byte _txnlog.meta.d at structureVersion == 1 must fail on BOTH Attempt 1 and Attempt 2
            // without extending _txnlog.meta.d to a zero-filled page on disk.
            TableToken zeroMetaVarToken = createWalTable(testName.getMethodName() + "_zero_d");
            addIntColumn(zeroMetaVarToken, "c1");
            engine.clear();
            try (Path p = new Path()) {
                pathToSequencerFile(p, zeroMetaVarToken, WalUtils.TXNLOG_FILE_NAME_META_VAR);
                long fd = ff.openRW(p.$(), configuration.getWriterFileOpenOpts());
                Assert.assertTrue(fd >= 0);
                try {
                    Assert.assertTrue(ff.truncate(fd, 0));
                } finally {
                    ff.close(fd);
                }
                for (int attempt = 0; attempt < 2; attempt++) {
                    CairoException ex = Assert.assertThrows(
                            CairoException.class,
                            () -> engine.getTableSequencerAPI().openSequencer(zeroMetaVarToken)
                    );
                    Assert.assertTrue(ex.isCritical());
                    Assert.assertEquals("failed open must not extend 0-byte _txnlog.meta.d", 0L, ff.length(p.$()));
                }
            }

            // 4. Missing _txnlog.meta.d must fail on BOTH Attempt 1 and Attempt 2 without creating it.
            TableToken missingMetaVarToken = createWalTable(testName.getMethodName() + "_missing_d");
            addIntColumn(missingMetaVarToken, "c1");
            engine.clear();
            try (Path p = new Path()) {
                pathToSequencerFile(p, missingMetaVarToken, WalUtils.TXNLOG_FILE_NAME_META_VAR);
                Assert.assertTrue(ff.removeQuiet(p.$()));
                for (int attempt = 0; attempt < 2; attempt++) {
                    CairoException ex = Assert.assertThrows(
                            CairoException.class,
                            () -> engine.getTableSequencerAPI().openSequencer(missingMetaVarToken)
                    );
                    Assert.assertTrue(ex.isCritical());
                    Assert.assertFalse("failed open must not recreate missing _txnlog.meta.d", ff.exists(p.$()));
                }
            }

            // 5. 0-byte _txnlog.meta.i must fail on BOTH Attempt 1 and Attempt 2 without extending it.
            TableToken zeroMetaInxToken = createWalTable(testName.getMethodName() + "_zero_i");
            addIntColumn(zeroMetaInxToken, "c1");
            engine.clear();
            try (Path p = new Path()) {
                pathToSequencerFile(p, zeroMetaInxToken, WalUtils.TXNLOG_FILE_NAME_META_INX);
                long fd = ff.openRW(p.$(), configuration.getWriterFileOpenOpts());
                Assert.assertTrue(fd >= 0);
                try {
                    Assert.assertTrue(ff.truncate(fd, 0));
                } finally {
                    ff.close(fd);
                }
                for (int attempt = 0; attempt < 2; attempt++) {
                    CairoException ex = Assert.assertThrows(
                            CairoException.class,
                            () -> engine.getTableSequencerAPI().openSequencer(zeroMetaInxToken)
                    );
                    Assert.assertTrue(ex.isCritical());
                    Assert.assertEquals("failed open must not extend 0-byte _txnlog.meta.i", 0L, ff.length(p.$()));
                }
            }

            // 6. Missing _txnlog.meta.i must fail on BOTH Attempt 1 and Attempt 2 without creating it.
            TableToken missingMetaInxToken = createWalTable(testName.getMethodName() + "_missing_i");
            addIntColumn(missingMetaInxToken, "c1");
            engine.clear();
            try (Path p = new Path()) {
                pathToSequencerFile(p, missingMetaInxToken, WalUtils.TXNLOG_FILE_NAME_META_INX);
                Assert.assertTrue(ff.removeQuiet(p.$()));
                for (int attempt = 0; attempt < 2; attempt++) {
                    CairoException ex = Assert.assertThrows(
                            CairoException.class,
                            () -> engine.getTableSequencerAPI().openSequencer(missingMetaInxToken)
                    );
                    Assert.assertTrue(ex.isCritical());
                    Assert.assertFalse("failed open must not recreate missing _txnlog.meta.i", ff.exists(p.$()));
                }
            }
        });
    }

    @Test
    public void testOpenNeverRecreatesTxnLogPurgedMidOpenV1() throws Exception {
        testOpenNeverRecreatesTxnLogPurgedMidOpen();
    }

    @Test
    public void testOpenNeverRecreatesTxnLogPurgedMidOpenV2() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 10);
        testOpenNeverRecreatesTxnLogPurgedMidOpen();
    }

    @Test
    public void testOpenRebuildsCreateTimeCoveringIndexV1() throws Exception {
        testOpenRebuildsCreateTimeCoveringIndex();
    }

    @Test
    public void testOpenRebuildsCreateTimeCoveringIndexV2() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 10);
        testOpenRebuildsCreateTimeCoveringIndex();
    }

    @Test
    public void testOpenRebuildsSequencerMetaAheadOfTxnLogV1() throws Exception {
        testOpenRebuildsSequencerMetaAheadOfTxnLog();
    }

    @Test
    public void testOpenRebuildsSequencerMetaAheadOfTxnLogV2() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 10);
        testOpenRebuildsSequencerMetaAheadOfTxnLog();
    }

    @Test
    public void testOpenRebuildsUnreadableSequencerMetaV1() throws Exception {
        testOpenRebuildsUnreadableSequencerMeta();
    }

    @Test
    public void testOpenRebuildsUnreadableSequencerMetaV2() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 10);
        testOpenRebuildsUnreadableSequencerMeta();
    }

    @Test
    public void testOpenRecoversCommittedRenameWhenRegistryAlreadyRenamedV1() throws Exception {
        testOpenRecoversCommittedRenameWhenRegistryAlreadyRenamed();
    }

    @Test
    public void testOpenRecoversCommittedRenameWhenRegistryAlreadyRenamedV2() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 10);
        testOpenRecoversCommittedRenameWhenRegistryAlreadyRenamed();
    }

    @Test
    public void testOpenRepairsSequencerMetaBehindTxnLogV1() throws Exception {
        testOpenRepairsSequencerMetaBehindTxnLog();
    }

    @Test
    public void testOpenRepairsSequencerMetaBehindTxnLogV2() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 10);
        testOpenRepairsSequencerMetaBehindTxnLog();
    }

    @Test
    public void testOpenSequencerAfterDropWithBrokenMetaTranslatesToTableDropped() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " (i int, ts timestamp) timestamp(ts) partition by day WAL");
            TableToken staleToken = engine.verifyTableName(tableName);

            execute("drop table " + tableName);
            drainWalQueue();

            Assert.assertNull(
                    "test setup: dropped table reverse-map entry is still present",
                    engine.getTableTokenByDirName(staleToken.getDirName())
            );

            rewriteSequencerMetaSize(staleToken, 0);
            engine.clear();

            try {
                engine.getTableSequencerAPI().getNextWalId(staleToken);
                Assert.fail("Expected CairoException with isTableDropped()");
            } catch (CairoException ex) {
                Assert.assertTrue(
                        "Expected isTableDropped() but got errno=" + ex.getErrno()
                                + ", msg=" + ex.getFlyweightMessage(),
                        ex.isTableDropped()
                );
            }
        });
    }

    @Test
    public void testOpenSequencerAfterFullDropTranslatesEnoentToTableDropped() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("create table " + tableName + " (i int, ts timestamp) timestamp(ts) partition by day WAL");
            TableToken staleToken = engine.verifyTableName(tableName);

            execute("drop table " + tableName);
            drainWalQueue();

            try (WalPurgeJob job = new WalPurgeJob(
                    engine,
                    engine.getConfiguration().getFilesFacade(),
                    engine.getConfiguration().getMicrosecondClock())
            ) {
                //noinspection StatementWithEmptyBody
                while (job.run()) {
                }
            }

            Assert.assertNull(
                    "test setup: WalPurgeJob did not sweep the reverse-map entry",
                    engine.getTableTokenByDirName(staleToken.getDirName())
            );

            try {
                engine.getTableSequencerAPI().getNextWalId(staleToken);
                Assert.fail("Expected CairoException with isTableDropped()");
            } catch (CairoException ex) {
                Assert.assertTrue(
                        "Expected isTableDropped() but got errno=" + ex.getErrno()
                                + ", msg=" + ex.getFlyweightMessage(),
                        ex.isTableDropped()
                );
            }
        });
    }

    @Test
    public void testOpenSkipsCommittedRenameWhenRegistryStillHasOldNameV1() throws Exception {
        testOpenSkipsCommittedRenameWhenRegistryStillHasOldName();
    }

    @Test
    public void testOpenSkipsCommittedRenameWhenRegistryStillHasOldNameV2() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 10);
        testOpenSkipsCommittedRenameWhenRegistryStillHasOldName();
    }

    @Test
    public void testOpenSkipsRenameChainWhenRegistryHasFinalNameV1() throws Exception {
        testOpenSkipsRenameChainWhenRegistryHasFinalName();
    }

    @Test
    public void testOpenSkipsRenameChainWhenRegistryHasFinalNameV2() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 10);
        testOpenSkipsRenameChainWhenRegistryHasFinalName();
    }

    @Test
    public void testOpenSkipsStaleRenameBeforeLaterDurableRenameV1() throws Exception {
        testOpenSkipsStaleRenameBeforeLaterDurableRename();
    }

    @Test
    public void testOpenSkipsStaleRenameBeforeLaterDurableRenameV2() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 10);
        testOpenSkipsStaleRenameBeforeLaterDurableRename();
    }

    @Test
    public void testOpenTableSequencerMetadataWrapsBrokenMeta() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            TableToken tableToken = createWalTable(tableName);
            addIntColumn(tableToken, "c1");
            engine.clear();
            rewriteSequencerMetaSize(tableToken, 0);

            try (Path path = new Path(); SequencerMetadata metadata = new SequencerMetadata(configuration, true)) {
                pathToSequencerPath(path, tableToken);
                CairoException ex = Assert.assertThrows(
                        CairoException.class,
                        () -> metadata.openTableSequencerMetadata(path, path.size(), tableToken)
                );
                Assert.assertTrue(ex.isSequencerMetadataOpenFailed());
                TestUtils.assertContains(ex.getFlyweightMessage(), "File is too small");
            }
        });
    }

    /**
     * A sequencer whose transaction log is gone cannot open, and neither the open nor the structure version read
     * brings the log back as an empty file: a read never changes which files exist.
     */
    @Test
    public void testOpenWithoutTxnLogNeverCreatesIt() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken tableToken = createWalTable(testName.getMethodName());
            engine.clear();
            final FilesFacade ff = configuration.getFilesFacade();
            try (Path path = new Path()) {
                pathToSequencerFile(path, tableToken, WalUtils.TXNLOG_FILE_NAME);
                Assert.assertTrue(ff.removeQuiet(path.$()));

                CairoException ex = Assert.assertThrows(
                        CairoException.class,
                        () -> engine.getTableSequencerAPI().getNextWalId(tableToken)
                );
                TestUtils.assertContains(ex.getFlyweightMessage(), "does not exist");
                Assert.assertFalse("the sequencer open must not create the log", ff.exists(path.$()));

                ex = Assert.assertThrows(
                        CairoException.class,
                        () -> TableTransactionLog.readMaxStructureVersion(ff, pathToSequencerPath(path, tableToken))
                );
                TestUtils.assertContains(ex.getFlyweightMessage(), "does not exist");
                pathToSequencerFile(path, tableToken, WalUtils.TXNLOG_FILE_NAME);
                Assert.assertFalse("the structure version read must not create the log", ff.exists(path.$()));
            }
        });
    }

    @Test
    public void testReloadRebuildsSequencerMetaAheadOfTxnLogV1() throws Exception {
        testReloadRebuildsSequencerMetaAheadOfTxnLog();
    }

    @Test
    public void testReloadRebuildsSequencerMetaAheadOfTxnLogV2() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 10);
        testReloadRebuildsSequencerMetaAheadOfTxnLog();
    }

    @Test
    public void testTxnDistressedCursorRace() throws Exception {
        int readers = 3;
        CyclicBarrier barrier = new CyclicBarrier(readers + 1);
        final String tableName = testName.getMethodName();
        AtomicReference<Throwable> exception = new AtomicReference<>();
        int iterations = 100;

        runAddColumnRace(
                barrier, tableName, iterations, readers, exception,
                () -> {
                    try {
                        TestUtils.await(barrier);
                        TableToken tableToken = engine.verifyTableName(tableName);
                        long lastTxn = 0;
                        do {
                            try (TransactionLogCursor cursor = engine.getTableSequencerAPI().getCursor(tableToken, lastTxn)) {
                                while (cursor.hasNext()) {
                                    lastTxn = cursor.getTxn();
                                }
                            }
                        } while (engine.getTableSequencerAPI().lastTxn(tableToken) < iterations && exception.get() == null);
                    } catch (Throwable e) {
                        exception.set(e);
                    } finally {
                        Path.clearThreadLocals();
                    }
                }
        );
    }

    @Test
    public void testWalTableScanDoesNotWaitForCloseFlush() throws Exception {
        // NOSYNC commits leave the V1 log's hint behind its tail, so the clean close of the idle sequencer flushes
        // the log. The facade holds that flush, as a slow device would, inside the engine maintenance job's close.
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        final Set<Long> txnLogFds = java.util.concurrent.ConcurrentHashMap.newKeySet();
        final AtomicBoolean isFlushHoldArmed = new AtomicBoolean();
        final CountDownLatch flushHeld = new CountDownLatch(1);
        final CountDownLatch releaseFlush = new CountDownLatch(1);
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                txnLogFds.remove(fd);
                return super.close(fd);
            }

            @Override
            public void fdatasync(long fd) {
                if (txnLogFds.contains(fd) && isFlushHoldArmed.compareAndSet(true, false)) {
                    flushHeld.countDown();
                    TestUtils.await(releaseFlush);
                }
                super.fdatasync(fd);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                final long fd = super.openRW(name, opts);
                if (fd > -1 && Utf8s.endsWithAscii(name, WalUtils.TXNLOG_FILE_NAME)) {
                    txnLogFds.add(fd);
                }
                return fd;
            }
        };
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE idle_close (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO idle_close VALUES (1, '2024-01-01'), (2, '2024-01-02')");
            drainWalQueue();
            final TableToken token = engine.verifyTableName("idle_close");
            final long lastTxn = engine.getTableSequencerAPI().lastTxn(token);
            final AtomicLong scannedTxn = new AtomicLong(-1);
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final CountDownLatch scanned = new CountDownLatch(1);
            // The engine maintenance job releases the idle sequencer.
            final Thread closer = new Thread(() -> {
                try {
                    engine.getTableSequencerAPI().releaseInactive();
                } catch (Throwable th) {
                    failure.set(th);
                } finally {
                    flushHeld.countDown();
                    Path.clearThreadLocals();
                }
            });
            // CheckWalTransactionsJob and WalPurgeJob scan every WAL table this way.
            final Thread scanner = new Thread(() -> {
                try {
                    engine.getTableSequencerAPI().forAllWalTables(
                            new ObjHashSet<>(),
                            false,
                            (tableId, tableToken, txn) -> {
                                if (tableToken.equals(token)) {
                                    scannedTxn.set(txn);
                                }
                            }
                    );
                } catch (Throwable th) {
                    failure.set(th);
                } finally {
                    scanned.countDown();
                    Path.clearThreadLocals();
                }
            });
            isFlushHoldArmed.set(true);
            closer.start();
            try {
                TestUtils.await(flushHeld);
                Assert.assertNull(failure.get());
                Assert.assertFalse("precondition: the close flushes the log", isFlushHoldArmed.get());
                scanner.start();
                final boolean isScanDone = scanned.await(10, TimeUnit.SECONDS);
                // A scanner still RUNNABLE here spins on the closed entry; WAITING or BLOCKED would mean it parks.
                Assert.assertTrue(
                        "the WAL table scan waits for a sequencer's close-time log flush [scanner="
                                + scanner.getState() + ']',
                        isScanDone
                );
            } finally {
                releaseFlush.countDown();
                closer.join();
                scanner.join();
            }
            Assert.assertNull(failure.get());
            Assert.assertEquals(lastTxn, scannedTxn.get());
        });
    }

    @Test
    public void testWriteLockOwnershipIsThreadLocal() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE contested (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("contested");
            final CountDownLatch locked = new CountDownLatch(1);
            final CountDownLatch release = new CountDownLatch(1);
            final CountDownLatch flushing = new CountDownLatch(1);
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final var listener = engine.getWalListener();
            engine.setWalListener(new DefaultWalListener() {
                @Override
                public void dataTxnCommitted(TableToken table, long txn, long timestamp, int walId, int segmentId, int segmentTxn) {
                    locked.countDown();
                    TestUtils.await(release);
                }
            });
            final Thread commit = new Thread(() -> {
                try {
                    engine.execute("INSERT INTO contested VALUES (1, '2024-01-01')");
                } catch (Throwable th) {
                    failure.set(th);
                } finally {
                    locked.countDown();
                    Path.clearThreadLocals();
                }
            });
            final Thread flush = new Thread(() -> {
                try {
                    Assert.assertTrue(TableSequencerImpl.assertNoWriteLocksHeld());
                    flushing.countDown();
                    engine.getTableSequencerAPI().fdatasyncTxnLog(token);
                } catch (Throwable th) {
                    failure.set(th);
                } finally {
                    flushing.countDown();
                    Path.clearThreadLocals();
                }
            });
            try {
                commit.start();
                TestUtils.await(locked);
                Assert.assertNull(failure.get());
                flush.start();
                TestUtils.await(flushing);
                Assert.assertTrue(TableSequencerImpl.assertNoWriteLocksHeld());
            } finally {
                release.countDown();
                commit.join();
                flush.join();
                engine.setWalListener(listener);
            }
            Assert.assertNull(failure.get());
        });
    }

    // The table renames the metadata changes of the directory record, up to the structure version.
    private static String renamesUpTo(FilesFacade ff, Path seqDir, long structureVersionHi) {
        final StringSink renames = new StringSink();
        final MetadataServiceStub renameCollector = new MetadataServiceStub() {
            @Override
            public void addColumn(CharSequence columnName, int columnType, int symbolCapacity, boolean symbolCacheFlag, byte indexType, int indexValueBlockCapacity, boolean isSequential, boolean isDedupKey, SecurityContext securityContext) {
            }

            @Override
            public void changeColumnType(CharSequence columnName, int newType, int symbolCapacity, boolean symbolCacheFlag, byte indexType, int indexValueBlockCapacity, boolean isSequential, SecurityContext securityContext) {
            }

            @Override
            public TableRecordMetadata getMetadata() {
                throw new UnsupportedOperationException();
            }

            @Override
            public TableToken getTableToken() {
                throw new UnsupportedOperationException();
            }

            @Override
            public int getTimestampType() {
                throw new UnsupportedOperationException();
            }

            @Override
            public void removeColumn(@NotNull CharSequence columnName, SecurityContext securityContext) {
            }

            @Override
            public void renameColumn(@NotNull CharSequence columnName, @NotNull CharSequence newName, SecurityContext securityContext) {
            }

            @Override
            public void renameTable(@NotNull CharSequence fromNameTable, @NotNull CharSequence toTableName) {
                if (renames.length() > 0) {
                    renames.put(',');
                }
                renames.put(toTableName);
            }
        };
        try (TableMetadataChangeLog changeLog = TableTransactionLog.openMetadataChangeLog(ff, seqDir, structureVersionHi)) {
            while (changeLog.hasNext()) {
                changeLog.next().apply(renameCollector, true);
            }
        }
        return renames.toString();
    }

    private void addIntColumn(TableToken tableToken, String columnName) {
        try (WalWriter ww = engine.getWalWriter(tableToken)) {
            addColumn(ww, columnName, ColumnType.INT);
        }
    }

    private void assertColumn(TableRecordMetadata metadata, String columnName, boolean exists) {
        int columnIndex = metadata.getColumnIndexQuiet(columnName);
        if (exists) {
            Assert.assertTrue("expected column to exist: " + columnName, columnIndex > -1);
        } else {
            Assert.assertEquals("expected column to be absent: " + columnName, -1, columnIndex);
        }
    }

    private void assertInitialSequencerMetadataCoveringIndexIncludes(TableToken tableToken, String indexedColumn, String coveringColumn) {
        try (Path path = new Path(); TableReaderMetadata metadata = new TableReaderMetadata(engine.getConfiguration())) {
            pathToSequencerFile(path, tableToken, WalUtils.INITIAL_META_FILE_NAME);
            metadata.loadMetadata(path.$());
            int indexedColumnIndex = metadata.getColumnIndexQuiet(indexedColumn);
            int coveringColumnIndex = metadata.getColumnIndexQuiet(coveringColumn);
            Assert.assertTrue("expected initial indexed column to exist: " + indexedColumn, indexedColumnIndex > -1);
            Assert.assertTrue("expected initial covering column to exist: " + coveringColumn, coveringColumnIndex > -1);

            IntList coveringIndices = metadata.getColumnMetadata(indexedColumnIndex).getCoveringColumnIndices();
            Assert.assertNotNull("expected initial INCLUDE list to exist for column: " + indexedColumn, coveringIndices);
            Assert.assertTrue(
                    "expected initial INCLUDE list for " + indexedColumn + " to contain " + coveringColumn,
                    coveringIndices.contains(metadata.getWriterIndex(coveringColumnIndex))
            );
        }
    }

    private void assertMaxStructureVersion(TableToken tableToken, long expectedStructureVersion) {
        try (Path path = new Path()) {
            pathToSequencerPath(path, tableToken);
            Assert.assertEquals(
                    expectedStructureVersion,
                    TableTransactionLog.readMaxStructureVersion(engine.getConfiguration().getFilesFacade(), path)
            );
        }
    }

    private void assertSequencerCoveringIndexIncludes(TableToken tableToken, String indexedColumn, String coveringColumn) {
        try (TableRecordMetadata metadata = engine.getSequencerMetadata(tableToken)) {
            int indexedColumnIndex = metadata.getColumnIndexQuiet(indexedColumn);
            int coveringColumnIndex = metadata.getColumnIndexQuiet(coveringColumn);
            Assert.assertTrue("expected indexed column to exist: " + indexedColumn, indexedColumnIndex > -1);
            Assert.assertTrue("expected covering column to exist: " + coveringColumn, coveringColumnIndex > -1);

            IntList coveringIndices = metadata.getColumnMetadata(indexedColumnIndex).getCoveringColumnIndices();
            Assert.assertNotNull("expected INCLUDE list to exist for column: " + indexedColumn, coveringIndices);
            Assert.assertTrue(
                    "expected INCLUDE list for " + indexedColumn + " to contain " + coveringColumn,
                    coveringIndices.contains(metadata.getWriterIndex(coveringColumnIndex))
            );
        }
    }

    private void assertSequencerMetadata(TableToken tableToken, long expectedVersion, String[] presentColumns, String[] absentColumns) {
        try (TableRecordMetadata metadata = engine.getSequencerMetadata(tableToken)) {
            Assert.assertEquals(expectedVersion, metadata.getMetadataVersion());
            for (int i = 0, n = presentColumns.length; i < n; i++) {
                assertColumn(metadata, presentColumns[i], true);
            }
            for (int i = 0, n = absentColumns.length; i < n; i++) {
                assertColumn(metadata, absentColumns[i], false);
            }
        }
    }

    private void assertSequencerTableName(TableToken tableToken, String expectedTableName) {
        try (TableRecordMetadata metadata = engine.getSequencerMetadata(tableToken)) {
            Assert.assertEquals(expectedTableName, metadata.getTableToken().getTableName());
        }
    }

    private void assertTableCoveringIndexIncludes(String tableName, String indexedColumn, String coveringColumn) {
        try (TableReader reader = engine.getReader(tableName)) {
            TableRecordMetadata metadata = reader.getMetadata();
            int indexedColumnIndex = metadata.getColumnIndexQuiet(indexedColumn);
            int coveringColumnIndex = metadata.getColumnIndexQuiet(coveringColumn);
            Assert.assertTrue("expected indexed column to exist: " + indexedColumn, indexedColumnIndex > -1);
            Assert.assertTrue("expected covering column to exist: " + coveringColumn, coveringColumnIndex > -1);

            IntList coveringIndices = metadata.getColumnMetadata(indexedColumnIndex).getCoveringColumnIndices();
            Assert.assertNotNull("expected table INCLUDE list to exist for column: " + indexedColumn, coveringIndices);
            Assert.assertTrue(
                    "expected table INCLUDE list for " + indexedColumn + " to contain " + coveringColumn,
                    coveringIndices.contains(metadata.getWriterIndex(coveringColumnIndex))
            );
        }
    }

    private void copySequencerFile(TableToken tableToken, CharSequence fromFileName, CharSequence toFileName) {
        FilesFacade ff = configuration.getFilesFacade();
        try (Path fromPath = new Path(); Path toPath = new Path()) {
            pathToSequencerFile(fromPath, tableToken, fromFileName);
            pathToSequencerFile(toPath, tableToken, toFileName);
            ff.removeQuiet(toPath.$());
            int result = ff.copy(fromPath.$(), toPath.$());
            Assert.assertTrue(
                    "could not copy sequencer file [from=" + fromPath + ", to=" + toPath + ", errno=" + Os.errno() + "]",
                    result >= 0
            );
        }
    }

    private TableToken createWalTable(String tableName) {
        TableModel model = new TableModel(configuration, tableName, PartitionBy.HOUR)
                .col("int", ColumnType.INT)
                .timestamp("ts")
                .wal();
        return createTable(model);
    }

    private TableToken createWalTableWithCoveringIndex(String tableName) throws Exception {
        execute("create table " + tableName + " (" +
                "sym symbol index type posting include (price), " +
                "price double, " +
                "ts timestamp" +
                ") timestamp(ts) partition by hour WAL");
        return engine.verifyTableName(tableName);
    }

    private void pathToSequencerFile(Path path, TableToken tableToken, CharSequence fileName) {
        pathToSequencerPath(path, tableToken).concat(fileName);
    }

    private Path pathToSequencerPath(Path path, TableToken tableToken) {
        return path.of(configuration.getDbRoot()).concat(tableToken.getDirName()).concat(WalUtils.SEQ_DIR);
    }

    private TableToken renameTable(String fromTableName, String toTableName) {
        try (MemoryCMARW mem = Vm.getCMARWInstance()) {
            return engine.rename(
                    AllowAllSecurityContext.INSTANCE,
                    Path.getThreadLocal(""),
                    mem,
                    fromTableName,
                    Path.getThreadLocal2(""),
                    toTableName
            );
        }
    }

    private void rewriteSequencerMaxTxn(TableToken tableToken, long maxTxn) {
        FilesFacade ff = configuration.getFilesFacade();
        try (Path path = new Path(); MemoryCMARW txnLogMem = Vm.getCMARWInstance()) {
            pathToSequencerFile(path, tableToken, WalUtils.TXNLOG_FILE_NAME);
            txnLogMem.smallFile(ff, path.$(), MemoryTag.MMAP_TX_LOG);
            txnLogMem.putLong(TableTransactionLogFile.MAX_TXN_OFFSET_64, maxTxn);
            txnLogMem.sync(false);
        }
    }

    private void rewriteSequencerMetaSize(TableToken tableToken, int size) {
        FilesFacade ff = configuration.getFilesFacade();
        try (Path path = new Path(); MemoryCMARW metaMem = Vm.getCMARWInstance()) {
            pathToSequencerFile(path, tableToken, TableUtils.META_FILE_NAME);
            metaMem.smallFile(ff, path.$(), MemoryTag.MMAP_SEQUENCER_METADATA);
            metaMem.putInt(0, size);
            metaMem.sync(false);
        }
    }

    private void rewriteSequencerMetaWalVersion(TableToken tableToken, int walVersion) {
        FilesFacade ff = configuration.getFilesFacade();
        try (Path path = new Path(); MemoryCMARW metaMem = Vm.getCMARWInstance()) {
            pathToSequencerFile(path, tableToken, TableUtils.META_FILE_NAME);
            metaMem.smallFile(ff, path.$(), MemoryTag.MMAP_SEQUENCER_METADATA);
            metaMem.putInt(WalUtils.SEQ_META_OFFSET_WAL_VERSION, walVersion);
            metaMem.sync(false);
        }
    }

    private void rewriteSequencerMetadataIndexOffset(TableToken tableToken, long structureVersion, long offset) {
        FilesFacade ff = configuration.getFilesFacade();
        try (Path path = new Path(); MemoryCMARW metaIndexMem = Vm.getCMARWInstance()) {
            pathToSequencerFile(path, tableToken, WalUtils.TXNLOG_FILE_NAME_META_INX);
            metaIndexMem.smallFile(ff, path.$(), MemoryTag.MMAP_TX_LOG);
            metaIndexMem.putLong(structureVersion * Long.BYTES, offset);
            metaIndexMem.sync(false);
        }
    }

    private void runAddColumnRace(CyclicBarrier barrier, String tableName, int iterations, int readerThreads, AtomicReference<Throwable> exception, Runnable runnable) throws Exception {
        assertMemoryLeak(() -> {
            TableModel model = new TableModel(configuration, tableName, PartitionBy.HOUR)
                    .col("int", ColumnType.INT)
                    .timestamp("ts")
                    .wal();
            createTable(model);
            ObjList<Thread> readerThreadList = new ObjList<>();
            for (int i = 0; i < readerThreads; i++) {
                Thread t = new Thread(runnable);
                readerThreadList.add(t);
                t.start();
            }

            runColumnAdd(barrier, tableName, exception, iterations);

            for (int i = 0; i < readerThreads; i++) {
                readerThreadList.get(i).join();
            }

            if (exception.get() != null) {
                throw new AssertionError(exception.get());
            }
        });
    }

    private void runColumnAdd(CyclicBarrier barrier, String tableName, AtomicReference<Throwable> exception, int iterations) {
        try (WalWriter ww = engine.getWalWriter(engine.verifyTableName(tableName))) {
            TestUtils.await(barrier);

            for (int i = 0; i < iterations; i++) {
                addColumn(ww, "newCol" + i, ColumnType.INT);
                if (exception.get() != null) {
                    break;
                }
            }
        } catch (Throwable e) {
            exception.set(e);
        }
    }

    private void testOpenFailsClosedWhenSequencerMetaVersionIsUnsupported() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            TableToken tableToken = createWalTable(tableName);

            addIntColumn(tableToken, "c1");
            engine.clear();
            rewriteSequencerMetaWalVersion(tableToken, WalUtils.WAL_FORMAT_VERSION + 1);

            try {
                engine.getTableSequencerAPI().openSequencer(tableToken);
                Assert.fail("Expected sequencer open to fail");
            } catch (CairoException ex) {
                Assert.assertTrue(ex.isMetadataVersionMismatch());
                TestUtils.assertContains(
                        ex.getFlyweightMessage(),
                        "metadata version does not match runtime version"
                );
            }
        });
    }

    private void testOpenIgnoresUncommittedMetadataSidecarTail() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            TableToken tableToken = createWalTable(tableName);
            String snapshotFileName = TableUtils.META_FILE_NAME + ".v1";

            addIntColumn(tableToken, "c1");
            engine.clear();
            copySequencerFile(tableToken, TableUtils.META_FILE_NAME, snapshotFileName);

            addIntColumn(tableToken, "c2");
            engine.clear();
            copySequencerFile(tableToken, snapshotFileName, TableUtils.META_FILE_NAME);
            rewriteSequencerMaxTxn(tableToken, 1);

            engine.getTableSequencerAPI().openSequencer(tableToken);
            assertSequencerMetadata(tableToken, 1, new String[]{"c1"}, new String[]{"c2"});

            addIntColumn(tableToken, "c3");
            assertSequencerMetadata(tableToken, 2, new String[]{"c1", "c3"}, new String[]{"c2"});
            assertMaxStructureVersion(tableToken, 2);
        });
    }

    /**
     * A purge that removes the transaction log while a sequencer opens it, after the open has read the log's
     * version and before it maps the log, leaves the log missing. An open that brought it back would leave a
     * zero-filled log that reads as a valid, empty one.
     */
    private void testOpenNeverRecreatesTxnLogPurgedMidOpen() throws Exception {
        final AtomicReference<String> txnLogPath = new AtomicReference<>();
        final AtomicBoolean isPurgeArmed = new AtomicBoolean();
        final AtomicBoolean isPurged = new AtomicBoolean();
        final AtomicLong versionReadFd = new AtomicLong(-1);
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                final boolean isClosed = super.close(fd);
                if (fd > -1 && versionReadFd.compareAndSet(fd, -1)) {
                    try (Path path = new Path()) {
                        isPurged.set(super.removeQuiet(path.of(txnLogPath.get()).$()));
                    }
                }
                return isClosed;
            }

            @Override
            public long openRWExisting(LPSZ name) {
                final long fd = super.openRWExisting(name);
                if (fd > -1 && Utf8s.endsWithAscii(name, WalUtils.TXNLOG_FILE_NAME) && isPurgeArmed.compareAndSet(true, false)) {
                    versionReadFd.set(fd);
                }
                return fd;
            }
        };
        assertMemoryLeak(ff, () -> {
            final TableToken tableToken = createWalTable(testName.getMethodName());
            engine.clear();
            try (Path path = new Path()) {
                pathToSequencerFile(path, tableToken, WalUtils.TXNLOG_FILE_NAME);
                txnLogPath.set(path.toString());
                isPurgeArmed.set(true);

                final CairoException ex = Assert.assertThrows(
                        CairoException.class,
                        () -> engine.getTableSequencerAPI().openSequencer(tableToken)
                );
                Assert.assertTrue("precondition: the log was removed inside the open", isPurged.get());
                TestUtils.assertContains(ex.getFlyweightMessage(), "does not exist");
                Assert.assertFalse("the sequencer open must not recreate the purged log", ff.exists(path.$()));
            }
        });
    }

    private void testOpenRebuildsCreateTimeCoveringIndex() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            TableToken tableToken = createWalTableWithCoveringIndex(tableName);
            assertTableCoveringIndexIncludes(tableName, "sym", "price");
            assertInitialSequencerMetadataCoveringIndexIncludes(tableToken, "sym", "price");

            engine.clear();
            rewriteSequencerMetaSize(tableToken, 0);

            engine.getTableSequencerAPI().openSequencer(tableToken);
            engine.clear();
            assertSequencerMetadata(tableToken, 0, new String[]{"sym", "price"}, new String[0]);
            assertSequencerCoveringIndexIncludes(tableToken, "sym", "price");

            addIntColumn(tableToken, "c1");
            assertSequencerMetadata(tableToken, 1, new String[]{"sym", "price", "c1"}, new String[0]);
            assertSequencerCoveringIndexIncludes(tableToken, "sym", "price");
            assertMaxStructureVersion(tableToken, 1);
        });
    }

    private void testOpenRebuildsSequencerMetaAheadOfTxnLog() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            TableToken tableToken = createWalTable(tableName);

            addIntColumn(tableToken, "c1");
            addIntColumn(tableToken, "c2");
            engine.clear();
            rewriteSequencerMaxTxn(tableToken, 1);

            engine.getTableSequencerAPI().openSequencer(tableToken);
            engine.clear();
            assertSequencerMetadata(tableToken, 1, new String[]{"c1"}, new String[]{"c2"});

            addIntColumn(tableToken, "c3");
            assertSequencerMetadata(tableToken, 2, new String[]{"c1", "c3"}, new String[]{"c2"});
            assertMaxStructureVersion(tableToken, 2);
        });
    }

    private void testOpenRebuildsUnreadableSequencerMeta() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            TableToken tableToken = createWalTable(tableName);

            addIntColumn(tableToken, "c1");
            addIntColumn(tableToken, "c2");
            engine.clear();
            rewriteSequencerMetaSize(tableToken, 0);

            engine.getTableSequencerAPI().openSequencer(tableToken);
            engine.clear();
            assertSequencerMetadata(tableToken, 2, new String[]{"c1", "c2"}, new String[0]);

            addIntColumn(tableToken, "c3");
            assertSequencerMetadata(tableToken, 3, new String[]{"c1", "c2", "c3"}, new String[0]);
            assertMaxStructureVersion(tableToken, 3);
        });
    }

    private void testOpenRecoversCommittedRenameWhenRegistryAlreadyRenamed() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            String newTableName = tableName + "_new";
            TableToken tableToken = createWalTable(tableName);

            addIntColumn(tableToken, "c1");

            TableToken renamedTableToken = renameTable(tableName, newTableName);
            engine.clear();
            rewriteSequencerMetaSize(renamedTableToken, 0);

            engine.getTableSequencerAPI().openSequencer(renamedTableToken);
            engine.clear();
            Assert.assertNull(engine.getTableTokenIfExists(tableName));
            Assert.assertNotNull(engine.getTableTokenIfExists(newTableName));
            assertSequencerTableName(renamedTableToken, newTableName);
            assertSequencerMetadata(renamedTableToken, 2, new String[]{"c1"}, new String[0]);

            addIntColumn(renamedTableToken, "c2");
            assertSequencerMetadata(renamedTableToken, 3, new String[]{"c1", "c2"}, new String[0]);
            assertMaxStructureVersion(renamedTableToken, 3);
        });
    }

    private void testOpenRepairsSequencerMetaBehindTxnLog() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            TableToken tableToken = createWalTable(tableName);
            String snapshotFileName = TableUtils.META_FILE_NAME + ".v1";

            addIntColumn(tableToken, "c1");
            engine.clear();
            copySequencerFile(tableToken, TableUtils.META_FILE_NAME, snapshotFileName);

            addIntColumn(tableToken, "c2");
            engine.clear();
            copySequencerFile(tableToken, snapshotFileName, TableUtils.META_FILE_NAME);
            // If recovery rebuilt from version 0, this missing historical sidecar would fail the open.
            rewriteSequencerMetadataIndexOffset(tableToken, 0, -1);

            engine.getTableSequencerAPI().openSequencer(tableToken);
            engine.clear();
            assertSequencerMetadata(tableToken, 2, new String[]{"c1", "c2"}, new String[0]);

            addIntColumn(tableToken, "c3");
            assertSequencerMetadata(tableToken, 3, new String[]{"c1", "c2", "c3"}, new String[0]);
            assertMaxStructureVersion(tableToken, 3);
        });
    }

    private void testOpenSkipsCommittedRenameWhenRegistryStillHasOldName() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            String newTableName = tableName + "_new";
            TableToken tableToken = createWalTable(tableName);

            addIntColumn(tableToken, "c1");

            try (WalWriter ww = engine.getWalWriter(tableToken)) {
                ww.renameTable(tableName, newTableName, AllowAllSecurityContext.INSTANCE);
            }
            engine.clear();
            rewriteSequencerMetaSize(tableToken, 0);

            engine.getTableSequencerAPI().openSequencer(tableToken);
            engine.clear();
            Assert.assertNotNull(engine.getTableTokenIfExists(tableName));
            Assert.assertNull(engine.getTableTokenIfExists(newTableName));
            assertSequencerTableName(tableToken, tableName);
            assertSequencerMetadata(tableToken, 2, new String[]{"c1"}, new String[0]);

            addIntColumn(tableToken, "c2");
            assertSequencerMetadata(tableToken, 3, new String[]{"c1", "c2"}, new String[0]);
            assertMaxStructureVersion(tableToken, 3);
        });
    }

    private void testOpenSkipsRenameChainWhenRegistryHasFinalName() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            String intermediateTableName = tableName + "_b";
            String newTableName = tableName + "_c";
            TableToken tableToken = createWalTable(tableName);

            addIntColumn(tableToken, "c1");

            renameTable(tableName, intermediateTableName);
            TableToken renamedTableToken = renameTable(intermediateTableName, newTableName);
            engine.clear();
            rewriteSequencerMetaSize(renamedTableToken, 0);

            engine.getTableSequencerAPI().openSequencer(renamedTableToken);
            engine.clear();
            Assert.assertNull(engine.getTableTokenIfExists(tableName));
            Assert.assertNull(engine.getTableTokenIfExists(intermediateTableName));
            Assert.assertNotNull(engine.getTableTokenIfExists(newTableName));
            assertSequencerTableName(renamedTableToken, newTableName);
            assertSequencerMetadata(renamedTableToken, 3, new String[]{"c1"}, new String[0]);

            addIntColumn(renamedTableToken, "c2");
            assertSequencerMetadata(renamedTableToken, 4, new String[]{"c1", "c2"}, new String[0]);
            assertMaxStructureVersion(renamedTableToken, 4);
        });
    }

    private void testOpenSkipsStaleRenameBeforeLaterDurableRename() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            String abandonedTableName = tableName + "_b";
            String newTableName = tableName + "_c";
            TableToken tableToken = createWalTable(tableName);

            addIntColumn(tableToken, "c1");

            try (WalWriter ww = engine.getWalWriter(tableToken)) {
                ww.renameTable(tableName, abandonedTableName, AllowAllSecurityContext.INSTANCE);
            }
            engine.clear();
            TableToken renamedTableToken = renameTable(tableName, newTableName);
            engine.clear();
            rewriteSequencerMetaSize(renamedTableToken, 0);

            engine.getTableSequencerAPI().openSequencer(renamedTableToken);
            engine.clear();
            Assert.assertNull(engine.getTableTokenIfExists(tableName));
            Assert.assertNull(engine.getTableTokenIfExists(abandonedTableName));
            Assert.assertNotNull(engine.getTableTokenIfExists(newTableName));
            assertSequencerTableName(renamedTableToken, newTableName);
            assertSequencerMetadata(renamedTableToken, 3, new String[]{"c1"}, new String[0]);

            addIntColumn(renamedTableToken, "c2");
            assertSequencerMetadata(renamedTableToken, 4, new String[]{"c1", "c2"}, new String[0]);
            assertMaxStructureVersion(renamedTableToken, 4);
        });
    }

    private void testReloadRebuildsSequencerMetaAheadOfTxnLog() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            TableToken tableToken = createWalTable(tableName);

            addIntColumn(tableToken, "c1");
            addIntColumn(tableToken, "c2");
            rewriteSequencerMaxTxn(tableToken, 1);

            engine.getTableSequencerAPI().reload(tableToken);
            engine.clear();
            assertSequencerMetadata(tableToken, 1, new String[]{"c1"}, new String[]{"c2"});

            addIntColumn(tableToken, "c3");
            assertSequencerMetadata(tableToken, 2, new String[]{"c1", "c3"}, new String[]{"c2"});
            assertMaxStructureVersion(tableToken, 2);
        });
    }

    private void testTableTransactionLogCanReadStructureVersion() {
        final String tableName = testName.getMethodName();
        int iterations = 100;

        TableModel model = new TableModel(configuration, tableName, PartitionBy.HOUR)
                .col("int", ColumnType.INT)
                .timestamp("ts")
                .wal();
        createTable(model);

        TableToken tableToken = engine.verifyTableName(tableName);
        try (
                Path path = new Path();
                WalWriter ww = engine.getWalWriter(tableToken)
        ) {

            path.concat(engine.getConfiguration().getDbRoot()).concat(ww.getTableToken()).concat(WalUtils.SEQ_DIR);
            for (int i = 0; i < iterations; i++) {
                addColumn(ww, "newCol" + i, ColumnType.INT);
                try (TableRecordMetadata metadata = engine.getSequencerMetadata(tableToken)) {
                    Assert.assertEquals(i + 1, metadata.getMetadataVersion());
                    long seqMeta = TableTransactionLog.readMaxStructureVersion(engine.getConfiguration().getFilesFacade(), path);
                    Assert.assertEquals(metadata.getMetadataVersion(), seqMeta);
                }
            }
        }
    }
}
