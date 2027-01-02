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

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoError;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.view.ViewDefinition;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.wal.DefaultWalListener;
import io.questdb.cairo.wal.QdbrWalLocker;
import io.questdb.cairo.wal.ViewWalWriter;
import io.questdb.cairo.wal.WalListener;
import io.questdb.cairo.wal.WalLocker;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cairo.wal.WalWriterMetadata;
import io.questdb.std.FilesFacade;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * {@code CairoEngine.releaseIdleWalWriters()} closes the WAL writers that sit idle in the WAL writer pools, which
 * frees the locks of their WALs, and leaves the writers in use with their holders.
 */
public class WalWriterPoolReleaseIdleTest extends AbstractCairoTest {
    // 2024-01-01T00:00:00Z and 2024-01-02T00:00:00Z
    private static final long TS_1 = 1_704_067_200_000_000L;
    private static final long TS_2 = 1_704_153_600_000_000L;

    @Test
    public void testReleaseIdleWalWritersClosesIdleViewWalWriter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (x INT)");
            execute("CREATE VIEW v AS (SELECT x FROM base)");
            final TableToken viewToken = engine.verifyTableName("v");
            final WalLocker walLocker = engine.getWalLocker();

            final int walId;
            try (ViewWalWriter writer = engine.getViewWalWriter(viewToken)) {
                walId = writer.getWalId();
                writer.replaceViewDefinition("SELECT x FROM base WHERE x > 0", dependencies(), ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
            }
            Assert.assertTrue(walLocker.isWalLocked(viewToken, walId));

            engine.releaseIdleWalWriters();

            Assert.assertFalse(walLocker.isWalLocked(viewToken, walId));
            // the pool closed the writer, so it opens a new one, on the next WAL
            try (ViewWalWriter writer = engine.getViewWalWriter(viewToken)) {
                Assert.assertEquals(walId + 1, writer.getWalId());
            }
        });
    }

    @Test
    public void testReleaseIdleWalWritersClosesIdleWalWriter() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final TableToken token = engine.verifyTableName("t");
            final WalLocker walLocker = engine.getWalLocker();

            try (WalWriter writer = engine.getWalWriter(token)) {
                Assert.assertEquals(1, writer.getWalId());
                appendRow(writer, TS_1, 1);
            }
            Assert.assertTrue(walLocker.isWalLocked(token, 1));

            engine.releaseIdleWalWriters();

            Assert.assertFalse(walLocker.isWalLocked(token, 1));
            // the pool closed the writer, so it opens a new one, on the next WAL
            try (WalWriter writer = engine.getWalWriter(token)) {
                Assert.assertEquals(2, writer.getWalId());
                appendRow(writer, TS_2, 2);
            }
            drainWalQueue();
            assertQuery("SELECT * FROM t").timestamp("ts").expectSize().returns("""
                    x\tts
                    1\t2024-01-01T00:00:00.000000Z
                    2\t2024-01-02T00:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testReleaseIdleWalWritersKeepsWriterInUse() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final TableToken token = engine.verifyTableName("t");
            final WalLocker walLocker = engine.getWalLocker();

            try (WalWriter busy = engine.getWalWriter(token)) {
                Assert.assertEquals(1, busy.getWalId());
                // the pool opens a second writer while the first one is in use; it never commits
                try (WalWriter idle = engine.getWalWriter(token)) {
                    Assert.assertEquals(2, idle.getWalId());
                }

                engine.releaseIdleWalWriters();

                Assert.assertTrue(walLocker.isWalLocked(token, 1));
                Assert.assertFalse(walLocker.isWalLocked(token, 2));
                // the writer in use still writes
                appendRow(busy, TS_1, 1);
            }
            Assert.assertTrue(walLocker.isWalLocked(token, 1));
            // the writer in use went back to the pool, which hands it out again
            try (WalWriter writer = engine.getWalWriter(token)) {
                Assert.assertEquals(1, writer.getWalId());
                appendRow(writer, TS_2, 2);
            }
            drainWalQueue();
            assertQuery("SELECT * FROM t").timestamp("ts").expectSize().returns("""
                    x\tts
                    1\t2024-01-01T00:00:00.000000Z
                    2\t2024-01-02T00:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testReleaseIdleWalWritersWithEmptyPools() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final TableToken token = engine.verifyTableName("t");

            engine.releaseIdleWalWriters();

            try (WalWriter writer = engine.getWalWriter(token)) {
                Assert.assertEquals(1, writer.getWalId());
                appendRow(writer, TS_1, 1);
            }
            drainWalQueue();
            assertQuery("SELECT * FROM t").timestamp("ts").expectSize().returns("""
                    x\tts
                    1\t2024-01-01T00:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testReleasePoolsAndCloseDrainRemainingWalAndViewWalWritersOnMsyncEio() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        final AtomicBoolean failFirstCloseMsync = new AtomicBoolean();
        final AtomicBoolean failViewWalDataSync = new AtomicBoolean();
        final AtomicBoolean failWalCloseNonFatal = new AtomicBoolean();
        final AtomicBoolean failViewWalCloseNonFatal = new AtomicBoolean();
        final AtomicBoolean failWalCtorOpenSync = new AtomicBoolean();
        final AtomicBoolean failWalRollbackError = new AtomicBoolean();
        final AtomicBoolean isTrackingPostPoisonTruncate = new AtomicBoolean();
        final ConcurrentHashMap<Long, String> openFds = new ConcurrentHashMap<>();
        final CopyOnWriteArrayList<String> postPoisonTruncatedPaths = new CopyOnWriteArrayList<>();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                final String path = openFds.remove(fd);
                final boolean isClosed = super.close(fd);
                if (path != null) {
                    if (failWalCloseNonFatal.get()
                            && isCalledFrom("WalWriter.doClose")
                            && failWalCloseNonFatal.compareAndSet(true, false)) {
                        throw CairoException.critical(0).put("injected wal close non-error exception");
                    }
                    if (failViewWalCloseNonFatal.get()
                            && isCalledFrom("ViewWalWriter.doClose")
                            && failViewWalCloseNonFatal.compareAndSet(true, false)) {
                        throw CairoException.critical(0).put("injected view wal close exception");
                    }
                }
                return isClosed;
            }

            @Override
            public void fsync(long fd) {
                if (failWalCtorOpenSync.get() && isCalledFrom("WalWriter.openNewSegment")
                        && failWalCtorOpenSync.compareAndSet(true, false)) {
                    throw CairoException.dataSyncFailureOfFd(this, fd, 5, "fsync", "injected wal ctor open fsync EIO");
                }
                super.fsync(fd);
            }

            @Override
            public void fsyncAndClose(long fd) {
                if (failWalCtorOpenSync.get() && isCalledFrom("WalWriter.openNewSegment")
                        && failWalCtorOpenSync.compareAndSet(true, false)) {
                    super.close(fd);
                    throw CairoException.dataSyncFailureOfFd(this, fd, 5, "fsync", "injected wal ctor open fsync EIO");
                }
                super.fsyncAndClose(fd);
            }

            @Override
            public void msync(long addr, long len, boolean async) {
                if (!async && failWalCtorOpenSync.get() && isCalledFrom("WalWriter.openNewSegment")
                        && failWalCtorOpenSync.compareAndSet(true, false)) {
                    throw CairoException.dataSyncFailure(this, 5, "msync", "injected wal ctor open fsync EIO");
                }
                if (!async && failWalRollbackError.get() && isCalledFrom("WalWriter.rollback0")
                        && failWalRollbackError.compareAndSet(true, false)) {
                    isTrackingPostPoisonTruncate.set(true);
                    throw new CairoError("injected wal rollback0 Error");
                }
                if (!async
                        && (isCalledFrom("WalWriter.doClose") || isCalledFrom("ViewWalWriter.doClose"))
                        && failFirstCloseMsync.compareAndSet(true, false)) {
                    isTrackingPostPoisonTruncate.set(true);
                    throw CairoException.dataSyncFailure(this, 5, "msync", "injected first wal tenant close msync EIO");
                }
                super.msync(addr, len, async);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                final long fd = super.openRW(name, opts);
                if (fd > -1) {
                    openFds.put(fd, name.asAsciiCharSequence().toString());
                }
                return fd;
            }

            @Override
            public boolean truncate(long fd, long size) {
                if ((failViewWalDataSync.get() || failFirstCloseMsync.get())
                        && isCalledFrom("ViewWalWriter.doClose")
                        && (failViewWalDataSync.compareAndSet(true, false) || failFirstCloseMsync.compareAndSet(true, false))) {
                    isTrackingPostPoisonTruncate.set(true);
                    throw CairoException.dataSyncFailure(this, 5, "ftruncate", "injected first view wal close data-sync EIO");
                }
                if (isTrackingPostPoisonTruncate.get()) {
                    final String path = openFds.get(fd);
                    postPoisonTruncatedPaths.add(path != null ? path : "fd=" + fd);
                }
                return super.truncate(fd, size);
            }
        };

        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE t1 (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE t2 (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE base (x INT)");
            execute("CREATE VIEW v1 AS (SELECT x FROM base)");
            execute("CREATE VIEW v2 AS (SELECT x FROM base)");

            final TableToken t1 = engine.verifyTableName("t1");
            final TableToken t2 = engine.verifyTableName("t2");
            final TableToken v1 = engine.verifyTableName("v1");
            final TableToken v2 = engine.verifyTableName("v2");
            final WalLocker walLocker = engine.getWalLocker();

            // 1. releaseAllWalWriters() with two idle WalWriters: EIO on first must still close second and drop entries.
            final int t1Wal1;
            final int t2Wal1;
            try (WalWriter w1 = engine.getWalWriter(t1); WalWriter w2 = engine.getWalWriter(t2)) {
                t1Wal1 = w1.getWalId();
                t2Wal1 = w2.getWalId();
                appendRow(w1, TS_1, 1);
                appendRow(w2, TS_1, 2);
            }
            Assert.assertTrue(walLocker.isWalLocked(t1, t1Wal1));
            Assert.assertTrue(walLocker.isWalLocked(t2, t2Wal1));

            postPoisonTruncatedPaths.clear();
            failFirstCloseMsync.set(true);
            try {
                engine.releaseAllWalWriters();
                Assert.fail("expected CairoError from releaseAllWalWriters msync EIO");
            } catch (CairoError expected) {
                Assert.assertTrue(CairoException.isDataSyncFailure(expected));
                TestUtils.assertContains(expected.getFlyweightMessage(), "injected first wal tenant close msync EIO");
                Assert.assertTrue(engine.isDurabilityFailed());
            } finally {
                failFirstCloseMsync.set(false);
                isTrackingPostPoisonTruncate.set(false);
                engine.resetDurabilityFailure();
            }
            Assert.assertTrue(
                    "WalWriter.doClose must not truncate _meta/_event/columns after durability poison: " + postPoisonTruncatedPaths,
                    postPoisonTruncatedPaths.isEmpty()
            );
            Assert.assertFalse("first WalWriter WAL lock must be released", walLocker.isWalLocked(t1, t1Wal1));
            Assert.assertFalse("second WalWriter WAL lock must be released", walLocker.isWalLocked(t2, t2Wal1));
            assertNoOpenFdsFor(openFds, t1.getDirName(), "wal" + t1Wal1);
            assertNoOpenFdsFor(openFds, t2.getDirName(), "wal" + t2Wal1);

            // 2. releaseAllViewWalWriters() with two idle ViewWalWriters: EIO on first must still close second.
            final int v1Wal1;
            final int v2Wal1;
            try (ViewWalWriter vw1 = engine.getViewWalWriter(v1); ViewWalWriter vw2 = engine.getViewWalWriter(v2)) {
                v1Wal1 = vw1.getWalId();
                v2Wal1 = vw2.getWalId();
                vw1.replaceViewDefinition("SELECT x FROM base WHERE x > 1", dependencies(), ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
                vw2.replaceViewDefinition("SELECT x FROM base WHERE x > 2", dependencies(), ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
            }
            Assert.assertTrue(walLocker.isWalLocked(v1, v1Wal1));
            Assert.assertTrue(walLocker.isWalLocked(v2, v2Wal1));

            postPoisonTruncatedPaths.clear();
            failFirstCloseMsync.set(true);
            try {
                engine.releaseAllViewWalWriters();
                Assert.fail("expected CairoError from releaseAllViewWalWriters msync EIO");
            } catch (CairoError expected) {
                Assert.assertTrue(CairoException.isDataSyncFailure(expected));
                Assert.assertTrue(engine.isDurabilityFailed());
            } finally {
                failFirstCloseMsync.set(false);
                isTrackingPostPoisonTruncate.set(false);
                engine.resetDurabilityFailure();
            }
            Assert.assertTrue(
                    "ViewWalWriter.doClose must not truncate _event/_event.i after durability poison: " + postPoisonTruncatedPaths,
                    postPoisonTruncatedPaths.isEmpty()
            );
            Assert.assertFalse("first ViewWalWriter WAL lock must be released", walLocker.isWalLocked(v1, v1Wal1));
            Assert.assertFalse("second ViewWalWriter WAL lock must be released", walLocker.isWalLocked(v2, v2Wal1));
            assertNoOpenFdsFor(openFds, v1.getDirName(), "wal" + v1Wal1);
            assertNoOpenFdsFor(openFds, v2.getDirName(), "wal" + v2Wal1);

            // 3. releaseIdleWalWriters() when walWriterPool throws CairoError and viewWalWriterPool throws non-Error:
            // CairoError must win (not be overwritten by finally) with the non-Error attached as suppressed, and both
            // pools must close all remaining idle tenants.
            final int t1Wal2;
            final int v1Wal2;
            try (WalWriter w1 = engine.getWalWriter(t1); ViewWalWriter vw1 = engine.getViewWalWriter(v1)) {
                t1Wal2 = w1.getWalId();
                v1Wal2 = vw1.getWalId();
                appendRow(w1, TS_2, 3);
                vw1.replaceViewDefinition("SELECT x FROM base WHERE x > 3", dependencies(), ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
            }
            failFirstCloseMsync.set(true);
            failViewWalCloseNonFatal.set(true);
            try {
                engine.releaseIdleWalWriters();
                Assert.fail("expected CairoError from releaseIdleWalWriters");
            } catch (CairoError expected) {
                Assert.assertTrue(CairoException.isDataSyncFailure(expected));
                Assert.assertEquals("view wal close exception must be suppressed under CairoError", 1, expected.getSuppressed().length);
                TestUtils.assertContains(((CairoException) expected.getSuppressed()[0]).getFlyweightMessage(), "injected view wal close exception");
            } finally {
                failFirstCloseMsync.set(false);
                failViewWalCloseNonFatal.set(false);
                engine.resetDurabilityFailure();
            }
            Assert.assertFalse(walLocker.isWalLocked(t1, t1Wal2));
            Assert.assertFalse(walLocker.isWalLocked(v1, v1Wal2));

            // 3b. Reverse order in releaseIdleWalWriters(): walWriterPool throws non-Error FIRST and
            // viewWalWriterPool throws CairoError SECOND -> CairoError must be promoted over non-Error!
            final int t1Wal2b;
            final int v1Wal2b;
            try (WalWriter w1 = engine.getWalWriter(t1); ViewWalWriter vw1 = engine.getViewWalWriter(v1)) {
                t1Wal2b = w1.getWalId();
                v1Wal2b = vw1.getWalId();
                appendRow(w1, TS_2 + 500_000L, 30);
                vw1.replaceViewDefinition("SELECT x FROM base WHERE x > 30", dependencies(), ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
            }
            failWalCloseNonFatal.set(true);
            failViewWalDataSync.set(true);
            try {
                engine.releaseIdleWalWriters();
                Assert.fail("expected CairoError promoted over earlier non-Error in releaseIdleWalWriters");
            } catch (CairoError expected) {
                Assert.assertTrue(CairoException.isDataSyncFailure(expected));
                TestUtils.assertContains(expected.getFlyweightMessage(), "injected first view wal close data-sync EIO");
                Assert.assertEquals(1, expected.getSuppressed().length);
                TestUtils.assertContains(((CairoException) expected.getSuppressed()[0]).getFlyweightMessage(), "injected wal close non-error exception");
            } finally {
                failWalCloseNonFatal.set(false);
                failViewWalDataSync.set(false);
                engine.resetDurabilityFailure();
            }
            Assert.assertFalse(walLocker.isWalLocked(t1, t1Wal2b));
            Assert.assertFalse(walLocker.isWalLocked(v1, v1Wal2b));

            // 3c. Within WalWriter.doClose(): earlier metadata.close() non-Error + later freeColumns() msync EIO
            // must promote CairoError and attach the metadata exception as suppressed (never swallow msync EIO).
            final int t1Wal2c;
            try (WalWriter w1 = engine.getWalWriter(t1)) {
                t1Wal2c = w1.getWalId();
                appendRow(w1, TS_2 + 600_000L, 31);
            }
            failWalCloseNonFatal.set(true);
            failFirstCloseMsync.set(true);
            try {
                engine.releaseAllWalWriters();
                Assert.fail("expected CairoError promoted over earlier metadata.close() non-Error in WalWriter.doClose");
            } catch (CairoError expected) {
                Assert.assertTrue(CairoException.isDataSyncFailure(expected));
                TestUtils.assertContains(expected.getFlyweightMessage(), "injected first wal tenant close msync EIO");
                Assert.assertEquals(1, expected.getSuppressed().length);
                TestUtils.assertContains(((CairoException) expected.getSuppressed()[0]).getFlyweightMessage(), "injected wal close non-error exception");
            } finally {
                failWalCloseNonFatal.set(false);
                failFirstCloseMsync.set(false);
                engine.resetDurabilityFailure();
            }
            Assert.assertFalse(walLocker.isWalLocked(t1, t1Wal2c));

            // 4. releaseInactive() across pools when an earlier pool throws CairoError: later pools must still release.
            currentMicros = 1_000_000L;
            final int t1Wal3;
            final int v1Wal3;
            try (WalWriter w1 = engine.getWalWriter(t1); ViewWalWriter vw1 = engine.getViewWalWriter(v1)) {
                t1Wal3 = w1.getWalId();
                v1Wal3 = vw1.getWalId();
                appendRow(w1, TS_2 + 1_000_000L, 4);
                vw1.replaceViewDefinition("SELECT x FROM base WHERE x > 4", dependencies(), ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
            }
            // Advance the test clock past inactive TTL so releaseInactive() visits both pools.
            currentMicros += Math.max(configuration.getInactiveWalWriterTTL(), configuration.getInactiveViewWalWriterTTL()) * 2_000L + 1_000_000L;
            failFirstCloseMsync.set(true);
            try {
                engine.releaseInactive();
                Assert.fail("expected CairoError from releaseInactive");
            } catch (CairoError expected) {
                Assert.assertTrue(CairoException.isDataSyncFailure(expected));
            } finally {
                failFirstCloseMsync.set(false);
                currentMicros = -1L;
                engine.resetDurabilityFailure();
            }
            Assert.assertFalse("walWriterPool idle writer must be released by releaseInactive", walLocker.isWalLocked(t1, t1Wal3));
            Assert.assertFalse("viewWalWriterPool idle writer must still be released after walWriterPool throws", walLocker.isWalLocked(v1, v1Wal3));

            // 5. Embedded non-halting CairoEngine.close() with two idle WalWriters and two idle ViewWalWriters:
            // EIO on first tenant must still close all remaining tenants with zero leaked fds/locks/native memory.
            final AtomicBoolean failEmbeddedCloseMsync = new AtomicBoolean();
            final ConcurrentHashMap<Long, String> embeddedOpenFds = new ConcurrentHashMap<>();
            final FilesFacade embeddedFf = new TestFilesFacadeImpl() {
                @Override
                public boolean close(long fd) {
                    embeddedOpenFds.remove(fd);
                    return super.close(fd);
                }

                @Override
                public boolean closeRemove(long fd, LPSZ path) {
                    embeddedOpenFds.remove(fd);
                    return super.closeRemove(fd, path);
                }

                @Override
                public void msync(long addr, long len, boolean async) {
                    if (!async && isCalledFrom("WalWriter.doClose")
                            && failEmbeddedCloseMsync.compareAndSet(true, false)) {
                        throw CairoException.dataSyncFailure(this, 5, "msync", "injected embedded close msync EIO");
                    }
                    super.msync(addr, len, async);
                }

                @Override
                public long openRW(LPSZ name, int opts) {
                    final long fd = super.openRW(name, opts);
                    if (fd > -1) {
                        embeddedOpenFds.put(fd, name.asAsciiCharSequence().toString());
                    }
                    return fd;
                }
            };
            final CairoConfiguration embeddedConfig = new DefaultTestCairoConfiguration(root) {
                @Override
                public int getCommitMode() {
                    return io.questdb.cairo.CommitMode.SYNC;
                }

                @Override
                public FilesFacade getFilesFacade() {
                    return embeddedFf;
                }
            };
            final CairoEngine embeddedEngine = new CairoEngine(embeddedConfig);
            final int embT1Wal;
            final int embT2Wal;
            final int embV1Wal;
            final int embV2Wal;
            TableReader leftBehindReader = null;
            try {
                // Keep a reader checked out so readerPool.close() (which runs BEFORE walWriterPool.close() in
                // CairoEngine.close()) throws a non-Error left-behind CairoException, proving CairoEngine.close()
                // promotes walWriterPool's later CairoError over readerPool's earlier CairoException.
                leftBehindReader = embeddedEngine.getReader(embeddedEngine.verifyTableName("base"));
                try (
                        WalWriter ew1 = embeddedEngine.getWalWriter(embeddedEngine.verifyTableName("t1"));
                        WalWriter ew2 = embeddedEngine.getWalWriter(embeddedEngine.verifyTableName("t2"));
                        ViewWalWriter evw1 = embeddedEngine.getViewWalWriter(embeddedEngine.verifyTableName("v1"));
                        ViewWalWriter evw2 = embeddedEngine.getViewWalWriter(embeddedEngine.verifyTableName("v2"))
                ) {
                    embT1Wal = ew1.getWalId();
                    embT2Wal = ew2.getWalId();
                    embV1Wal = evw1.getWalId();
                    embV2Wal = evw2.getWalId();
                    appendRow(ew1, TS_1, 10);
                    appendRow(ew2, TS_1, 20);
                    evw1.replaceViewDefinition("SELECT x FROM base WHERE x > 10", dependencies(), ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
                    evw2.replaceViewDefinition("SELECT x FROM base WHERE x > 20", dependencies(), ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
                }
                failEmbeddedCloseMsync.set(true);
                try {
                    embeddedEngine.close();
                    Assert.fail("expected CairoError from embedded CairoEngine.close()");
                } catch (CairoError expected) {
                    Assert.assertTrue(CairoException.isDataSyncFailure(expected));
                    Assert.assertTrue(embeddedEngine.isDurabilityFailed());
                    Assert.assertEquals("earlier readerPool left-behind exception must be suppressed under CairoError", 1, expected.getSuppressed().length);
                    TestUtils.assertContains(((CairoException) expected.getSuppressed()[0]).getFlyweightMessage(), "table is left behind on pool shutdown");
                } finally {
                    failEmbeddedCloseMsync.set(false);
                }
                assertNoOpenFdsFor(embeddedOpenFds, t1.getDirName(), "wal" + embT1Wal);
                assertNoOpenFdsFor(embeddedOpenFds, t2.getDirName(), "wal" + embT2Wal);
                assertNoOpenFdsFor(embeddedOpenFds, v1.getDirName(), "wal" + embV1Wal);
                assertNoOpenFdsFor(embeddedOpenFds, v2.getDirName(), "wal" + embV2Wal);
                Assert.assertTrue("embedded engine must close all fds", embeddedOpenFds.isEmpty());
            } finally {
                if (leftBehindReader != null) {
                    leftBehindReader.close();
                }
                embeddedEngine.close();
                engine.resetDurabilityFailure();
            }

            // 6. engine.clear() and engine.releaseCrashOrphanedWalWriters() continue past first throwing pool
            // and promote CairoError over non-Error failures.
            final int t1Wal4;
            final int v1Wal4;
            try (WalWriter w1 = engine.getWalWriter(t1); ViewWalWriter vw1 = engine.getViewWalWriter(v1)) {
                t1Wal4 = w1.getWalId();
                v1Wal4 = vw1.getWalId();
                appendRow(w1, TS_2 + 2_000_000L, 5);
                vw1.replaceViewDefinition("SELECT x FROM base WHERE x > 5", dependencies(), ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
            }
            failFirstCloseMsync.set(true);
            try {
                engine.clear();
                Assert.fail("expected CairoError from engine.clear()");
            } catch (CairoError expected) {
                Assert.assertTrue(CairoException.isDataSyncFailure(expected));
            } finally {
                failFirstCloseMsync.set(false);
                engine.resetDurabilityFailure();
            }
            Assert.assertFalse(walLocker.isWalLocked(t1, t1Wal4));
            Assert.assertFalse(walLocker.isWalLocked(v1, v1Wal4));

            // Orphaned WalWriter + ViewWalWriter on calling thread: both must be reclaimed even when first throws.
            final WalWriter orphanW = engine.getWalWriter(t1);
            final ViewWalWriter orphanVw = engine.getViewWalWriter(v1);
            final int orphanWalId = orphanW.getWalId();
            final int orphanViewWalId = orphanVw.getWalId();
            appendRow(orphanW, TS_2 + 3_000_000L, 6);
            orphanVw.replaceViewDefinition("SELECT x FROM base WHERE x > 6", dependencies(), ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
            failFirstCloseMsync.set(true);
            failViewWalCloseNonFatal.set(true);
            try {
                engine.releaseCrashOrphanedWalWriters();
                Assert.fail("expected CairoError from releaseCrashOrphanedWalWriters()");
            } catch (CairoError expected) {
                Assert.assertTrue(CairoException.isDataSyncFailure(expected));
                Assert.assertEquals(1, expected.getSuppressed().length);
                TestUtils.assertContains(((CairoException) expected.getSuppressed()[0]).getFlyweightMessage(), "injected view wal close exception");
            } finally {
                failFirstCloseMsync.set(false);
                failViewWalCloseNonFatal.set(false);
                engine.resetDurabilityFailure();
            }
            Assert.assertFalse(walLocker.isWalLocked(t1, orphanWalId));
            Assert.assertFalse(walLocker.isWalLocked(v1, orphanViewWalId));
            Assert.assertEquals(0, engine.releaseCrashOrphanedWalWriters());

            // 7. WalWriter.<init> hitting a fatal data-sync failure when doClose(false) also throws a non-Error
            // CairoException must preserve the constructor's CairoError and suppress doClose()'s CairoException.
            execute("CREATE TABLE t_wal_ctor (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken walCtorToken = engine.verifyTableName("t_wal_ctor");
            failWalCtorOpenSync.set(true);
            failWalCloseNonFatal.set(true);
            try {
                try (WalWriter ignored = engine.getWalWriter(walCtorToken)) {
                    Assert.fail("expected CairoError from WalWriter constructor");
                }
            } catch (CairoError expected) {
                Assert.assertTrue(CairoException.isDataSyncFailure(expected));
                TestUtils.assertContains(expected.getFlyweightMessage(), "injected wal ctor open fsync EIO");
                Assert.assertEquals("doClose(false) non-Error must be suppressed under ctor CairoError", 1, expected.getSuppressed().length);
                TestUtils.assertContains(((CairoException) expected.getSuppressed()[0]).getFlyweightMessage(), "injected wal close non-error exception");
            } finally {
                failWalCtorOpenSync.set(false);
                failWalCloseNonFatal.set(false);
                engine.resetDurabilityFailure();
            }

            // 8. Checked-out WalWriterTenant.close() (pool != null && entry != null) where cleanupBeforeClose()
            // throws an Error and super.close() -> doClose(false) throws a non-Error CairoException must preserve
            // the Error, attach doClose()'s exception as suppressed, release the WAL lock, and expel the slot.
            execute("CREATE TABLE t_wal_expel (s STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken walExpelToken = engine.verifyTableName("t_wal_expel");
            final String pageCrossingStr = "y".repeat((int) configuration.getDataAppendPageSize() + 1024);
            final int[] expelWalId = {-1};
            postPoisonTruncatedPaths.clear();
            isTrackingPostPoisonTruncate.set(false);
            try {
                try (WalWriter writer = engine.getWalWriter(walExpelToken)) {
                    expelWalId[0] = writer.getWalId();
                    final TableWriter.Row row = writer.newRow(TS_1);
                    row.putStr(0, pageCrossingStr);
                    row.append();
                    // Leave row uncommitted so close() -> cleanupBeforeClose() -> rollback0() rewinds across pages.
                    failWalRollbackError.set(true);
                    failWalCloseNonFatal.set(true);
                }
                Assert.fail("expected CairoError from checked-out WalWriterTenant.close()");
            } catch (CairoError expected) {
                TestUtils.assertContains(expected.getFlyweightMessage(), "injected wal rollback0 Error");
                Assert.assertEquals("doClose(false) non-Error must be suppressed under cleanupBeforeClose Error", 1, expected.getSuppressed().length);
                TestUtils.assertContains(((CairoException) expected.getSuppressed()[0]).getFlyweightMessage(), "injected wal close non-error exception");
            } finally {
                failWalRollbackError.set(false);
                failWalCloseNonFatal.set(false);
                isTrackingPostPoisonTruncate.set(false);
                engine.resetDurabilityFailure();
            }
            Assert.assertTrue(
                    "distressed WalWriter.doClose must not truncate files: " + postPoisonTruncatedPaths,
                    postPoisonTruncatedPaths.isEmpty()
            );
            Assert.assertTrue(expelWalId[0] > 0);
            Assert.assertFalse("expelled WalWriter WAL lock must be released", walLocker.isWalLocked(walExpelToken, expelWalId[0]));
            engine.releaseAllWalWriters();

            // 9. WalWriter.doClose() when freeColumns() hits fatal msync EIO AND releaseWalLock() throws a
            // non-Error CairoException must preserve CairoError, suppress unlock failure, free path/readers,
            // and skip notifyWalClosure() while the WAL lock remains held.
            final AtomicBoolean failUnlockWriter = new AtomicBoolean();
            final AtomicInteger walClosedNotifications = new AtomicInteger();
            final WalListener prevListener = engine.getWalListener();
            engine.setWalListener(new DefaultWalListener() {
                @Override
                public void walClosed(TableToken tableToken, long txn, int walId) {
                    walClosedNotifications.incrementAndGet();
                }
            });
            try (QdbrWalLocker throwingLocker = new QdbrWalLocker() {
                @Override
                public void unlockWriter(TableToken token, int walId) {
                    if (failUnlockWriter.compareAndSet(true, false)) {
                        throw CairoException.critical(0).put("injected wal unlock failure");
                    }
                    super.unlockWriter(token, walId);
                }
            }) {
                final WalWriter directWriter = new WalWriter(
                        configuration,
                        t1,
                        engine.getTableSequencerAPI(),
                        engine.getDdlListener(t1),
                        engine.getWalDirectoryPolicy(),
                        throwingLocker,
                        engine.getRecentWriteTracker(),
                        engine.getTelemetryWal()
                );
                final int directWalId = directWriter.getWalId();
                appendRow(directWriter, TS_2 + 4_000_000L, 99);
                failFirstCloseMsync.set(true);
                failUnlockWriter.set(true);
                try {
                    directWriter.close();
                    Assert.fail("expected CairoError from direct WalWriter.close()");
                } catch (CairoError expected) {
                    Assert.assertTrue(CairoException.isDataSyncFailure(expected));
                    Assert.assertTrue(engine.isDurabilityFailed());
                    Assert.assertEquals("unlockWriter failure must be suppressed under CairoError", 1, expected.getSuppressed().length);
                    TestUtils.assertContains(((CairoException) expected.getSuppressed()[0]).getFlyweightMessage(), "injected wal unlock failure");
                    Assert.assertEquals("notifyWalClosure must be skipped when releaseWalLock throws", 0, walClosedNotifications.get());
                } finally {
                    failFirstCloseMsync.set(false);
                    failUnlockWriter.set(false);
                    throwingLocker.unlockWriter(t1, directWalId);
                    engine.resetDurabilityFailure();
                }
            } finally {
                engine.setWalListener(prevListener);
            }
        });
    }

    @Test
    public void testWalWriterMetadataCloseDoesNotDoubleCloseOrTruncateAliasedMemory() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        final AtomicBoolean isMetaCloseFailing = new AtomicBoolean();
        final AtomicBoolean isMetaMunmapFailing = new AtomicBoolean();
        final AtomicInteger invalidFdCloses = new AtomicInteger();
        final AtomicInteger metaMunmapCalls = new AtomicInteger();
        final AtomicInteger metaTruncates = new AtomicInteger();
        final ConcurrentHashMap<Long, String> openFds = new ConcurrentHashMap<>();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                if (fd == -1 && isCalledFrom("WalWriterMetadata.clear")) {
                    invalidFdCloses.incrementAndGet();
                }
                final String path = openFds.remove(fd);
                final boolean isClosed = super.close(fd);
                if (path != null && path.endsWith(TableUtils.META_FILE_NAME)
                        && isMetaCloseFailing.get() && isCalledFrom("WalWriterMetadata.clear")
                        && isMetaCloseFailing.compareAndSet(true, false)) {
                    throw CairoException.critical(0).put("injected wal writer metadata close failure");
                }
                return isClosed;
            }

            @Override
            public boolean closeRemove(long fd, LPSZ path) {
                openFds.remove(fd);
                return super.closeRemove(fd, path);
            }

            @Override
            public void munmap(long address, long size, int memoryTag) {
                if (isCalledFrom("WalWriterMetadata.clear")) {
                    metaMunmapCalls.incrementAndGet();
                    if (isMetaMunmapFailing.get() && isMetaMunmapFailing.compareAndSet(true, false)) {
                        throw CairoException.critical(0).put("injected wal writer metadata munmap failure");
                    }
                }
                super.munmap(address, size, memoryTag);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                final long fd = super.openRW(name, opts);
                if (fd > -1) {
                    openFds.put(fd, name.asAsciiCharSequence().toString());
                }
                return fd;
            }

            @Override
            public boolean truncate(long fd, long size) {
                final String path = openFds.get(fd);
                if (path != null && path.endsWith(TableUtils.META_FILE_NAME)
                        && isCalledFrom("WalWriterMetadata.clear")) {
                    metaTruncates.incrementAndGet();
                }
                return super.truncate(fd, size);
            }
        };

        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE t_meta_alias (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("t_meta_alias");

            // Case 1: ff.close(_meta) throws during WalWriter.doClose().
            // Aliased roMetaMem must NOT be re-closed (no ff.close(-1)).
            try (WalWriter writer = engine.getWalWriter(token)) {
                appendRow(writer, TS_1, 1);
            }
            invalidFdCloses.set(0);
            metaTruncates.set(0);
            isMetaCloseFailing.set(true);
            try {
                engine.releaseAllWalWriters();
                Assert.fail("expected CairoException from WalWriterMetadata.clear() close");
            } catch (CairoException expected) {
                TestUtils.assertContains(expected.getFlyweightMessage(), "injected wal writer metadata close failure");
                Assert.assertFalse("WalWriterMetadata close fault must have fired", isMetaCloseFailing.get());
            } finally {
                isMetaCloseFailing.set(false);
            }
            Assert.assertEquals("aliased roMetaMem must not be re-closed with fd=-1", 0, invalidFdCloses.get());

            // Case 2: ff.munmap(_meta) throws during non-truncating WalWriterMetadata.close(false, ...).
            // Aliased roMetaMem must NOT re-enter truncating MemoryCMARWImpl.close(true) (no second munmap or truncate).
            final WalWriterMetadata walMeta = new WalWriterMetadata(ff);
            try (Path metaDir = new Path()) {
                metaDir.of(configuration.getDbRoot()).concat("wal_meta_alias_dir");
                Assert.assertEquals(0, ff.mkdirs(metaDir.slash(), configuration.getMkDirMode()));
                final int plen = metaDir.size();
                walMeta.of(token, token.getTableId(), 1, -1, 0, 0, null);
                walMeta.addColumn("x", ColumnType.INT, false, false, 0);
                walMeta.addColumn("ts", ColumnType.TIMESTAMP, false, false, 0);
                walMeta.switchTo(metaDir, plen, false);
                invalidFdCloses.set(0);
                metaMunmapCalls.set(0);
                metaTruncates.set(0);
                isMetaMunmapFailing.set(true);
                try {
                    walMeta.close(false, Vm.TRUNCATE_TO_POINTER);
                    Assert.fail("expected CairoException from WalWriterMetadata.clear() munmap");
                } catch (CairoException expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "injected wal writer metadata munmap failure");
                    Assert.assertFalse("WalWriterMetadata munmap fault must have fired", isMetaMunmapFailing.get());
                } finally {
                    isMetaMunmapFailing.set(false);
                }
                Assert.assertEquals("aliased roMetaMem must not run a second munmap", 1, metaMunmapCalls.get());
                Assert.assertEquals("aliased roMetaMem must not truncate _meta during non-truncating close", 0, metaTruncates.get());
                Assert.assertEquals("aliased roMetaMem must not issue ff.close(-1)", 0, invalidFdCloses.get());
            } finally {
                walMeta.close(false, Vm.TRUNCATE_TO_POINTER);
            }
        });
    }

    @Test
    public void testWalWriterRefreshAndCloseFailureFreesPoolSlotCleanly() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        final AtomicBoolean failGoActiveRead = new AtomicBoolean();
        final AtomicBoolean failCloseMsync = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public void msync(long addr, long len, boolean async) {
                if (!async && isCalledFrom("WalWriter.doClose")
                        && failCloseMsync.compareAndSet(true, false)) {
                    throw CairoException.dataSyncFailure(this, 5, "msync", "injected refresh-dispose close msync EIO");
                }
                super.msync(addr, len, async);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                if (failGoActiveRead.get() && isCalledFrom("applyMetadataChangeLog")
                        && failGoActiveRead.compareAndSet(true, false)) {
                    throw CairoException.critical(5).put("injected goActive metadata open failure");
                }
                return super.openRW(name, opts);
            }
        };

        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE t_refresh (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("t_refresh");
            final WalLocker walLocker = engine.getWalLocker();
            final int walId;
            try (WalWriter writer = engine.getWalWriter(token)) {
                walId = writer.getWalId();
                appendRow(writer, TS_1, 1);
                // Bump structure version while `writer` is checked out so ALTER uses a separate WAL writer,
                // then release that idle second writer before returning `writer` stale at structureVersion=0.
                execute("ALTER TABLE t_refresh ADD COLUMN y INT");
                engine.releaseIdleWalWriters();
            }
            // Evict the cached sequencer so getMetadataChangeLog() inside refresh() -> goActive() reopens it via openRW.
            engine.getTableSequencerAPI().releaseAll();

            failGoActiveRead.set(true);
            failCloseMsync.set(true);
            try {
                try (WalWriter ignored = engine.getWalWriter(token)) {
                    Assert.fail("expected CairoError from refresh + close msync failure");
                }
            } catch (CairoError expected) {
                Assert.assertTrue(CairoException.isDataSyncFailure(expected));
                TestUtils.assertContains(expected.getFlyweightMessage(), "injected refresh-dispose close msync EIO");
                Assert.assertEquals("original goActive failure must be suppressed under CairoError", 1, expected.getSuppressed().length);
                TestUtils.assertContains(((CairoException) expected.getSuppressed()[0]).getFlyweightMessage(), "injected goActive metadata open failure");
            } finally {
                failGoActiveRead.set(false);
                failCloseMsync.set(false);
                engine.resetDurabilityFailure();
            }

            Assert.assertFalse("WAL lock must be released after refresh failure", walLocker.isWalLocked(token, walId));
            // Pool slot must be free (no left-behind error on full release, and next borrow succeeds).
            engine.releaseAllWalWriters();
            try (WalWriter replacement = engine.getWalWriter(token)) {
                Assert.assertTrue("replacement must open a new WAL id", replacement.getWalId() > walId);
            }
        });
    }

    @Test
    public void testWalEventWriterCloseSkipsIndexTruncateOnNonDataSyncEventFailure() throws Exception {
        final AtomicBoolean isFailingEventTruncate = new AtomicBoolean();
        final ConcurrentHashMap<Long, String> openFds = new ConcurrentHashMap<>();
        final CopyOnWriteArrayList<String> truncatedAfterEventFailure = new CopyOnWriteArrayList<>();
        final AtomicBoolean isEventFailureFired = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                openFds.remove(fd);
                return super.close(fd);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                final long fd = super.openRW(name, opts);
                if (fd > -1) {
                    openFds.put(fd, name.asAsciiCharSequence().toString());
                }
                return fd;
            }

            @Override
            public boolean truncate(long fd, long size) {
                final String path = openFds.get(fd);
                if (path != null
                        && path.endsWith("_event")
                        && isFailingEventTruncate.compareAndSet(true, false)) {
                    isEventFailureFired.set(true);
                    throw CairoException.critical(5).put("injected non-data-sync _event truncate failure");
                }
                if (isEventFailureFired.get()) {
                    truncatedAfterEventFailure.add(path != null ? path : "fd=" + fd);
                }
                return super.truncate(fd, size);
            }
        };

        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE base (x INT)");
            execute("CREATE VIEW v_ev AS (SELECT x FROM base)");
            final TableToken viewToken = engine.verifyTableName("v_ev");
            final WalLocker walLocker = engine.getWalLocker();
            final int walId;
            try (ViewWalWriter writer = engine.getViewWalWriter(viewToken)) {
                walId = writer.getWalId();
                writer.replaceViewDefinition("SELECT x FROM base WHERE x > 0", dependencies(), ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
            }

            isFailingEventTruncate.set(true);
            try {
                engine.releaseAllViewWalWriters();
                Assert.fail("expected non-data-sync CairoException from _event close");
            } catch (CairoException expected) {
                Assert.assertFalse("failure must not be a data-sync failure", CairoException.isDataSyncFailure(expected));
                TestUtils.assertContains(expected.getFlyweightMessage(), "injected non-data-sync _event truncate failure");
            } finally {
                isFailingEventTruncate.set(false);
            }

            Assert.assertTrue("event truncate fault must have fired", isEventFailureFired.get());
            Assert.assertTrue(
                    "WalEventWriter.close must not truncate _event.i after _event close failed: " + truncatedAfterEventFailure,
                    truncatedAfterEventFailure.isEmpty()
            );
            Assert.assertFalse("WAL lock must be released", walLocker.isWalLocked(viewToken, walId));
            assertNoOpenFdsFor(openFds, viewToken.getDirName(), "wal" + walId);
        });
    }

    private static void appendRow(WalWriter writer, long timestamp, int x) {
        final TableWriter.Row row = writer.newRow(timestamp);
        row.putInt(0, x);
        row.append();
        writer.commit();
    }

    private static void assertNoOpenFdsFor(ConcurrentHashMap<Long, String> openFds, String dirName, String walDir) {
        for (String path : openFds.values()) {
            Assert.assertFalse(
                    "leaked open fd for " + dirName + '/' + walDir + ": " + path,
                    path.contains(dirName) && path.contains(walDir)
            );
        }
    }

    private static void createTable() throws Exception {
        execute("CREATE TABLE t (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
    }

    private static LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies() {
        final LowerCaseCharSequenceHashSet columns = new LowerCaseCharSequenceHashSet();
        columns.add("x");
        final LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = new LowerCaseCharSequenceObjHashMap<>();
        dependencies.put("base", columns);
        return dependencies;
    }

    private static boolean isCalledFrom(String classAndMethod) {
        for (StackTraceElement frame : Thread.currentThread().getStackTrace()) {
            if (classAndMethod.contains(".")) {
                if ((frame.getClassName().endsWith("." + classAndMethod.substring(0, classAndMethod.indexOf('.')))
                        && frame.getMethodName().equals(classAndMethod.substring(classAndMethod.indexOf('.') + 1)))) {
                    return true;
                }
            } else if (frame.getMethodName().equals(classAndMethod)) {
                return true;
            }
        }
        return false;
    }
}
