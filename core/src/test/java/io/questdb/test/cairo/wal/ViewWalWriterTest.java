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
import io.questdb.cairo.CairoError;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.file.BlockFileReader;
import io.questdb.cairo.file.BlockFileWriter;
import io.questdb.cairo.pool.ViewWalWriterPool;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.view.ViewDefinition;
import io.questdb.cairo.wal.DefaultWalDirectoryPolicy;
import io.questdb.cairo.wal.DefaultWalListener;
import io.questdb.cairo.wal.LocalDurabilityPolicy;
import io.questdb.cairo.wal.QdbrWalLocker;
import io.questdb.cairo.wal.ViewWalWriter;
import io.questdb.cairo.wal.WalDirectoryPolicy;
import io.questdb.cairo.wal.WalEventCursor;
import io.questdb.cairo.wal.WalEventReader;
import io.questdb.cairo.wal.WalListener;
import io.questdb.cairo.wal.WalLocker;
import io.questdb.cairo.wal.WalTxnType;
import io.questdb.std.FilesFacade;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.Os;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static org.junit.Assert.*;

public class ViewWalWriterTest extends AbstractCairoTest {

    @Test
    public void testBasicViewDefinitionUpdate() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base_table (id int, name string)");
            execute("create view test_view as select * from base_table");

            TableToken viewToken = engine.verifyTableName("test_view");

            String viewSql = "select * from base_table where id > 10";
            LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = getDependencies();

            int walId;
            try (ViewWalWriter writer = engine.getViewWalWriter(viewToken)) {
                walId = writer.getWalId();
                long seqTxn = writer.replaceViewDefinition(viewSql, dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
                assertTrue(seqTxn >= 0);
            }

            // Read back the view definition from WAL using WalEventReader
            try (Path path = new Path();
                 WalEventReader walEventReader = new WalEventReader(configuration)) {
                path.of(configuration.getDbRoot())
                        .concat(viewToken)
                        .concat("wal").put(walId)
                        .slash().put(0); // segment 0

                WalEventCursor eventCursor = walEventReader.of(path, 0);
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.VIEW_DEFINITION, eventCursor.getType());

                WalEventCursor.ViewDefinitionInfo viewDefInfo = eventCursor.getViewDefinitionInfo();
                assertNotNull(viewDefInfo);
                assertEquals(viewSql, viewDefInfo.getViewSql());

                LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> readDependencies = viewDefInfo.getViewDependencies();
                assertNotNull(readDependencies);
                assertEquals(1, readDependencies.size());
                assertTrue(readDependencies.contains("base_table"));

                LowerCaseCharSequenceHashSet readColumns = readDependencies.get("base_table");
                assertNotNull(readColumns);
                assertEquals(2, readColumns.size());
                assertTrue(readColumns.contains("id"));
                assertTrue(readColumns.contains("name"));
            }
        });
    }

    @Test
    public void testCloseReleasesWalLockOnEventsTruncateFailure() throws Exception {
        final AtomicBoolean failTruncate = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean truncate(long fd, long size) {
                if (failTruncate.compareAndSet(true, false)) {
                    throw CairoException.critical(5).put("injected events truncate failure");
                }
                return super.truncate(fd, size);
            }
        };

        assertMemoryLeak(ff, () -> {
            execute("create table base_table (id int, name string)");
            execute("create view test_view as select * from base_table");

            assertCloseFailsAndReleasesWalLock(
                    engine.verifyTableName("test_view"),
                    "injected events truncate failure",
                    () -> failTruncate.set(true)
            );
        });
    }

    @Test
    public void testCloseReleasesWalLockOnWalListenerFailure() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base_table (id int, name string)");
            execute("create view test_view as select * from base_table");

            final TableToken viewToken = engine.verifyTableName("test_view");
            final WalListener prevListener = engine.getWalListener();
            try {
                final AtomicBoolean walClosedCalled = new AtomicBoolean();
                engine.setWalListener(new DefaultWalListener() {
                    @Override
                    public void segmentClosed(TableToken tableToken, long txn, int walId, int segmentId) {
                        throw CairoException.critical(0).put("injected segmentClosed failure");
                    }

                    @Override
                    public void walClosed(TableToken tableToken, long txn, int walId) {
                        walClosedCalled.set(true);
                    }
                });
                assertCloseFailsAndReleasesWalLock(viewToken, "injected segmentClosed failure", null);
                assertTrue("walClosed must still run after segmentClosed throws", walClosedCalled.get());

                engine.setWalListener(new DefaultWalListener() {
                    @Override
                    public void walClosed(TableToken tableToken, long txn, int walId) {
                        throw CairoException.critical(0).put("injected walClosed failure");
                    }
                });
                assertCloseFailsAndReleasesWalLock(viewToken, "injected walClosed failure", null);
            } finally {
                engine.setWalListener(prevListener);
            }
        });
    }

    @Test
    public void testCloseSkipsTruncateWhenDurabilityPoisoned() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        final AtomicBoolean failTruncate = new AtomicBoolean();
        final AtomicInteger truncateCalls = new AtomicInteger();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean truncate(long fd, long size) {
                if (failTruncate.get()) {
                    truncateCalls.incrementAndGet();
                }
                return super.truncate(fd, size);
            }
        };

        assertMemoryLeak(ff, () -> {
            execute("create table base_table (id int, name string)");
            execute("create view test_view as select * from base_table");
            final TableToken viewToken = engine.verifyTableName("test_view");

            final ViewWalWriter writer = new ViewWalWriter(
                    configuration,
                    viewToken,
                    engine.getTableSequencerAPI(),
                    DefaultWalDirectoryPolicy.INSTANCE,
                    engine.getWalLocker()
            );
            final int walId = writer.getWalId();
            writer.replaceViewDefinition("select * from base_table where id > 1", getDependencies(), ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);

            final CairoError poisoned = engine.poisonOnDataSyncFailure(
                    CairoException.dataSyncFailureCarry(5, "fsync").put("sibling EIO")
            );
            assertNotNull(poisoned);
            failTruncate.set(true);
            try {
                writer.close();
                assertEquals("close on a durability-poisoned engine must skip truncate", 0, truncateCalls.get());
                // WAL lock must be released despite skipping truncate.
                engine.getWalLocker().lockWriter(viewToken, walId, 0);
                engine.getWalLocker().unlockWriter(viewToken, walId);
            } finally {
                failTruncate.set(false);
                engine.resetDurabilityFailure();
            }
            // Pooled ViewWalWriterTenant closed after sibling durability poison must be evicted (not parked)
            // and must skip truncate on close.
            final ViewWalWriter pooledWriter = engine.getViewWalWriter(viewToken);
            final int pooledWalId = pooledWriter.getWalId();
            pooledWriter.replaceViewDefinition("select * from base_table where id > 3", getDependencies(), ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
            assertNotNull(engine.poisonOnDataSyncFailure(
                    CairoException.dataSyncFailureCarry(5, "fsync").put("sibling EIO for pooled ViewWalWriter")
            ));
            failTruncate.set(true);
            truncateCalls.set(0);
            try {
                pooledWriter.close();
                assertEquals("pooled close on a durability-poisoned engine must skip truncate", 0, truncateCalls.get());
                assertFalse("pooled ViewWalWriter must be evicted and release WAL lock when poisoned",
                        engine.getWalLocker().isWalLocked(viewToken, pooledWalId));
            } finally {
                failTruncate.set(false);
                engine.resetDurabilityFailure();
            }
            // Positive control: walDirectoryPolicy.truncateFilesOnClose() == false skips truncate on healthy close.
            final WalDirectoryPolicy noTruncatePolicy = new DefaultWalDirectoryPolicy() {
                @Override
                public boolean truncateFilesOnClose() {
                    return false;
                }
            };
            failTruncate.set(true);
            truncateCalls.set(0);
            try (ViewWalWriter noTruncWriter = new ViewWalWriter(
                    configuration,
                    viewToken,
                    engine.getTableSequencerAPI(),
                    noTruncatePolicy,
                    engine.getWalLocker()
            )) {
                noTruncWriter.replaceViewDefinition("select * from base_table where id > 2", getDependencies(), ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
            } finally {
                failTruncate.set(false);
            }
            assertEquals("truncateFilesOnClose()==false must skip truncate", 0, truncateCalls.get());
        });
    }

    @Test
    public void testConstructorDataSyncFailureConvertsToCairoErrorAndBeatsConcurrentDrop() throws Exception {
        // Test SYNC, ADAPTIVE (ALWAYS_ON, W>0 and W=0), ADAPTIVE (REPLICA_SKIP), ASYNC, and NOSYNC.
        assertConstructorSyncFailure("sync", LocalDurabilityPolicy.ALWAYS_ON, true, false);
        assertConstructorSyncFailure("adaptive", LocalDurabilityPolicy.ALWAYS_ON, true, false);
        setProperty(PropertyKey.CAIRO_ADAPTIVE_COMMIT_GROUP_WINDOW, 0);
        try {
            assertConstructorSyncFailure("adaptive", LocalDurabilityPolicy.ALWAYS_ON, true, false);
        } finally {
            setProperty(PropertyKey.CAIRO_ADAPTIVE_COMMIT_GROUP_WINDOW, 1000);
        }
        assertConstructorSyncFailure("adaptive", LocalDurabilityPolicy.REPLICA_SKIP, false, false);
        assertConstructorSyncFailure("async", LocalDurabilityPolicy.ALWAYS_ON, false, false);
        assertConstructorSyncFailure("nosync", LocalDurabilityPolicy.ALWAYS_ON, false, false);
        // Concurrent drop during ViewWalWriter.<init> must not mask fatal CairoError as tableDropped/viewDoesNotExist.
        assertConstructorSyncFailure("sync", LocalDurabilityPolicy.ALWAYS_ON, true, true);
        assertConstructorSyncFailure("adaptive", LocalDurabilityPolicy.ALWAYS_ON, true, true);
    }

    @Test
    public void testConstructorDataSyncFailurePreservesCairoErrorWhenDoCloseAlsoThrows() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        final AtomicBoolean failMsync = new AtomicBoolean();
        final AtomicBoolean failCloseDataSync = new AtomicBoolean();
        final AtomicBoolean failRollback = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public void msync(long addr, long len, boolean async) {
                if (!async && isCalledFrom("openNewSegment") && failMsync.compareAndSet(true, false)) {
                    throw CairoException.dataSyncFailure(this, 5, "msync", "injected ctor msync EIO");
                }
                super.msync(addr, len, async);
            }

            @Override
            public boolean truncate(long fd, long size) {
                if (isCalledFrom("doClose") && failCloseDataSync.compareAndSet(true, false)) {
                    throw CairoException.dataSyncFailure(this, 5, "ftruncate", "injected view wal close EIO");
                }
                return super.truncate(fd, size);
            }
        };
        final WalDirectoryPolicy policy = new DefaultWalDirectoryPolicy() {
            @Override
            public void rollbackDirectory(Path path) {
                if (failRollback.compareAndSet(true, false)) {
                    throw CairoException.critical(0).put("injected rollback failure");
                }
            }
        };

        assertMemoryLeak(ff, () -> {
            execute("create table base_table (id int, name string)");
            execute("create view test_view as select * from base_table");
            final TableToken viewToken = engine.verifyTableName("test_view");

            // Case 1: fatal data-sync failure + secondary doClose failure => CairoError wins with suppressed cleanup error.
            failMsync.set(true);
            failRollback.set(true);
            try {
                new ViewWalWriter(
                        configuration,
                        viewToken,
                        engine.getTableSequencerAPI(),
                        policy,
                        engine.getWalLocker()
                );
                fail("expected CairoError");
            } catch (CairoError e) {
                assertTrue(CairoException.isDataSyncFailure(e));
                assertTrue(engine.isDurabilityFailed());
                assertEquals(1, e.getSuppressed().length);
                TestUtils.assertContains(e.getSuppressed()[0].getMessage(), "injected rollback failure");
            } finally {
                failMsync.set(false);
                failRollback.set(false);
                engine.resetDurabilityFailure();
            }

            // Case 2: non-sync constructor error + doClose failure => cleanup error propagates without poisoning engine.
            final AtomicBoolean failMkdir = new AtomicBoolean(true);
            final WalDirectoryPolicy failingInitAndRollback = new DefaultWalDirectoryPolicy() {
                @Override
                public void initDirectory(Path path, TableToken tableToken) {
                    if (failMkdir.compareAndSet(true, false)) {
                        throw CairoException.critical(0).put("injected non-sync init failure");
                    }
                }

                @Override
                public void rollbackDirectory(Path path) {
                    throw CairoException.critical(0).put("injected non-sync rollback failure");
                }
            };
            try {
                new ViewWalWriter(
                        configuration,
                        viewToken,
                        engine.getTableSequencerAPI(),
                        failingInitAndRollback,
                        engine.getWalLocker()
                );
                fail("expected CairoException");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "injected non-sync rollback failure");
                assertFalse(engine.isDurabilityFailed());
            }

            // Case 3: non-data-sync Error in constructor + non-Error doClose failure => Error wins with suppressed cleanup error.
            final AtomicBoolean failInitError = new AtomicBoolean(true);
            final WalDirectoryPolicy failingErrorInitAndRollback = new DefaultWalDirectoryPolicy() {
                @Override
                public void initDirectory(Path path, TableToken tableToken) {
                    if (failInitError.compareAndSet(true, false)) {
                        throw new CairoError("injected non-sync init Error");
                    }
                }

                @Override
                public void rollbackDirectory(Path path) {
                    throw CairoException.critical(0).put("injected non-sync rollback failure");
                }
            };
            try {
                new ViewWalWriter(
                        configuration,
                        viewToken,
                        engine.getTableSequencerAPI(),
                        failingErrorInitAndRollback,
                        engine.getWalLocker()
                );
                fail("expected CairoError");
            } catch (CairoError e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "injected non-sync init Error");
                assertEquals(1, e.getSuppressed().length);
                TestUtils.assertContains(e.getSuppressed()[0].getMessage(), "injected non-sync rollback failure");
                assertFalse(engine.isDurabilityFailed());
            }

            // Case 4: ViewWalWriter.doClose() when events.close throws fatal data-sync CairoError AND
            // releaseWalLock() throws a non-Error CairoException must preserve CairoError, suppress the unlock
            // failure, free path, and skip notifyWalClosure() while the lock remains held.
            final AtomicBoolean failUnlock = new AtomicBoolean();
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
                    if (failUnlock.compareAndSet(true, false)) {
                        throw CairoException.critical(0).put("injected view wal unlock failure");
                    }
                    super.unlockWriter(token, walId);
                }
            }) {
                final ViewWalWriter writer = new ViewWalWriter(
                        configuration,
                        viewToken,
                        engine.getTableSequencerAPI(),
                        DefaultWalDirectoryPolicy.INSTANCE,
                        throwingLocker
                );
                final int walId = writer.getWalId();
                writer.replaceViewDefinition("select id from base_table", new LowerCaseCharSequenceObjHashMap<>(), ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
                failCloseDataSync.set(true);
                failUnlock.set(true);
                try {
                    writer.close();
                    fail("expected CairoError");
                } catch (CairoError e) {
                    assertTrue(CairoException.isDataSyncFailure(e));
                    assertTrue(engine.isDurabilityFailed());
                    assertEquals(1, e.getSuppressed().length);
                    TestUtils.assertContains(e.getSuppressed()[0].getMessage(), "injected view wal unlock failure");
                    assertEquals("notifyWalClosure must be skipped when releaseWalLock throws", 0, walClosedNotifications.get());
                } finally {
                    failCloseDataSync.set(false);
                    failUnlock.set(false);
                    throwingLocker.unlockWriter(viewToken, walId);
                    engine.resetDurabilityFailure();
                }
            } finally {
                engine.setWalListener(prevListener);
            }
        });
    }

    @Test
    public void testHeldViewWalWriterRejectsReplaceAndRollSegmentWhenPoisonedOrDistressed() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        final AtomicBoolean failMkdirs = new AtomicBoolean();
        final AtomicBoolean poisonOnMkdirs = new AtomicBoolean();
        final AtomicBoolean trackTruncate = new AtomicBoolean();
        final AtomicInteger truncateCalls = new AtomicInteger();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public int mkdirs(Path path, int mode) {
                if (isCalledFrom("openNewSegment")) {
                    if (failMkdirs.compareAndSet(true, false)) {
                        return -1;
                    }
                    if (poisonOnMkdirs.compareAndSet(true, false)) {
                        assertNotNull(engine.poisonOnDataSyncFailure(
                                CairoException.dataSyncFailureCarry(5, "fsync").put("sibling EIO during openNewSegment")
                        ));
                        trackTruncate.set(true);
                    }
                }
                return super.mkdirs(path, mode);
            }

            @Override
            public boolean truncate(long fd, long size) {
                if (trackTruncate.get()) {
                    truncateCalls.incrementAndGet();
                }
                return super.truncate(fd, size);
            }
        };

        setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_SIZE, 1024);
        try {
            assertMemoryLeak(ff, () -> {
                execute("create table base_table (id int, name string)");
                execute("create view test_view as select * from base_table");
                final TableToken viewToken = engine.verifyTableName("test_view");

                final StringBuilder largeSql = new StringBuilder("select id from base_table where id in (");
                for (int i = 0; i < 400; i++) {
                    if (i > 0) {
                        largeSql.append(", ");
                    }
                    largeSql.append(i);
                }
                largeSql.append(')');

                // Case 1: already-acquired ViewWalWriter with pending segment rollover rejects replaceViewDefinition()
                // after durability poison without truncating or sequencing a new txn.
                try (ViewWalWriter writer = engine.getViewWalWriter(viewToken)) {
                    final long seqBefore = writer.replaceViewDefinition(
                            largeSql.toString(),
                            getDependencies(),
                            ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION
                    );
                    assertNotNull(engine.poisonOnDataSyncFailure(
                            CairoException.dataSyncFailureCarry(5, "fsync").put("sibling EIO before replaceViewDefinition")
                    ));
                    trackTruncate.set(true);
                    truncateCalls.set(0);
                    try {
                        writer.replaceViewDefinition(
                                "select id from base_table where id > 1",
                                getDependencies(),
                                ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION
                        );
                        fail("expected CairoError on poisoned engine");
                    } catch (CairoError expected) {
                        TestUtils.assertContains(expected.getMessage(), "engine is poisoned by a failed durability barrier");
                        assertTrue(writer.isDistressed());
                        assertEquals(seqBefore, engine.getTableSequencerAPI().lastTxn(viewToken));
                    }
                } finally {
                    trackTruncate.set(false);
                    engine.resetDurabilityFailure();
                }
                assertEquals("poisoned replaceViewDefinition and close must not truncate", 0, truncateCalls.get());

                // Case 2: already-acquired ViewWalWriter rejects direct rollSegment() after durability poison without truncating.
                try (ViewWalWriter writer = engine.getViewWalWriter(viewToken)) {
                    writer.replaceViewDefinition(
                            "select id from base_table where id > 2",
                            getDependencies(),
                            ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION
                    );
                    assertNotNull(engine.poisonOnDataSyncFailure(
                            CairoException.dataSyncFailureCarry(5, "fsync").put("sibling EIO before rollSegment")
                    ));
                    trackTruncate.set(true);
                    truncateCalls.set(0);
                    try {
                        writer.rollSegment();
                        fail("expected CairoError on poisoned engine");
                    } catch (CairoError expected) {
                        TestUtils.assertContains(expected.getMessage(), "engine is poisoned by a failed durability barrier");
                        assertTrue(writer.isDistressed());
                    }
                } finally {
                    trackTruncate.set(false);
                    engine.resetDurabilityFailure();
                }
                assertEquals("poisoned rollSegment and close must not truncate", 0, truncateCalls.get());

                // Case 3: non-fatal failure distresses ViewWalWriter; subsequent replaceViewDefinition() and rollSegment()
                // fail with CairoException without poisoning the engine.
                try (ViewWalWriter writer = engine.getViewWalWriter(viewToken)) {
                    failMkdirs.set(true);
                    try {
                        writer.rollSegment();
                        fail("expected non-sync CairoException");
                    } catch (CairoException expected) {
                        assertTrue(writer.isDistressed());
                        assertFalse(engine.isDurabilityFailed());
                    } finally {
                        failMkdirs.set(false);
                    }
                    try {
                        writer.replaceViewDefinition(
                                "select id from base_table where id > 3",
                                getDependencies(),
                                ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION
                        );
                        fail("expected distressed CairoException");
                    } catch (CairoException expected) {
                        TestUtils.assertContains(expected.getFlyweightMessage(), "view WAL writer is distressed and cannot be used any more");
                        assertFalse(engine.isDurabilityFailed());
                    }
                    try {
                        writer.rollSegment();
                        fail("expected distressed CairoException");
                    } catch (CairoException expected) {
                        TestUtils.assertContains(expected.getFlyweightMessage(), "view WAL writer is distressed and cannot be used any more");
                        assertFalse(engine.isDurabilityFailed());
                    }
                }

                // Case 4: sibling poisons durability mid-openNewSegment (between checkDistressed and openEventFile)
                // => openEventFile skips truncating the prior segment's event files.
                try (ViewWalWriter writer = engine.getViewWalWriter(viewToken)) {
                    writer.replaceViewDefinition(
                            "select id from base_table where id > 4",
                            getDependencies(),
                            ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION
                    );
                    truncateCalls.set(0);
                    poisonOnMkdirs.set(true);
                    writer.rollSegment();
                    assertTrue(engine.isDurabilityFailed());
                    assertFalse("sibling poison must have fired inside openNewSegment", poisonOnMkdirs.get());
                } finally {
                    poisonOnMkdirs.set(false);
                    trackTruncate.set(false);
                    engine.resetDurabilityFailure();
                }
                assertEquals("openNewSegment after mid-roll poison must skip truncation", 0, truncateCalls.get());
            });
        } finally {
            setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_SIZE, 0);
        }
    }

    @Test
    public void testReplaceViewDefinitionAndRollSegmentConvertFatalDataSyncFailure() throws Exception {
        assertReplaceAndRollSyncFailure("sync", LocalDurabilityPolicy.ALWAYS_ON, true);
        assertReplaceAndRollSyncFailure("adaptive", LocalDurabilityPolicy.ALWAYS_ON, true);
        assertReplaceAndRollSyncFailure("adaptive", LocalDurabilityPolicy.REPLICA_SKIP, false);
        assertReplaceAndRollSyncFailure("async", LocalDurabilityPolicy.ALWAYS_ON, false);
        assertReplaceAndRollSyncFailure("nosync", LocalDurabilityPolicy.ALWAYS_ON, false);
    }

    @Test
    public void testRollSegmentDataSyncFailurePreservesCairoErrorWhenNotifySegmentClosureThrows() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        final AtomicBoolean failMsync = new AtomicBoolean();
        final AtomicBoolean failMkdirs = new AtomicBoolean();
        final AtomicBoolean failRollback = new AtomicBoolean();
        final AtomicBoolean failSegmentClosed = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public int mkdirs(Path path, int mode) {
                if (isCalledFrom("openNewSegment") && failMkdirs.compareAndSet(true, false)) {
                    return -1;
                }
                return super.mkdirs(path, mode);
            }

            @Override
            public void msync(long addr, long len, boolean async) {
                if (!async && isCalledFrom("openNewSegment") && failMsync.compareAndSet(true, false)) {
                    throw CairoException.dataSyncFailure(this, 5, "msync", "injected rollSegment msync EIO");
                }
                super.msync(addr, len, async);
            }
        };
        final WalDirectoryPolicy policy = new DefaultWalDirectoryPolicy() {
            @Override
            public void rollbackDirectory(Path path) {
                if (failRollback.compareAndSet(true, false)) {
                    throw CairoException.critical(0).put("injected rollSegment rollback failure");
                }
            }
        };

        assertMemoryLeak(ff, () -> {
            execute("create table base_table (id int, name string)");
            execute("create view test_view as select * from base_table");
            final TableToken viewToken = engine.verifyTableName("test_view");

            // Case 1: fatal data-sync failure in rollSegment() + secondary rollbackDirectory failure on empty segment 0
            // => CairoError wins, engine is poisoned, rollback failure attaches as suppressed.
            try (ViewWalWriter writer = new ViewWalWriter(
                    configuration,
                    viewToken,
                    engine.getTableSequencerAPI(),
                    policy,
                    engine.getWalLocker()
            )) {
                failMsync.set(true);
                failRollback.set(true);
                try {
                    writer.rollSegment();
                    fail("expected CairoError");
                } catch (CairoError e) {
                    assertTrue(CairoException.isDataSyncFailure(e));
                    assertTrue(engine.isDurabilityFailed());
                    assertTrue(writer.isDistressed());
                    assertEquals(1, e.getSuppressed().length);
                    TestUtils.assertContains(e.getSuppressed()[0].getMessage(), "injected rollSegment rollback failure");
                } finally {
                    failMsync.set(false);
                    failRollback.set(false);
                }
            } finally {
                engine.resetDurabilityFailure();
            }

            // Case 2: fatal data-sync failure in rollSegment() + secondary WalListener.segmentClosed failure on
            // non-empty segment 0 => CairoError wins, engine is poisoned, listener failure attaches as suppressed.
            final WalListener prevListener = engine.getWalListener();
            engine.setWalListener(new DefaultWalListener() {
                @Override
                public void segmentClosed(TableToken tableToken, long txn, int walId, int segmentId) {
                    if (failSegmentClosed.compareAndSet(true, false)) {
                        throw CairoException.critical(0).put("injected rollSegment segmentClosed failure");
                    }
                }
            });
            try {
                try (ViewWalWriter writer = new ViewWalWriter(
                        configuration,
                        viewToken,
                        engine.getTableSequencerAPI(),
                        policy,
                        engine.getWalLocker()
                )) {
                    writer.replaceViewDefinition("select id from base_table", getDependencies(), ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
                    failMsync.set(true);
                    failSegmentClosed.set(true);
                    try {
                        writer.rollSegment();
                        fail("expected CairoError");
                    } catch (CairoError e) {
                        assertTrue(CairoException.isDataSyncFailure(e));
                        assertTrue(engine.isDurabilityFailed());
                        assertTrue(writer.isDistressed());
                        assertEquals(1, e.getSuppressed().length);
                        TestUtils.assertContains(e.getSuppressed()[0].getMessage(), "injected rollSegment segmentClosed failure");
                    } finally {
                        failMsync.set(false);
                        failSegmentClosed.set(false);
                    }
                }
            } finally {
                engine.setWalListener(prevListener);
                engine.resetDurabilityFailure();
            }

            // Case 3: non-sync failure in rollSegment() + secondary rollbackDirectory failure
            // => rollback CairoException propagates without poisoning the engine.
            try (ViewWalWriter writer = new ViewWalWriter(
                    configuration,
                    viewToken,
                    engine.getTableSequencerAPI(),
                    policy,
                    engine.getWalLocker()
            )) {
                failMkdirs.set(true);
                failRollback.set(true);
                try {
                    writer.rollSegment();
                    fail("expected CairoException");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "injected rollSegment rollback failure");
                    assertFalse(engine.isDurabilityFailed());
                } finally {
                    failMkdirs.set(false);
                    failRollback.set(false);
                }
            }
        });
    }

    @Test
    public void testEmptyDependencyColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base_table (id int, name string)");
            execute("create view test_view as select * from base_table");

            TableToken viewToken = engine.verifyTableName("test_view");

            String viewSql = "select count(*) from base_table";
            LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = new LowerCaseCharSequenceObjHashMap<>();
            LowerCaseCharSequenceHashSet columns = new LowerCaseCharSequenceHashSet();
            // Empty columns set
            dependencies.put("base_table", columns);

            int walId;
            try (ViewWalWriter writer = engine.getViewWalWriter(viewToken)) {
                walId = writer.getWalId();
                long seqTxn = writer.replaceViewDefinition(viewSql, dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
                assertTrue(seqTxn >= 0);
            }

            // Read back the WAL to verify empty column set is persisted correctly
            try (Path path = new Path();
                 WalEventReader walEventReader = new WalEventReader(configuration)) {
                path.of(configuration.getDbRoot())
                        .concat(viewToken)
                        .concat("wal").put(walId)
                        .slash().put(0); // segment 0

                WalEventCursor eventCursor = walEventReader.of(path, 0);
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.VIEW_DEFINITION, eventCursor.getType());

                WalEventCursor.ViewDefinitionInfo viewDefInfo = eventCursor.getViewDefinitionInfo();
                assertNotNull(viewDefInfo);
                assertEquals(viewSql, viewDefInfo.getViewSql());

                // Verify that dependency exists but with empty columns
                LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> readDependencies = viewDefInfo.getViewDependencies();
                assertNotNull(readDependencies);
                assertEquals(1, readDependencies.size());
                assertTrue(readDependencies.contains("base_table"));

                LowerCaseCharSequenceHashSet readColumns = readDependencies.get("base_table");
                assertNotNull(readColumns);
                assertEquals(0, readColumns.size());
            }
        });
    }

    @Test
    public void testGetTableToken() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base_table (id int, name string)");
            execute("create view test_view as select * from base_table");

            TableToken viewToken = engine.verifyTableName("test_view");

            try (ViewWalWriter writer = engine.getViewWalWriter(viewToken)) {
                TableToken retrievedToken = writer.getTableToken();
                assertNotNull(retrievedToken);
                assertEquals(viewToken.getTableName(), retrievedToken.getTableName());
                assertTrue(retrievedToken.isView());
            }
        });
    }

    @Test
    public void testGetViewWalWriterRejectsNonViewTokens() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_wal (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("CREATE TABLE t_nonwal (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
            execute("CREATE MATERIALIZED VIEW mv_v AS (SELECT ts, count() cnt FROM t_wal SAMPLE BY 1h) PARTITION BY DAY");
            execute("""
                    CREATE LIVE VIEW lv_v FLUSH EVERY 1s START FROM NOW AS
                    SELECT ts, a, row_number() OVER w AS rn FROM t_wal
                    WINDOW w AS (PARTITION BY a ORDER BY ts ANCHOR DAILY '00:00')
                    """);
            execute("CREATE VIEW v_ok AS (SELECT a, ts FROM t_wal)");
            execute("CREATE VIEW v_cached AS (SELECT a, ts FROM t_wal)");
            execute("CREATE TABLE t_dropped (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("CREATE TABLE t_stale (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("CREATE VIEW v_dropped AS (SELECT a, ts FROM t_wal)");
            execute("CREATE VIEW v_stale AS (SELECT a, ts FROM t_wal)");
            drainViewQueue();

            final TableToken walToken = engine.verifyTableName("t_wal");
            final TableToken nonWalToken = engine.verifyTableName("t_nonwal");
            final TableToken mvToken = engine.verifyTableName("mv_v");
            final TableToken lvToken = engine.verifyTableName("lv_v");
            final TableToken viewToken = engine.verifyTableName("v_ok");
            final TableToken cachedViewToken = engine.verifyTableName("v_cached");
            final TableToken droppedTableToken = engine.verifyTableName("t_dropped");
            final TableToken staleTableToken = engine.verifyTableName("t_stale");
            final TableToken droppedViewToken = engine.verifyTableName("v_dropped");
            final TableToken staleViewToken = engine.verifyTableName("v_stale");

            execute("DROP TABLE t_dropped");
            execute("DROP TABLE t_stale");
            execute("CREATE TABLE t_stale (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("DROP VIEW v_dropped");
            execute("DROP VIEW v_stale");
            execute("CREATE VIEW v_stale AS (SELECT a, ts FROM t_wal)");
            drainViewQueue();

            final TableToken[] nonViewTokens = {walToken, nonWalToken, mvToken, lvToken};
            final long[] seqTxnBefore = new long[nonViewTokens.length];
            final int[] walDirsBefore = new int[nonViewTokens.length];
            for (int i = 0; i < nonViewTokens.length; i++) {
                final TableToken token = nonViewTokens[i];
                seqTxnBefore[i] = token.isWal() ? engine.getTableSequencerAPI().lastTxn(token) : -1L;
                walDirsBefore[i] = ReplicaSkipAnchorTest.countWalDirs(token);
            }

            try (
                    ViewWalWriterPool directPool = new ViewWalWriterPool(configuration, engine);
                    BlockFileWriter blockFileWriter = new BlockFileWriter(configuration.getFilesFacade(), configuration.getCommitMode());
                    Path path = new Path()
            ) {
                // Every non-view token kind (WAL table, BYPASS WAL table, mat view, live view)
                // must fail cleanly across engine.getViewWalWriter, engine.replaceViewDefinition,
                // direct ViewWalWriterPool.get, and direct ViewWalWriter construction.
                for (int i = 0; i < nonViewTokens.length; i++) {
                    final TableToken token = nonViewTokens[i];
                    final String expectedMessage = "table is not a view [table=" + token.getTableName() + ']';

                    assertNotAViewRejection(() -> engine.getViewWalWriter(token), expectedMessage);
                    assertNotAViewRejection(() -> directPool.get(token), expectedMessage);
                    assertNotAViewRejection(
                            () -> new ViewWalWriter(
                                    configuration,
                                    token,
                                    engine.getTableSequencerAPI(),
                                    DefaultWalDirectoryPolicy.INSTANCE,
                                    engine.getWalLocker()
                            ),
                            expectedMessage
                    );

                    try {
                        engine.replaceViewDefinition(token, "SELECT 1", getDependencies(), blockFileWriter, path);
                        fail("expected replaceViewDefinition rejection for " + token.getTableName());
                    } catch (CairoException e) {
                        WalWriterTest.assertNonCriticalRejection(e, expectedMessage);
                    }

                    assertEquals(walDirsBefore[i], ReplicaSkipAnchorTest.countWalDirs(token));
                    if (token.isWal()) {
                        assertEquals(seqTxnBefore[i], engine.getTableSequencerAPI().lastTxn(token));
                    }
                    assertNull(engine.getViewGraph().getViewDefinition(token));
                }
                assertTrue("direct ViewWalWriterPool must not allocate entries for non-view tokens", directPool.entries().isEmpty());

                // Precedence: dropped tokens throw tableDoesNotExist, stale tokens throw TableReferenceOutOfDateException.
                for (TableToken dropped : new TableToken[]{droppedTableToken, droppedViewToken}) {
                    try (ViewWalWriter ignored = engine.getViewWalWriter(dropped)) {
                        fail("expected tableDoesNotExist for " + dropped.getTableName());
                    } catch (CairoException e) {
                        assertTrue("expected tableDoesNotExist, got: " + e.getFlyweightMessage(), e.isTableDoesNotExist());
                    }
                }
                for (TableToken stale : new TableToken[]{staleTableToken, staleViewToken}) {
                    try (ViewWalWriter ignored = engine.getViewWalWriter(stale)) {
                        fail("expected TableReferenceOutOfDateException for " + stale.getTableName());
                    } catch (TableReferenceOutOfDateException expected) {
                        // expected
                    }
                }

                // Warm one cached entry in directPool so poisoning tests both cached and uncached pool acquires.
                try (ViewWalWriter cached = directPool.get(cachedViewToken)) {
                    assertNotNull(cached);
                }
                assertEquals(1, directPool.entries().size());

                // Precedence: durability poisoning beats verifyTableToken and requireViewToken on every door.
                final int viewWalDirsBeforePoison = ReplicaSkipAnchorTest.countWalDirs(viewToken);
                final CairoError poisoned = engine.poisonOnDataSyncFailure(
                        CairoException.dataSyncFailureCarry(5, "fsync").put("injected EIO")
                );
                assertNotNull(poisoned);
                try {
                    for (TableToken tok : new TableToken[]{
                            viewToken, walToken, nonWalToken, mvToken, lvToken,
                            droppedTableToken, staleTableToken, droppedViewToken, staleViewToken
                    }) {
                        TestUtils.assertDurabilityPoisoned(() -> engine.getViewWalWriter(tok));
                    }
                    TestUtils.assertDurabilityPoisoned(() -> directPool.get(cachedViewToken));
                    for (TableToken tok : new TableToken[]{viewToken, walToken, nonWalToken}) {
                        TestUtils.assertDurabilityPoisoned(() -> directPool.get(tok));
                        TestUtils.assertDurabilityPoisoned(() -> new ViewWalWriter(
                                configuration,
                                tok,
                                engine.getTableSequencerAPI(),
                                DefaultWalDirectoryPolicy.INSTANCE,
                                engine.getWalLocker()
                        ));
                    }
                    assertEquals("direct ViewWalWriterPool must not allocate new entries while poisoned", 1, directPool.entries().size());
                    assertEquals(viewWalDirsBeforePoison, ReplicaSkipAnchorTest.countWalDirs(viewToken));
                } finally {
                    engine.resetDurabilityFailure();
                }

                // Positive controls after reset: regular view works across engine, pool, and direct ctor;
                // non-view tables remain healthy and writable.
                final long viewSeqBefore = engine.getTableSequencerAPI().lastTxn(viewToken);
                try (ViewWalWriter writer = engine.getViewWalWriter(viewToken)) {
                    final long seqTxn = writer.replaceViewDefinition(
                            "SELECT a + 1 AS a, ts FROM t_wal",
                            getDependencies(),
                            ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION
                    );
                    assertTrue(seqTxn > viewSeqBefore);
                }
                try (ViewWalWriter pooled = directPool.get(viewToken)) {
                    assertNotNull(pooled);
                }
                try (ViewWalWriter direct = new ViewWalWriter(
                        configuration,
                        viewToken,
                        engine.getTableSequencerAPI(),
                        DefaultWalDirectoryPolicy.INSTANCE,
                        engine.getWalLocker()
                )) {
                    assertNotNull(direct);
                }
            }

            execute("INSERT INTO t_wal VALUES (1, '2024-01-01T00:00:00.000000Z')");
            execute("INSERT INTO t_nonwal VALUES (2, '2024-01-01T00:00:00.000000Z')");
            drainWalQueue();
            assertQuery("SELECT a FROM t_wal").noLeakCheck().expectSize().returns("a\n1\n");
            assertQuery("SELECT a FROM t_nonwal").noLeakCheck().expectSize().returns("a\n2\n");
        });
    }

    @Test
    public void testMultipleViewDefinitionUpdates() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base_table (id int, name string)");
            execute("create view test_view as select * from base_table");

            TableToken viewToken = engine.verifyTableName("test_view");

            String viewSql1 = "select * from base_table where id > 10";
            String viewSql2 = "select * from base_table where id < 100";

            LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = getDependencies();

            int walId;
            try (ViewWalWriter writer = engine.getViewWalWriter(viewToken)) {
                walId = writer.getWalId();
                long seqTxn1 = writer.replaceViewDefinition(viewSql1, dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
                long seqTxn2 = writer.replaceViewDefinition(viewSql2, dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
                assertEquals(1, seqTxn1);
                assertEquals(2, seqTxn2);
            }

            // Read back both view definitions from WAL
            try (Path path = new Path();
                 WalEventReader walEventReader = new WalEventReader(configuration)) {
                path.of(configuration.getDbRoot())
                        .concat(viewToken)
                        .concat("wal").put(walId)
                        .slash().put(0); // segment 0

                // First view definition
                WalEventCursor eventCursor1 = walEventReader.of(path, 0);
                assertEquals(0, eventCursor1.getTxn());
                assertEquals(WalTxnType.VIEW_DEFINITION, eventCursor1.getType());

                WalEventCursor.ViewDefinitionInfo viewDefInfo1 = eventCursor1.getViewDefinitionInfo();
                assertNotNull(viewDefInfo1);
                assertEquals(viewSql1, viewDefInfo1.getViewSql());

                LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> readDependencies1 = viewDefInfo1.getViewDependencies();
                assertNotNull(readDependencies1);
                assertEquals(1, readDependencies1.size());
                assertTrue(readDependencies1.contains("base_table"));

                LowerCaseCharSequenceHashSet readColumns1 = readDependencies1.get("base_table");
                assertNotNull(readColumns1);
                assertEquals(2, readColumns1.size());
                assertTrue(readColumns1.contains("id"));
                assertTrue(readColumns1.contains("name"));

                // Second view definition
                WalEventCursor eventCursor2 = walEventReader.of(path, 1);
                assertEquals(1, eventCursor2.getTxn());
                assertEquals(WalTxnType.VIEW_DEFINITION, eventCursor2.getType());

                WalEventCursor.ViewDefinitionInfo viewDefInfo2 = eventCursor2.getViewDefinitionInfo();
                assertNotNull(viewDefInfo2);
                assertEquals(viewSql2, viewDefInfo2.getViewSql());

                LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> readDependencies2 = viewDefInfo2.getViewDependencies();
                assertNotNull(readDependencies2);
                assertEquals(1, readDependencies2.size());
                assertTrue(readDependencies2.contains("base_table"));

                LowerCaseCharSequenceHashSet readColumns2 = readDependencies2.get("base_table");
                assertNotNull(readColumns2);
                assertEquals(2, readColumns2.size());
                assertTrue(readColumns2.contains("id"));
                assertTrue(readColumns2.contains("name"));
            }
        });
    }

    @Test
    public void testOverlappingViewWalWriters() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base_table (id int, name string)");
            execute("create view view1 as select * from base_table");

            TableToken viewToken = engine.verifyTableName("view1");

            String viewSql1 = "select * from base_table where id > 10";
            String viewSql2 = "select * from base_table where id > 20";
            LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = getDependencies();

            int walId1, walId2;
            try (ViewWalWriter writer1 = engine.getViewWalWriter(viewToken);
                 ViewWalWriter writer2 = engine.getViewWalWriter(viewToken)) {

                walId1 = writer1.getWalId();
                walId2 = writer2.getWalId();

                long seqTxn11 = writer1.replaceViewDefinition(viewSql1, dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
                long seqTxn21 = writer2.replaceViewDefinition(viewSql1, dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
                long seqTxn12 = writer1.replaceViewDefinition(viewSql2, dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
                long seqTxn22 = writer2.replaceViewDefinition(viewSql2, dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);

                assertEquals(1, seqTxn11);
                assertEquals(2, seqTxn21);
                assertEquals(3, seqTxn12);
                assertEquals(4, seqTxn22);
            }

            // Read back WAL events from writer1
            try (Path path = new Path();
                 WalEventReader walEventReader = new WalEventReader(configuration)) {
                path.of(configuration.getDbRoot())
                        .concat(viewToken)
                        .concat("wal").put(walId1)
                        .slash().put(0); // segment 0

                // Writer1 wrote 2 view definitions
                for (int i = 0; i < 2; i++) {
                    WalEventCursor eventCursor = walEventReader.of(path, i);
                    assertEquals(i, eventCursor.getTxn());
                    assertEquals(WalTxnType.VIEW_DEFINITION, eventCursor.getType());

                    WalEventCursor.ViewDefinitionInfo viewDefInfo = eventCursor.getViewDefinitionInfo();
                    assertNotNull(viewDefInfo);

                    String expectedViewSql = i == 0 ? viewSql1 : viewSql2;
                    assertEquals(expectedViewSql, viewDefInfo.getViewSql());

                    LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> readDependencies = viewDefInfo.getViewDependencies();
                    assertNotNull(readDependencies);
                    assertEquals(1, readDependencies.size());
                    assertTrue(readDependencies.contains("base_table"));

                    LowerCaseCharSequenceHashSet readColumns = readDependencies.get("base_table");
                    assertNotNull(readColumns);
                    assertEquals(2, readColumns.size());
                    assertTrue(readColumns.contains("id"));
                    assertTrue(readColumns.contains("name"));
                }
            }

            // Read back WAL events from writer2
            try (Path path = new Path();
                 WalEventReader walEventReader = new WalEventReader(configuration)) {
                path.of(configuration.getDbRoot())
                        .concat(viewToken)
                        .concat("wal").put(walId2)
                        .slash().put(0); // segment 0

                // Writer2 wrote 2 view definitions
                for (int i = 0; i < 2; i++) {
                    WalEventCursor eventCursor = walEventReader.of(path, i);
                    assertEquals(i, eventCursor.getTxn());
                    assertEquals(WalTxnType.VIEW_DEFINITION, eventCursor.getType());

                    WalEventCursor.ViewDefinitionInfo viewDefInfo = eventCursor.getViewDefinitionInfo();
                    assertNotNull(viewDefInfo);

                    String expectedViewSql = i == 0 ? viewSql1 : viewSql2;
                    assertEquals(expectedViewSql, viewDefInfo.getViewSql());

                    LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> readDependencies = viewDefInfo.getViewDependencies();
                    assertNotNull(readDependencies);
                    assertEquals(1, readDependencies.size());
                    assertTrue(readDependencies.contains("base_table"));

                    LowerCaseCharSequenceHashSet readColumns = readDependencies.get("base_table");
                    assertNotNull(readColumns);
                    assertEquals(2, readColumns.size());
                    assertTrue(readColumns.contains("id"));
                    assertTrue(readColumns.contains("name"));
                }
            }
        });
    }

    @Test
    public void testSegmentRolloverOnSizeThreshold() throws Exception {
        // small segment size to force rollover
        setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_SIZE, 1024);

        assertMemoryLeak(() -> {
            execute("create table base_table (id int, name string)");
            execute("create view test_view as select * from base_table");

            TableToken viewToken = engine.verifyTableName("test_view");

            // Create a large view SQL to exceed segment size
            StringBuilder largeViewSql = new StringBuilder("select * from base_table where id in (");
            for (int i = 0; i < 1000; i++) {
                if (i > 0) largeViewSql.append(", ");
                largeViewSql.append(i);
            }
            largeViewSql.append(")");

            LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = getDependencies();

            int walId;
            try (ViewWalWriter writer = engine.getViewWalWriter(viewToken)) {
                walId = writer.getWalId();
                // Write multiple large view definitions to trigger rollover
                for (int i = 0; i < 3; i++) {
                    writer.replaceViewDefinition(largeViewSql.toString(), dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
                }
            }

            // Verify that multiple segments were created due to rollover
            assertSegmentExistence(true, viewToken, walId, 0);
            assertSegmentExistence(true, viewToken, walId, 1);
            // At least 2 segments should exist, possibly more depending on exact sizes
            // Segment 2 might or might not exist depending on how the data was split
        });
    }

    @Test
    public void testSequentialViewDefinitionReplacements() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base_table (id int, name string, value double)");
            execute("create view test_view as select * from base_table");

            TableToken viewToken = engine.verifyTableName("test_view");

            LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = new LowerCaseCharSequenceObjHashMap<>();
            LowerCaseCharSequenceHashSet columns = new LowerCaseCharSequenceHashSet();
            columns.add("id");
            columns.add("name");
            columns.add("value");
            dependencies.put("base_table", columns);

            int walId;
            try (ViewWalWriter writer = engine.getViewWalWriter(viewToken)) {
                walId = writer.getWalId();
                for (int i = 0; i < 10; i++) {
                    String viewSql = "select * from base_table where id > " + i;
                    long seqTxn = writer.replaceViewDefinition(viewSql, dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
                    assertEquals(i + 1, seqTxn);
                }
            }

            // Read back all 10 view definitions from WAL using WalEventReader
            try (Path path = new Path();
                 WalEventReader walEventReader = new WalEventReader(configuration)) {
                path.of(configuration.getDbRoot())
                        .concat(viewToken)
                        .concat("wal").put(walId)
                        .slash().put(0); // segment 0

                // Read all 10 events from the segment
                for (int i = 0; i < 10; i++) {
                    WalEventCursor eventCursor = walEventReader.of(path, i);

                    assertEquals(i, eventCursor.getTxn());
                    assertEquals(WalTxnType.VIEW_DEFINITION, eventCursor.getType());

                    WalEventCursor.ViewDefinitionInfo viewDefInfo = eventCursor.getViewDefinitionInfo();
                    assertNotNull(viewDefInfo);

                    String expectedViewSql = "select * from base_table where id > " + i;
                    assertEquals(expectedViewSql, viewDefInfo.getViewSql());

                    LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> readDependencies = viewDefInfo.getViewDependencies();
                    assertNotNull(readDependencies);
                    assertEquals(1, readDependencies.size());
                    assertTrue(readDependencies.contains("base_table"));

                    LowerCaseCharSequenceHashSet readColumns = readDependencies.get("base_table");
                    assertNotNull(readColumns);
                    assertEquals(3, readColumns.size());
                    assertTrue(readColumns.contains("id"));
                    assertTrue(readColumns.contains("name"));
                    assertTrue(readColumns.contains("value"));
                }
            }
        });
    }

    @Test
    public void testViewDefinitionFormatVersion() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base_table (id int, name string)");
            execute("create view test_view as select * from base_table");
            drainWalAndViewQueues();
            final TableToken viewToken = engine.verifyTableName("test_view");
            assertEquals(ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION, engine.getViewGraph().getViewDefinition(viewToken).getFormatVersion());

            // The event of a definition of a later version carries the version after the dependencies. The event of
            // one of the initial version ends with them, as the event an earlier release writes does.
            final LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = getDependencies();
            final int walId;
            final long seqTxn;
            try (ViewWalWriter writer = engine.getViewWalWriter(viewToken)) {
                walId = writer.getWalId();
                writer.replaceViewDefinition("select id from base_table", dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
                seqTxn = writer.replaceViewDefinition("select name from base_table", dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION_INITIAL);
            }
            try (Path path = new Path(); WalEventReader walEventReader = new WalEventReader(configuration)) {
                path.of(configuration.getDbRoot()).concat(viewToken).concat("wal").put(walId).slash().put(0);
                final WalEventCursor.ViewDefinitionInfo current = walEventReader.of(path, 0).getViewDefinitionInfo();
                assertEquals("select id from base_table", current.getViewSql());
                assertEquals(ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION, current.getFormatVersion());
                final WalEventCursor.ViewDefinitionInfo initial = walEventReader.of(path, 1).getViewDefinitionInfo();
                assertEquals("select name from base_table", initial.getViewSql());
                assertEquals(1, initial.getViewDependencies().size());
                assertEquals(ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION_INITIAL, initial.getFormatVersion());
            }

            // The WAL apply job records the definition in the version of its event, as a replica does, in memory and
            // in the definition file a restart reads back.
            drainWalAndViewQueues();
            assertAppliedDefinition(viewToken, "select name from base_table", seqTxn, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION_INITIAL);
        });
    }

    @Test
    public void testViewDefinitionFormatVersionOfAppliedEvents() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base_table (id INT, name STRING)");
            execute("CREATE VIEW test_view AS SELECT * FROM base_table");
            drainWalAndViewQueues();
            final TableToken viewToken = engine.verifyTableName("test_view");
            final LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = getDependencies();

            // The WAL apply job records each view event in the version the event carries, as a replica does: first
            // a definition an earlier release recorded, whose sub-queries read their tables as the reader, then the
            // one ALTER VIEW records once the primary runs this build, whose sub-queries read through the view.
            long seqTxn;
            try (ViewWalWriter writer = engine.getViewWalWriter(viewToken)) {
                seqTxn = writer.replaceViewDefinition("SELECT name FROM base_table", dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION_INITIAL);
            }
            drainWalAndViewQueues();
            assertAppliedDefinition(viewToken, "SELECT name FROM base_table", seqTxn, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION_INITIAL);
            assertFalse(engine.getViewGraph().getViewDefinition(viewToken).hasSubQueryReads());

            try (ViewWalWriter writer = engine.getViewWalWriter(viewToken)) {
                seqTxn = writer.replaceViewDefinition("SELECT id FROM base_table", dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
            }
            drainWalAndViewQueues();
            assertAppliedDefinition(viewToken, "SELECT id FROM base_table", seqTxn, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
            assertTrue(engine.getViewGraph().getViewDefinition(viewToken).hasSubQueryReads());
        });
    }

    @Test
    public void testViewDefinitionWithNoDependencies() throws Exception {
        assertMemoryLeak(() -> {
            execute("create view test_view as select 1 as x");

            TableToken viewToken = engine.verifyTableName("test_view");

            String viewSql = "select 42 as answer";
            LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = new LowerCaseCharSequenceObjHashMap<>();

            int walId;
            try (ViewWalWriter writer = engine.getViewWalWriter(viewToken)) {
                walId = writer.getWalId();
                long seqTxn = writer.replaceViewDefinition(viewSql, dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
                assertEquals(1, seqTxn);
            }

            // Read back the WAL to verify view with no dependencies using WalEventReader
            try (Path path = new Path();
                 WalEventReader walEventReader = new WalEventReader(configuration)) {
                path.of(configuration.getDbRoot())
                        .concat(viewToken)
                        .concat("wal").put(walId)
                        .slash().put(0); // segment 0

                WalEventCursor eventCursor = walEventReader.of(path, 0);
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.VIEW_DEFINITION, eventCursor.getType());

                WalEventCursor.ViewDefinitionInfo viewDefInfo = eventCursor.getViewDefinitionInfo();
                assertNotNull(viewDefInfo);
                assertEquals(viewSql, viewDefInfo.getViewSql());

                // Verify that dependencies map is empty for views with no table dependencies
                LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> readDependencies = viewDefInfo.getViewDependencies();
                assertNotNull(readDependencies);
                assertEquals(0, readDependencies.size());
            }
        });
    }

    @Test
    public void testViewWalWritersForDifferentViews() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base_table (id int, name string)");
            execute("create view view1 as select * from base_table");
            execute("create view view2 as select * from base_table");

            TableToken viewToken1 = engine.verifyTableName("view1");
            TableToken viewToken2 = engine.verifyTableName("view2");

            String viewSql1 = "select * from base_table where id > 10";
            String viewSql2 = "select * from base_table where id > 100";
            LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = getDependencies();

            int walId1, walId2;
            try (ViewWalWriter writer1 = engine.getViewWalWriter(viewToken1);
                 ViewWalWriter writer2 = engine.getViewWalWriter(viewToken2)) {

                walId1 = writer1.getWalId();
                walId2 = writer2.getWalId();

                long seqTxn1 = writer1.replaceViewDefinition(viewSql1, dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
                long seqTxn2 = writer2.replaceViewDefinition(viewSql2, dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);

                assertEquals(1, seqTxn1);
                assertEquals(1, seqTxn2);
            }

            // Read back WAL from view1's writer
            try (Path path = new Path();
                 WalEventReader walEventReader = new WalEventReader(configuration)) {
                path.of(configuration.getDbRoot())
                        .concat(viewToken1)
                        .concat("wal").put(walId1)
                        .slash().put(0); // segment 0

                WalEventCursor eventCursor = walEventReader.of(path, 0);
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.VIEW_DEFINITION, eventCursor.getType());

                WalEventCursor.ViewDefinitionInfo viewDefInfo = eventCursor.getViewDefinitionInfo();
                assertNotNull(viewDefInfo);
                assertEquals(viewSql1, viewDefInfo.getViewSql());

                LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> readDependencies = viewDefInfo.getViewDependencies();
                assertNotNull(readDependencies);
                assertEquals(1, readDependencies.size());
                assertTrue(readDependencies.contains("base_table"));

                LowerCaseCharSequenceHashSet readColumns = readDependencies.get("base_table");
                assertNotNull(readColumns);
                assertEquals(2, readColumns.size());
                assertTrue(readColumns.contains("id"));
                assertTrue(readColumns.contains("name"));
            }

            // Read back WAL from view2's writer
            try (Path path = new Path();
                 WalEventReader walEventReader = new WalEventReader(configuration)) {
                path.of(configuration.getDbRoot())
                        .concat(viewToken2)
                        .concat("wal").put(walId2)
                        .slash().put(0); // segment 0

                WalEventCursor eventCursor = walEventReader.of(path, 0);
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.VIEW_DEFINITION, eventCursor.getType());

                WalEventCursor.ViewDefinitionInfo viewDefInfo = eventCursor.getViewDefinitionInfo();
                assertNotNull(viewDefInfo);
                assertEquals(viewSql2, viewDefInfo.getViewSql());

                LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> readDependencies = viewDefInfo.getViewDependencies();
                assertNotNull(readDependencies);
                assertEquals(1, readDependencies.size());
                assertTrue(readDependencies.contains("base_table"));

                LowerCaseCharSequenceHashSet readColumns = readDependencies.get("base_table");
                assertNotNull(readColumns);
                assertEquals(2, readColumns.size());
                assertTrue(readColumns.contains("id"));
                assertTrue(readColumns.contains("name"));
            }
        });
    }

    // Asserts the definition the WAL apply job recorded for the view, in memory and in the definition file a restart
    // reads back.
    private static void assertAppliedDefinition(TableToken viewToken, String viewSql, long seqTxn, int formatVersion) {
        final ViewDefinition applied = engine.getViewGraph().getViewDefinition(viewToken);
        assertEquals(viewSql, applied.getViewSql());
        assertEquals(seqTxn, applied.getSeqTxn());
        assertEquals(formatVersion, applied.getFormatVersion());
        try (BlockFileReader reader = new BlockFileReader(configuration); Path path = new Path()) {
            path.of(configuration.getDbRoot());
            final ViewDefinition stored = new ViewDefinition();
            ViewDefinition.readFrom(stored, reader, path, path.size(), viewToken);
            assertEquals(viewSql, stored.getViewSql());
            assertEquals(seqTxn, stored.getSeqTxn());
            assertEquals(formatVersion, stored.getFormatVersion());
        }
    }

    private static void assertNotAViewRejection(Supplier<ViewWalWriter> acquire, String expectedMessage) {
        try (ViewWalWriter ignored = acquire.get()) {
            fail("expected non-view rejection: " + expectedMessage);
        } catch (CairoException e) {
            WalWriterTest.assertNonCriticalRejection(e, expectedMessage);
        }
    }

    private static @NotNull LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> getDependencies() {
        LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = new LowerCaseCharSequenceObjHashMap<>();
        LowerCaseCharSequenceHashSet columns = new LowerCaseCharSequenceHashSet();
        columns.add("id");
        columns.add("name");
        dependencies.put("base_table", columns);
        return dependencies;
    }

    private static boolean isCalledFrom(String methodName) {
        for (StackTraceElement frame : Thread.currentThread().getStackTrace()) {
            if (methodName.equals(frame.getMethodName())) {
                return true;
            }
        }
        return false;
    }

    private void assertCloseFailsAndReleasesWalLock(TableToken viewToken, String expectedError, Runnable armFault) {
        final WalLocker walLocker = engine.getWalLocker();
        final ViewWalWriter writer = new ViewWalWriter(
                configuration,
                viewToken,
                engine.getTableSequencerAPI(),
                DefaultWalDirectoryPolicy.INSTANCE,
                walLocker
        );
        final int walId = writer.getWalId();
        writer.replaceViewDefinition("select * from base_table where id > 1", getDependencies(), ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
        if (armFault != null) {
            armFault.run();
        }
        try {
            writer.close();
            fail("expected close to surface: " + expectedError);
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), expectedError);
        }
        walLocker.lockWriter(viewToken, walId, 0);
        walLocker.unlockWriter(viewToken, walId);
    }

    private void assertConstructorSyncFailure(
            String commitMode,
            LocalDurabilityPolicy durabilityPolicy,
            boolean expectFatal,
            boolean dropViewConcurrently
    ) throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, commitMode);
        final int mode = CommitMode.fromString(commitMode);
        final boolean expectMsync = mode == CommitMode.SYNC
                || (mode == CommitMode.ADAPTIVE && configuration.getAdaptiveCommitGroupWindowUs() == 0);
        final boolean expectDirFsync = !Os.isWindows() && mode != CommitMode.NOSYNC;
        final boolean expectParentDirFsync = !Os.isWindows() && CommitMode.isPowerLossDurable(mode);

        // 0 = msync in openNewSegment, 1 = fsyncAndClose on segment dir, 2 = fsyncSegmentDirEntries,
        // 3 = msync in getNextWalId (super WalWriterBase.<init>)
        for (int site = 0; site < 4; site++) {
            final boolean expectFault = switch (site) {
                case 0 -> expectMsync;
                case 1 -> expectDirFsync;
                case 2 -> expectParentDirFsync;
                case 3 -> mode != CommitMode.NOSYNC;
                default -> false;
            };
            if (site == 0 && !expectMsync && dropViewConcurrently) {
                continue;
            }
            if (site == 1 && !expectDirFsync) {
                continue;
            }
            if (site == 2 && !expectParentDirFsync) {
                continue;
            }
            if (site == 3 && !expectFault && dropViewConcurrently) {
                continue;
            }
            final int faultSite = site;
            final String suffix = commitMode + "_"
                    + (durabilityPolicy == LocalDurabilityPolicy.ALWAYS_ON ? "on" : "skip") + "_"
                    + configuration.getAdaptiveCommitGroupWindowUs() + "_"
                    + site + "_" + dropViewConcurrently;
            final String baseTableName = "base_" + suffix;
            final String viewName = "view_" + suffix;
            final AtomicBoolean armed = new AtomicBoolean();
            final AtomicInteger faultHits = new AtomicInteger();
            final AtomicInteger fsyncCalls = new AtomicInteger();
            final AtomicBoolean doDrop = new AtomicBoolean(dropViewConcurrently);
            final AtomicReference<Thread> dropperThread = new AtomicReference<>();
            final AtomicReference<Throwable> dropperError = new AtomicReference<>();
            final FilesFacade ff = new TestFilesFacadeImpl() {
                @Override
                public void fsyncAndClose(long fd) {
                    if (armed.get() && (faultSite == 1 || faultSite == 2) && isCalledFrom("openNewSegment")) {
                        final int hit = fsyncCalls.incrementAndGet();
                        if ((faultSite == 1 && hit == 1) || (faultSite == 2 && hit == 2)) {
                            armed.set(false);
                            faultHits.incrementAndGet();
                            super.close(fd);
                            if (doDrop.compareAndSet(true, false)) {
                                dropViewBeforePoison();
                            }
                            throw CairoException.dataSyncFailure(this, 5, "fsyncAndClose", "injected ctor fsync EIO");
                        }
                    }
                    super.fsyncAndClose(fd);
                }

                @Override
                public void msync(long addr, long len, boolean async) {
                    if (armed.get()) {
                        final boolean match = (faultSite == 0 && isCalledFrom("openNewSegment"))
                                || (faultSite == 3 && isCalledFrom("getNextWalId"));
                        if (match) {
                            armed.set(false);
                            faultHits.incrementAndGet();
                            if (doDrop.compareAndSet(true, false)) {
                                dropViewBeforePoison();
                            }
                            throw CairoException.dataSyncFailure(this, 5, "msync", "injected ctor msync EIO");
                        }
                    }
                    super.msync(addr, len, async);
                }

                private void dropViewBeforePoison() {
                    final TableToken token = engine.verifyTableName(viewName);
                    if (faultSite == 3) {
                        // getNextWalId holds the sequencer read lock on this thread, so drop on a second thread:
                        // notifyDropped runs before tableSequencerAPI.dropTable blocks on the sequencer write lock.
                        final CountDownLatch started = new CountDownLatch(1);
                        final Thread t = new Thread(() -> {
                            started.countDown();
                            try (Path dropPath = new Path()) {
                                engine.dropTableOrViewOrMatView(dropPath, token);
                            } catch (Throwable th) {
                                dropperError.set(th);
                            }
                        }, "view-dropper");
                        dropperThread.set(t);
                        t.start();
                        try {
                            assertTrue(started.await(5, TimeUnit.SECONDS));
                            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                            while (!engine.isTableDropped(token) && System.nanoTime() < deadline) {
                                Thread.yield();
                            }
                            assertTrue("concurrent drop must mark view dropped before EIO", engine.isTableDropped(token));
                        } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                            throw new RuntimeException(ie);
                        }
                    } else {
                        try (Path dropPath = new Path()) {
                            engine.dropTableOrViewOrMatView(dropPath, token);
                        }
                    }
                }
            };

            assertMemoryLeak(ff, () -> {
                engine.setLocalDurabilityPolicy(durabilityPolicy);
                try {
                    execute("create table " + baseTableName + " (id int, name string)");
                    execute("create view " + viewName + " as select * from " + baseTableName);
                    final TableToken viewToken = engine.verifyTableName(viewName);

                    armed.set(true);
                    try (ViewWalWriter writer = engine.getViewWalWriter(viewToken)) {
                        assertFalse("expected fault at site=" + faultSite + " mode=" + commitMode, expectFault);
                        assertNotNull(writer);
                    } catch (CairoError e) {
                        assertTrue("unexpected CairoError in mode=" + commitMode + " policy=" + durabilityPolicy, expectFatal);
                        assertTrue(CairoException.isDataSyncFailure(e));
                        assertTrue(engine.isDurabilityFailed());
                    } catch (CairoException e) {
                        assertFalse("expected CairoError, got CairoException in mode=" + commitMode + ": " + e, expectFatal);
                        assertFalse(engine.isDurabilityFailed());
                    } finally {
                        armed.set(false);
                        final Thread t = dropperThread.get();
                        if (t != null) {
                            t.join(10_000);
                            assertFalse("concurrent dropper thread must finish", t.isAlive());
                        }
                        if (dropperError.get() != null) {
                            fail("concurrent dropper threw: " + dropperError.get());
                        }
                        engine.resetDurabilityFailure();
                    }
                    assertEquals(expectFault ? 1 : 0, faultHits.get());

                    // Positive control after reset (when view was not dropped): writer acquires and commits cleanly.
                    if (!dropViewConcurrently) {
                        try (ViewWalWriter writer = engine.getViewWalWriter(viewToken)) {
                            assertTrue(writer.replaceViewDefinition(
                                    "select id from " + baseTableName,
                                    getDependencies(),
                                    ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION
                            ) >= 1);
                        }
                    }
                } finally {
                    engine.setLocalDurabilityPolicy(LocalDurabilityPolicy.ALWAYS_ON);
                    engine.resetDurabilityFailure();
                }
            });
        }
    }

    private void assertReplaceAndRollSyncFailure(
            String commitMode,
            LocalDurabilityPolicy durabilityPolicy,
            boolean expectFatal
    ) throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, commitMode);
        final int mode = CommitMode.fromString(commitMode);
        final boolean expectMsync = mode == CommitMode.SYNC
                || (mode == CommitMode.ADAPTIVE && configuration.getAdaptiveCommitGroupWindowUs() == 0);
        final boolean expectDirFsync = !Os.isWindows() && mode != CommitMode.NOSYNC;
        final boolean expectBarrierFsync = mode == CommitMode.ADAPTIVE;

        // 0 = replaceViewDefinition syncIfRequired msync (or barrierFsync in adaptive W>0),
        // 1 = rollSegment msync, 2 = rollSegment fsyncAndClose,
        // 3 = replaceViewDefinition triggering automatic rollSegment rollover (msync/fsyncAndClose)
        for (int site = 0; site < 4; site++) {
            final boolean expectFault = switch (site) {
                case 0 -> expectMsync || expectBarrierFsync;
                case 1 -> expectMsync;
                case 2 -> expectDirFsync;
                case 3 -> expectMsync || expectDirFsync;
                default -> false;
            };
            if (site == 2 && !expectDirFsync) {
                continue;
            }
            final int faultSite = site;
            final String suffix = commitMode + "_" + (durabilityPolicy == LocalDurabilityPolicy.ALWAYS_ON ? "on" : "skip") + "_" + site;
            final String baseTableName = "rbase_" + suffix;
            final String viewName = "rview_" + suffix;
            final AtomicBoolean armed = new AtomicBoolean();
            final AtomicInteger faultHits = new AtomicInteger();
            final AtomicBoolean trackTruncate = new AtomicBoolean();
            final AtomicInteger truncateCalls = new AtomicInteger();
            final FilesFacade ff = new TestFilesFacadeImpl() {
                @Override
                public void barrierFsync(long fd) {
                    if (armed.get() && faultSite == 0 && isCalledFrom("replaceViewDefinition")) {
                        armed.set(false);
                        faultHits.incrementAndGet();
                        trackTruncate.set(true);
                        throw CairoException.dataSyncFailure(this, 5, "fdatasync", "injected replace barrierFsync EIO");
                    }
                    super.barrierFsync(fd);
                }

                @Override
                public void fsyncAndClose(long fd) {
                    if (armed.get() && ((faultSite == 2 && isCalledFrom("rollSegment"))
                            || (faultSite == 3 && isCalledFrom("rollSegment") && isCalledFrom("replaceViewDefinition")))) {
                        armed.set(false);
                        faultHits.incrementAndGet();
                        trackTruncate.set(true);
                        super.close(fd);
                        throw CairoException.dataSyncFailure(this, 5, "fsyncAndClose", "injected rollSegment fsync EIO");
                    }
                    super.fsyncAndClose(fd);
                }

                @Override
                public void msync(long addr, long len, boolean async) {
                    if (armed.get()) {
                        final boolean match = switch (faultSite) {
                            case 0 -> isCalledFrom("syncIfRequired") && !isCalledFrom("openNewSegment");
                            case 1 -> isCalledFrom("rollSegment");
                            case 3 -> isCalledFrom("rollSegment") && isCalledFrom("replaceViewDefinition");
                            default -> false;
                        };
                        if (match) {
                            armed.set(false);
                            faultHits.incrementAndGet();
                            trackTruncate.set(true);
                            throw CairoException.dataSyncFailure(this, 5, "msync", "injected replace/roll msync EIO");
                        }
                    }
                    super.msync(addr, len, async);
                }

                @Override
                public boolean truncate(long fd, long size) {
                    if (trackTruncate.get()) {
                        truncateCalls.incrementAndGet();
                    }
                    return super.truncate(fd, size);
                }
            };

            if (faultSite == 3) {
                setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_SIZE, 1024);
            } else {
                setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_SIZE, 0);
            }
            try {
                assertMemoryLeak(ff, () -> {
                    engine.setLocalDurabilityPolicy(durabilityPolicy);
                    try {
                        execute("create table " + baseTableName + " (id int, name string)");
                        execute("create view " + viewName + " as select * from " + baseTableName);
                        final TableToken viewToken = engine.verifyTableName(viewName);

                        ViewWalWriter captured = null;
                        try (ViewWalWriter writer = engine.getViewWalWriter(viewToken)) {
                            captured = writer;
                            if (faultSite == 3) {
                                // Exceed 1024-byte rollover threshold so the next replaceViewDefinition calls rollSegment().
                                final StringBuilder largeSql = new StringBuilder("select id from ").append(baseTableName).append(" where id in (");
                                for (int i = 0; i < 400; i++) {
                                    if (i > 0) {
                                        largeSql.append(", ");
                                    }
                                    largeSql.append(i);
                                }
                                largeSql.append(')');
                                writer.replaceViewDefinition(
                                        largeSql.toString(),
                                        getDependencies(),
                                        ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION
                                );
                            }
                            armed.set(true);
                            if (faultSite == 1 || faultSite == 2) {
                                writer.rollSegment();
                            } else {
                                writer.replaceViewDefinition(
                                        "select id from " + baseTableName + " where id > 200",
                                        getDependencies(),
                                        ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION
                                );
                            }
                            assertFalse("expected fault at site=" + faultSite + " mode=" + commitMode, expectFault);
                        } catch (CairoError e) {
                            assertTrue("unexpected CairoError in mode=" + commitMode + " policy=" + durabilityPolicy, expectFatal);
                            assertTrue(CairoException.isDataSyncFailure(e));
                            assertTrue(engine.isDurabilityFailed());
                            assertNotNull(captured);
                            assertTrue("writer must be distressed after fatal failure", captured.isDistressed());
                        } catch (CairoException e) {
                            assertFalse("expected CairoError, got CairoException in mode=" + commitMode + ": " + e, expectFatal);
                            assertFalse(engine.isDurabilityFailed());
                            assertNotNull(captured);
                            assertTrue("writer must be distressed after failure", captured.isDistressed());
                        } finally {
                            armed.set(false);
                            trackTruncate.set(false);
                            engine.resetDurabilityFailure();
                        }

                        assertEquals(expectFault ? 1 : 0, faultHits.get());
                        assertEquals("distressed writer close must not truncate", 0, truncateCalls.get());

                        // Positive control: a fresh writer works after recovery/reset.
                        try (ViewWalWriter writer = engine.getViewWalWriter(viewToken)) {
                            assertTrue(writer.replaceViewDefinition(
                                    "select name from " + baseTableName,
                                    getDependencies(),
                                    ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION
                            ) >= 1);
                        }
                    } finally {
                        engine.setLocalDurabilityPolicy(LocalDurabilityPolicy.ALWAYS_ON);
                        engine.resetDurabilityFailure();
                    }
                });
            } finally {
                setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_SIZE, 0);
            }
        }
    }
}
