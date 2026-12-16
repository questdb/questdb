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

package io.questdb.test.cairo;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.DefaultDdlListener;
import io.questdb.cairo.EntryUnavailableException;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableReaderMetadata;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TxReader;
import io.questdb.cairo.pool.PoolListener;
import io.questdb.cairo.sql.OperationFuture;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.ops.CreateTableOperationFuture;
import io.questdb.griffin.engine.ops.Operation;
import io.questdb.log.Log;
import io.questdb.std.Chars;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assume;
import org.junit.Test;

import java.io.File;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Lock;

import static org.junit.Assert.*;

@SuppressWarnings("SameParameterValue")
public class CreateTableTest extends AbstractCairoTest {
    // the CREATE statements of table t that make a non-WAL table
    private static final String[] CREATES_OF_T = {
            "CREATE TABLE t (x INT)",
            "CREATE TABLE IF NOT EXISTS t (x INT)",
            "CREATE TABLE t AS (SELECT x::INT x FROM long_sequence(3))",
            "CREATE TABLE IF NOT EXISTS t AS (SELECT x::INT x FROM long_sequence(3))"
    };

    @Override
    public void setUp() {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.CAIRO_DEFAULT_SYMBOL_INDEX_TYPE, TestUtils.randomSymbolIndexTypeName(rnd));
        super.setUp();
    }

    @Test
    public void testAlterTableAddColumnWithPostingIndex() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("ALTER TABLE tab ADD COLUMN s SYMBOL INDEX TYPE POSTING");
            try (TableReader r = engine.getReader("tab")) {
                TableReaderMetadata metadata = r.getMetadata();
                int colIndex = metadata.getColumnIndex("s");
                assertTrue(metadata.isColumnIndexed(colIndex));
                assertEquals(IndexType.POSTING, metadata.getColumnIndexType(colIndex));
            }
        });
    }

    @Test
    public void testAlterTableAddIndexPostingCapacityFails() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertException(
                    "ALTER TABLE tab ALTER COLUMN s ADD INDEX TYPE POSTING CAPACITY 256",
                    54,
                    "CAPACITY is only supported for BITMAP index type"
            );
        });
    }

    @Test
    public void testAlterTableAddIndexPostingDelta() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("ALTER TABLE tab ALTER COLUMN s ADD INDEX TYPE POSTING DELTA");
            try (TableReader r = engine.getReader("tab")) {
                int colIndex = r.getMetadata().getColumnIndex("s");
                assertEquals(IndexType.POSTING_DELTA, r.getMetadata().getColumnIndexType(colIndex));
            }
        });
    }

    @Test
    public void testAlterTableAddIndexUnknownTypeFails() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertException(
                    "ALTER TABLE tab ALTER COLUMN s ADD INDEX TYPE FOOBAR",
                    46,
                    "unknown index type"
            );
        });
    }

    @Test
    public void testAlterTableAddPostingIndex() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("ALTER TABLE tab ALTER COLUMN s ADD INDEX TYPE POSTING");
            try (TableReader r = engine.getReader("tab")) {
                TableReaderMetadata metadata = r.getMetadata();
                int colIndex = metadata.getColumnIndex("s");
                assertTrue(metadata.isColumnIndexed(colIndex));
                assertEquals(IndexType.POSTING, metadata.getColumnIndexType(colIndex));
            }
        });
    }

    @Test
    public void testCreateCleanupFailureDoesNotMaskOriginalError() throws Exception {
        final String tableName = "x_cleanup_fail";
        final AtomicBoolean failNextMetaOpen = new AtomicBoolean(false);
        final AtomicBoolean failNextUnlinkOrRemove = new AtomicBoolean(false);

        ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (failNextMetaOpen.get()
                        && Utf8s.containsAscii(name, tableName)
                        && Utf8s.endsWithAscii(name, TableUtils.META_FILE_NAME)) {
                    failNextMetaOpen.set(false);
                    return -1;
                }
                return super.openRO(name);
            }

            @Override
            public boolean unlinkOrRemove(Path path, Log LOG) {
                if (failNextUnlinkOrRemove.get() && Utf8s.containsAscii(path, tableName)) {
                    failNextUnlinkOrRemove.set(false);
                    return false;
                }
                return super.unlinkOrRemove(path, LOG);
            }
        };

        assertMemoryLeak(ff, () -> {
            failNextMetaOpen.set(true);
            failNextUnlinkOrRemove.set(true);
            try {
                execute("CREATE TABLE " + tableName +
                        " (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                fail("expected CREATE to fail on injected _meta openRO failure");
            } catch (CairoException | SqlException e) {
                // The original openRO error must propagate even when the best-effort
                // cleanup also fails. The cleanup error is logged and swallowed.
                TestUtils.assertContains(e.getFlyweightMessage(), "could not open");
            }
        });
    }

    @Test
    public void testCreateInVolumeCleansUpOnRegisterNameHydrateFailure() throws Exception {
        Assume.assumeFalse(Os.isWindows());
        final String tableName = "x_orphan_vol";
        final AtomicBoolean failNextMetaOpen = new AtomicBoolean(false);

        ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (failNextMetaOpen.get()
                        && Utf8s.containsAscii(name, tableName)
                        && Utf8s.endsWithAscii(name, TableUtils.META_FILE_NAME)) {
                    failNextMetaOpen.set(false);
                    return -1;
                }
                return super.openRO(name);
            }
        };

        assertMemoryLeak(ff, () -> {
            final File volume = temp.newFolder("volume_orphan");
            final String volumeAlias = "orphan_vol";
            final String volumePath = volume.getAbsolutePath();
            try (Path p = new Path()) {
                configuration.getVolumeDefinitions().of(volumeAlias + "->" + volumePath, p, root);
            }
            try {
                failNextMetaOpen.set(true);
                try {
                    execute("CREATE TABLE " + tableName +
                            " (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL IN VOLUME '" + volumeAlias + "'");
                    fail("expected CREATE to fail on injected _meta openRO failure");
                } catch (CairoException | SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "could not open");
                }

                execute("CREATE TABLE " + tableName +
                        " (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL IN VOLUME '" + volumeAlias + "'");
            } finally {
                configuration.getVolumeDefinitions().clear();
            }
        });
    }

    @Test
    public void testCreateInVolumeReadLinkFailureDoesNotMaskOriginalError() throws Exception {
        Assume.assumeFalse(Os.isWindows());
        final String tableName = "x_orphan_readlink";
        final AtomicBoolean failNextMetaOpen = new AtomicBoolean(false);
        final AtomicBoolean failNextReadLink = new AtomicBoolean(false);

        ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (failNextMetaOpen.get()
                        && Utf8s.containsAscii(name, tableName)
                        && Utf8s.endsWithAscii(name, TableUtils.META_FILE_NAME)) {
                    failNextMetaOpen.set(false);
                    return -1;
                }
                return super.openRO(name);
            }

            @Override
            public boolean readLink(Path softLink, Path readTo) {
                if (failNextReadLink.get() && Utf8s.containsAscii(softLink, tableName)) {
                    failNextReadLink.set(false);
                    return false;
                }
                return super.readLink(softLink, readTo);
            }
        };

        assertMemoryLeak(ff, () -> {
            final File volume = temp.newFolder("volume_readlink");
            final String volumeAlias = "vol_readlink";
            try (Path p = new Path()) {
                configuration.getVolumeDefinitions().of(volumeAlias + "->" + volume.getAbsolutePath(), p, root);
            }
            try {
                failNextMetaOpen.set(true);
                failNextReadLink.set(true);
                try {
                    execute("CREATE TABLE " + tableName +
                            " (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL IN VOLUME '" + volumeAlias + "'");
                    fail("expected CREATE to fail on injected _meta openRO failure");
                } catch (CairoException | SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "could not open");
                }
            } finally {
                configuration.getVolumeDefinitions().clear();
            }
        });
    }

    @Test
    public void testCreateInVolumeTargetUnlinkFailureDoesNotMaskOriginalError() throws Exception {
        Assume.assumeFalse(Os.isWindows());
        final String tableName = "x_orphan_volunlink";
        final String volumeFolder = "volume_target_unlink";
        final AtomicBoolean failNextMetaOpen = new AtomicBoolean(false);
        final AtomicBoolean failNextVolumeUnlink = new AtomicBoolean(false);

        ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (failNextMetaOpen.get()
                        && Utf8s.containsAscii(name, tableName)
                        && Utf8s.endsWithAscii(name, TableUtils.META_FILE_NAME)) {
                    failNextMetaOpen.set(false);
                    return -1;
                }
                return super.openRO(name);
            }

            @Override
            public boolean unlinkOrRemove(Path path, Log LOG) {
                // Match only the volume-side call: the dbRoot arm never contains the
                // volume folder name, so the dbRoot unlink is left to succeed.
                if (failNextVolumeUnlink.get()
                        && Utf8s.containsAscii(path, volumeFolder)
                        && Utf8s.containsAscii(path, tableName)) {
                    failNextVolumeUnlink.set(false);
                    return false;
                }
                return super.unlinkOrRemove(path, LOG);
            }
        };

        assertMemoryLeak(ff, () -> {
            final File volume = temp.newFolder(volumeFolder);
            final String volumeAlias = "vol_target_unlink";
            try (Path p = new Path()) {
                configuration.getVolumeDefinitions().of(volumeAlias + "->" + volume.getAbsolutePath(), p, root);
            }
            try {
                failNextMetaOpen.set(true);
                failNextVolumeUnlink.set(true);
                try {
                    execute("CREATE TABLE " + tableName +
                            " (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL IN VOLUME '" + volumeAlias + "'");
                    fail("expected CREATE to fail on injected _meta openRO failure");
                } catch (CairoException | SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "could not open");
                }
            } finally {
                configuration.getVolumeDefinitions().clear();
            }
        });
    }

    @Test
    public void testCreateNaNColumn() throws Exception {
        assertException(
                "create table a as (select NaN x)",
                0,
                "cannot create NULL-type column, please use type cast, e.g. x::type"
        );
    }

    @Test
    public void testCreateNonWalLeavesOrphanDirWhenRegisterNameHydrateFails() throws Exception {
        final String tableName = "x_orphan";
        final AtomicBoolean failNextMetaOpen = new AtomicBoolean(false);

        ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (failNextMetaOpen.get()
                        && Utf8s.containsAscii(name, tableName)
                        && Utf8s.endsWithAscii(name, TableUtils.META_FILE_NAME)) {
                    failNextMetaOpen.set(false);
                    return -1;
                }
                return super.openRO(name);
            }
        };

        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE " + tableName +
                    " (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("DROP TABLE " + tableName);

            // Fail the openRO(_meta) performed by
            // TableNameRegistryRW.registerName -> MetadataCache.hydrateTableStartup,
            // which runs after createTableOrViewOrMatViewUnsafe has already written
            // the directory and _meta to disk.
            failNextMetaOpen.set(true);
            try {
                execute("CREATE TABLE " + tableName +
                        " (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                fail("expected CREATE to fail on injected _meta openRO failure");
            } catch (CairoException | SqlException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "could not open");
            }

            // Once the engine rolls back the on-disk state on registerName failure,
            // retrying CREATE under the same name must succeed. Today it fails
            // with "name is reserved" from CairoEngine.createTableOrViewOrMatViewUnsafe.
            execute("CREATE TABLE " + tableName +
                    " (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        });
    }

    @Test
    public void testCreateNullColumn() throws Exception {
        assertException(
                "create table a as (select null x)",
                0,
                "cannot create NULL-type column, please use type cast, e.g. x::type"
        );
    }

    @Test
    public void testCreateTableAfterDropBusyWhenPoolsStayHeld() throws Exception {
        // the CREATE waits for the pools of the dropped table's directory until the spin lock timeout
        // has passed, then fails as busy, not as a table that exists, and leaves the name free
        assertMemoryLeak(() -> {
            final long createThread = Thread.currentThread().threadId();
            final TableToken droppedToken = createAndDropNonWalTable();
            final CountDownLatch release = new CountDownLatch(1);
            final AtomicReference<Throwable> holderError = new AtomicReference<>();
            final Thread holder = startPoolsHolder(droppedToken, release, holderError);
            final AtomicInteger busyCount = new AtomicInteger();
            engine.setPoolListener((factoryType, thread, tableToken, event, segment, position) -> {
                if (event == PoolListener.EV_LOCK_BUSY && thread == createThread && Chars.equals(tableToken.getTableName(), "t")
                        && busyCount.incrementAndGet() == 2) {
                    setEngineMillis(spinLockTimeout + 1);
                }
            });
            try {
                for (String create : CREATES_OF_T) {
                    busyCount.set(0);
                    setEngineMillis(0);
                    assertExceptionNoLeakCheck(create, create.indexOf(" t ") + 1, "table busy [reason=busyTableReaderMetaPool]");
                    assertEquals(create, 2, busyCount.get());
                    assertNull(engine.getTableTokenIfExists("t"));
                }
            } finally {
                engine.setPoolListener(null);
                setEngineMillis(-1);
                release.countDown();
                holder.join();
            }
            assertNull(holderError.get());
            execute("CREATE TABLE t (x INT)");
            assertQuery("SELECT count() FROM t")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            0
                            """);
        });
    }

    @Test
    public void testCreateTableAfterDropBusyWhileRoleSwitchWaits() throws Exception {
        // pg-wire and HTTP run DDL under the role-switch read lock. A CREATE that waits there for the pools of a dropped
        // table's directory fails as busy as soon as a role switch, such as a demote, waits for the write lock: the
        // switch, and every fenced commit queued behind it, would otherwise wait for the pools too. The engine's clock
        // stands still, so the CREATE's own timeout never ends the wait.
        assertMemoryLeak(() -> {
            final long createThread = Thread.currentThread().threadId();
            final TableToken droppedToken = createAndDropNonWalTable();
            final CountDownLatch release = new CountDownLatch(1);
            final AtomicReference<Throwable> holderError = new AtomicReference<>();
            final Thread holder = startPoolsHolder(droppedToken, release, holderError);
            final CountDownLatch isWaiting = new CountDownLatch(1);
            final AtomicBoolean isSwitched = new AtomicBoolean();
            final AtomicReference<Throwable> switchError = new AtomicReference<>();
            final Thread roleSwitch = new Thread(() -> {
                try {
                    assertTrue(isWaiting.await(30, TimeUnit.SECONDS));
                    final Lock writeLock = engine.getRoleSwitchWriteLock();
                    if (writeLock.tryLock(30, TimeUnit.SECONDS)) {
                        isSwitched.set(true);
                        writeLock.unlock();
                    }
                } catch (Throwable th) {
                    switchError.set(th);
                } finally {
                    // ends a CREATE that kept waiting past the role switch
                    release.countDown();
                }
            }, "role-switch");
            roleSwitch.start();
            engine.setPoolListener((factoryType, thread, tableToken, event, segment, position) -> {
                if (event == PoolListener.EV_LOCK_BUSY && thread == createThread && Chars.equals(tableToken.getTableName(), "t")) {
                    isWaiting.countDown();
                }
            });
            setEngineMillis(0);
            final Lock readLock = engine.getRoleSwitchReadLock();
            readLock.lock();
            try {
                assertExceptionNoLeakCheck("CREATE TABLE t (x INT)", 13, "table busy [reason=busyTableReaderMetaPool]");
            } finally {
                readLock.unlock();
                engine.setPoolListener(null);
                setEngineMillis(-1);
                isWaiting.countDown();
                roleSwitch.join();
                holder.join();
            }
            assertNull(holderError.get());
            assertNull(switchError.get());
            assertTrue("the role switch did not get the write lock", isSwitched.get());
            assertNull(engine.getTableTokenIfExists("t"));
            execute("CREATE TABLE t (x INT)");
            assertQuery("SELECT count() FROM t")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            0
                            """);
        });
    }

    @Test
    public void testCreateTableAfterDropKeepsNameFromRacingCreate() throws Exception {
        // A CTAS IF NOT EXISTS of the name of a dropped non-WAL table waits for the pools of the table's directory,
        // while another session creates a WAL table of the name, whose directory is its own. The CTAS keeps the name
        // through its wait: each CREATE of the other session fails, and the CTAS makes its own table, rather than
        // copy its rows into the other session's table, or drop that table when the copy fails.
        assertMemoryLeak(() -> {
            final long createThread = Thread.currentThread().threadId();
            execute("CREATE TABLE src AS (SELECT x::INT x, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(3)) TIMESTAMP(ts)");
            // the racing CREATE, the racing INSERT or null, the SELECT of the CTAS
            final String[][] races = {
                    {"CREATE TABLE t (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", null, "SELECT x, ts FROM src"},
                    {"CREATE TABLE t (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", "INSERT INTO t VALUES (999, 0)", "SELECT x, ts FROM src"},
                    {"CREATE TABLE t (s STRING, d DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", "INSERT INTO t VALUES ('keep', 1.5, 0)", "SELECT x, ts FROM src"},
                    {"CREATE TABLE t (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", "INSERT INTO t VALUES (999, 0)", "SELECT x, NULL::TIMESTAMP ts FROM src"}
            };
            for (String[] race : races) {
                final String ctas = "CREATE TABLE IF NOT EXISTS t AS (" + race[2] + ") TIMESTAMP(ts)";
                final TableToken droppedToken = createAndDropNonWalTable();
                final CountDownLatch release = new CountDownLatch(1);
                final AtomicReference<Throwable> holderError = new AtomicReference<>();
                final Thread holder = startPoolsHolder(droppedToken, release, holderError);
                final AtomicBoolean isRacerStopped = new AtomicBoolean();
                final AtomicBoolean isRacerCreated = new AtomicBoolean();
                final AtomicInteger racerFailures = new AtomicInteger();
                final AtomicReference<Throwable> racerError = new AtomicReference<>();
                final Thread racer = new Thread(() -> {
                    try (SqlExecutionContext racerContext = TestUtils.createSqlExecutionCtx(engine)) {
                        while (!isRacerStopped.get()) {
                            try {
                                execute(race[0], racerContext);
                            } catch (SqlException e) {
                                TestUtils.assertEquals("table already exists", e.getFlyweightMessage());
                                racerFailures.incrementAndGet();
                                continue;
                            }
                            isRacerCreated.set(true);
                            if (race[1] != null) {
                                execute(race[1], racerContext);
                            }
                            break;
                        }
                    } catch (Throwable th) {
                        racerError.set(th);
                    } finally {
                        Path.clearThreadLocals();
                    }
                }, "racing-create");
                final AtomicInteger busyCount = new AtomicInteger();
                engine.setPoolListener((factoryType, thread, tableToken, event, segment, position) -> {
                    if (event == PoolListener.EV_LOCK_BUSY && thread == createThread && Chars.equals(tableToken.getTableName(), "t")) {
                        if (busyCount.incrementAndGet() == 1) {
                            racer.start();
                        } else if (isRacerCreated.get() || racerFailures.get() >= 3) {
                            // the racer is done before the CTAS can lock the pools
                            isRacerStopped.set(true);
                            try {
                                racer.join();
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                            }
                            release.countDown();
                        }
                    }
                });
                setEngineMillis(0);
                Throwable ctasError = null;
                try {
                    execute(ctas);
                } catch (Throwable th) {
                    ctasError = th;
                } finally {
                    engine.setPoolListener(null);
                    setEngineMillis(-1);
                    isRacerStopped.set(true);
                    release.countDown();
                    holder.join();
                    racer.join();
                }
                assertNull(holderError.get());
                assertNull(racerError.get());
                assertFalse(ctas, isRacerCreated.get());
                assertTrue(ctas, racerFailures.get() > 0);
                if (race[2].contains("NULL")) {
                    assertTrue(ctas + ": " + ctasError, ctasError instanceof CairoException);
                    TestUtils.assertContains(((CairoException) ctasError).getFlyweightMessage(), "designated timestamp column cannot be NULL");
                    assertNull(engine.getTableTokenIfExists("t"));
                } else {
                    assertNull(ctas + ": " + ctasError, ctasError);
                    assertFalse(engine.verifyTableName("t").isWal());
                    assertQuery("SELECT * FROM t")
                            .noLeakCheck()
                            .expectSize()
                            .timestamp("ts")
                            .returns("""
                                    x\tts
                                    1\t1970-01-01T00:00:01.000000Z
                                    2\t1970-01-01T00:00:02.000000Z
                                    3\t1970-01-01T00:00:03.000000Z
                                    """);
                    execute("DROP TABLE t");
                }
            }
        });
    }

    @Test
    public void testCreateTableAfterDropKeepsNameWhileWaiting() throws Exception {
        // A CREATE that waits for the pools of a dropped table's directory keeps the name reserved. Were the name
        // free between attempts, another session could make its own table of that name in the meantime, and a
        // CREATE TABLE IF NOT EXISTS ... AS SELECT would then copy its rows into that session's table.
        assertMemoryLeak(() -> {
            final long createThread = Thread.currentThread().threadId();
            for (String create : CREATES_OF_T) {
                final TableToken droppedToken = createAndDropNonWalTable();
                final CountDownLatch release = new CountDownLatch(1);
                final AtomicReference<Throwable> holderError = new AtomicReference<>();
                final Thread holder = startPoolsHolder(droppedToken, release, holderError);
                final CountDownLatch isWaiting = new CountDownLatch(1);
                final AtomicBoolean isCreateDone = new AtomicBoolean();
                final AtomicInteger racerReservations = new AtomicInteger();
                final AtomicReference<Throwable> racerError = new AtomicReference<>();
                final Thread racer = new Thread(() -> {
                    try {
                        assertTrue(isWaiting.await(30, TimeUnit.SECONDS));
                        while (!isCreateDone.get()) {
                            final TableToken token = engine.lockTableName("t", Integer.MAX_VALUE, false, false, false);
                            if (token != null) {
                                racerReservations.incrementAndGet();
                                engine.unlockTableName(token);
                            }
                            Os.pause();
                        }
                    } catch (Throwable th) {
                        racerError.set(th);
                    }
                }, "name-racer");
                racer.start();
                final AtomicInteger busyCount = new AtomicInteger();
                engine.setPoolListener((factoryType, thread, tableToken, event, segment, position) -> {
                    if (event == PoolListener.EV_LOCK_BUSY && thread == createThread && Chars.equals(tableToken.getTableName(), "t")) {
                        switch (busyCount.incrementAndGet()) {
                            case 1 -> isWaiting.countDown();
                            // the CREATE has slept 1 + 2 + 4 + 8 + 16 ms between its attempts, and its next attempt
                            // finds the pools free
                            case 6 -> {
                                release.countDown();
                                TestUtils.unchecked(() -> holder.join());
                            }
                        }
                    }
                });
                // the clock stands still, so the spin lock timeout cannot end the wait before the pools are free
                setEngineMillis(0);
                try {
                    execute(create);
                } finally {
                    isCreateDone.set(true);
                    engine.setPoolListener(null);
                    setEngineMillis(-1);
                    isWaiting.countDown();
                    release.countDown();
                    holder.join();
                    racer.join();
                }
                assertNull(holderError.get());
                assertNull(racerError.get());
                assertEquals(create, 0, racerReservations.get());
                assertQuery("SELECT count() FROM t")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n" + (create.contains("long_sequence(3)") ? 3 : 0) + "\n");
                execute("DROP TABLE t");
            }
        });
    }

    @Test
    public void testCreateTableAfterDropWaitsForPoolsOfDroppedTable() throws Exception {
        // A borrow that resolved a non-WAL table before its DROP can take a pool slot of the table's
        // directory after the DROP let go of the pools, and keeps it until opening the table fails.
        // A CREATE of the same name makes its table in that directory, so it waits for the borrow,
        // up to and including the moment the spin lock timeout ends.
        assertMemoryLeak(() -> {
            final long createThread = Thread.currentThread().threadId();
            for (String create : CREATES_OF_T) {
                final TableToken droppedToken = createAndDropNonWalTable();
                final CountDownLatch release = new CountDownLatch(1);
                final AtomicReference<Throwable> holderError = new AtomicReference<>();
                final Thread holder = startPoolsHolder(droppedToken, release, holderError);
                final AtomicInteger busyCount = new AtomicInteger();
                engine.setPoolListener((factoryType, thread, tableToken, event, segment, position) -> {
                    if (event == PoolListener.EV_LOCK_BUSY && thread == createThread && Chars.equals(tableToken.getTableName(), "t")) {
                        switch (busyCount.incrementAndGet()) {
                            case 2 -> setEngineMillis(spinLockTimeout);
                            case 3 -> {
                                // The CREATE holds no pool here: a busy attempt fails at the table metadata pool,
                                // which it locks first. Its next attempt, 4 ms on, finds the pools free.
                                release.countDown();
                                TestUtils.unchecked(() -> holder.join());
                            }
                        }
                    }
                });
                setEngineMillis(0);
                try {
                    execute(create);
                } finally {
                    engine.setPoolListener(null);
                    setEngineMillis(-1);
                    release.countDown();
                    holder.join();
                }
                assertNull(holderError.get());
                assertEquals(create, 3, busyCount.get());
                assertQuery("SELECT count() FROM t")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n" + (create.contains("long_sequence(3)") ? 3 : 0) + "\n");
                execute("DROP TABLE t");
            }
        });
    }

    @Test
    public void testCreateTableArrayWithMismatchedBrackets() throws Exception {
        assertMemoryLeak(() -> {
            assertException("create table x (arr double[);", 26, "syntax error at column type definition, expected array type: 'DOUBLE[]...', but found: 'double[)'");
            assertException("create table x (arr double[][);", 28, "syntax error at column type definition, expected array type: 'DOUBLE[][]...', but found: 'double[][)'");
            assertException("create table x (arr double]);", 16, "arr has an unmatched `]` - were you trying to define an array?");
            assertException("create table x (arr double[]]);", 16, "arr has an unmatched `]` - were you trying to define an array?");
        });
    }

    @Test
    public void testCreateTableAsSelectIfNotExistsKeepsEmptyTableOfRacingCreate() throws Exception {
        assertCreateAsSelectIfNotExistsKeepsRacingTable(
                "CREATE TABLE t (x INT, ts TIMESTAMP) TIMESTAMP(ts)",
                null,
                "SELECT x, ts FROM src",
                "x\tts\n"
        );
    }

    @Test
    public void testCreateTableAsSelectIfNotExistsKeepsRacingTableOfOtherSchema() throws Exception {
        assertCreateAsSelectIfNotExistsKeepsRacingTable(
                "CREATE TABLE t (s STRING, d DOUBLE, ts TIMESTAMP) TIMESTAMP(ts)",
                "INSERT INTO t VALUES ('keep', 1.5, 0)",
                "SELECT x, ts FROM src",
                """
                        s\td\tts
                        keep\t1.5\t1970-01-01T00:00:00.000000Z
                        """
        );
    }

    @Test
    public void testCreateTableAsSelectIfNotExistsKeepsRacingTableWhenCopyWouldFail() throws Exception {
        assertCreateAsSelectIfNotExistsKeepsRacingTable(
                "CREATE TABLE t (x INT, ts TIMESTAMP) TIMESTAMP(ts)",
                "INSERT INTO t VALUES (999, 0)",
                "SELECT x, NULL::TIMESTAMP ts FROM src",
                """
                        x\tts
                        999\t1970-01-01T00:00:00.000000Z
                        """
        );
    }

    @Test
    public void testCreateTableAsSelectIfNotExistsKeepsRowsOfRacingCreate() throws Exception {
        assertCreateAsSelectIfNotExistsKeepsRacingTable(
                "CREATE TABLE t (x INT, ts TIMESTAMP) TIMESTAMP(ts)",
                "INSERT INTO t VALUES (999, 0)",
                "SELECT x, ts FROM src",
                """
                        x\tts
                        999\t1970-01-01T00:00:00.000000Z
                        """
        );
    }

    @Test
    public void testCreateTableAsSelectIndexSupportedColumnTypeAfterCast() throws Exception {
        assertQuery("select * from tab")
                .ddl("CREATE TABLE tab AS (" +
                        "SELECT CAST(x as SYMBOL) AS x FROM long_sequence(1)" +
                        "), INDEX(x)")
                .expectSize()
                .returns("""
                        x
                        1
                        """);
    }

    @Test
    public void testCreateTableAsSelectIndexSupportedColumnTypeAfterCast2() throws Exception {
        assertQuery("select * from tab")
                .ddl("CREATE TABLE tab AS (" +
                        "SELECT CAST(x as STRING) AS x FROM long_sequence(1)" +
                        "), CAST(x as SYMBOL), INDEX(x)")
                .expectSize()
                .returns("""
                        x
                        1
                        """);
    }

    @Test
    public void testCreateTableAsSelectIndexUnsupportedColumnType() throws Exception {
        assertUnsupportedIndexType(
                "CREATE TABLE tab AS (" +
                        "SELECT x FROM long_sequence(1)" +
                        "), INDEX(x)",
                0
        );
    }

    @Test
    public void testCreateTableAsSelectIndexUnsupportedColumnTypeAfterCast() throws Exception {
        assertUnsupportedIndexType(
                "CREATE TABLE tab AS (" +
                        "SELECT CAST(x as STRING) x FROM long_sequence(1)" +
                        "), INDEX(x)",
                0
        );
    }

    @Test
    public void testCreateTableAsSelectIndexUnsupportedColumnTypeAfterCast2() throws Exception {
        assertUnsupportedIndexType(
                "CREATE TABLE tab AS (" +
                        "SELECT CAST(x as SYMBOL) x FROM long_sequence(1)" +
                        "), CAST(x as STRING), INDEX(x)",
                0
        );
    }

    @Test
    public void testCreateTableAsSelectInheritsColumnIndex() throws Exception {
        execute("create table old(s string,sym symbol index, ts timestamp)");
        execute("create table new as (select * from old), index(s), cast(s as symbol), cast(ts as date)");
        assertQuery("select * from new")
                .noLeakCheck()
                .expectSize()
                .returns("s\tsym\tts\n");

        assertColumnsIndexed("new", "s");
    }

    @Test
    public void testCreateTableAsSelectWithCastAndIndexOnTheSameColumn() throws Exception {
        execute("create table old(s string,l long, ts timestamp)");
        execute("create table new as (select * from old), cast(s as symbol), index(s)");
        assertQuery("new")
                .noLeakCheck()
                .expectSize()
                .returns("s\tl\tts\n");
        assertColumnsIndexed("new", "s");
    }

    @Test
    public void testCreateTableAsSelectWithCastAndIndexOnTheSameColumnV2() throws Exception {
        execute("create table old(s string,l long, ts timestamp)");
        execute("create table new as (select * from old), index(s), cast(s as symbol)");
        assertQuery("new")
                .noLeakCheck()
                .expectSize()
                .returns("s\tl\tts\n");
        assertColumnsIndexed("new", "s");
    }

    @Test
    public void testCreateTableAsSelectWithCastAndIndexOnTheSameColumnV3() throws Exception {
        execute("create table old(s string,l long, ts timestamp)");
        execute("create table new as (select * from old), cast(s as symbol), index(s)");
        assertQuery("new")
                .noLeakCheck()
                .expectSize()
                .returns("s\tl\tts\n");
        assertColumnsIndexed("new", "s");
    }

    @Test
    public void testCreateTableAsSelectWithCastAndIndex_v2() throws Exception {
        execute("create table old(s symbol,l long, ts timestamp)");
        execute("create table new as (select * from old), index(s), cast(l as int)");
        assertQuery("new")
                .noLeakCheck()
                .expectSize()
                .returns("s\tl\tts\n");
        assertColumnsIndexed("new", "s");
    }

    @Test
    public void testCreateTableAsSelectWithCastAndSeparateIndex() throws Exception {
        execute("create table old(s symbol,l long, ts timestamp)");
        execute("create table new as (select * from old), cast(l as int), index(s)");
        assertQuery("new")
                .noLeakCheck()
                .expectSize()
                .returns("s\tl\tts\n");
        assertColumnsIndexed("new", "s");
    }

    @Test(expected = SqlException.class)
    public void testCreateTableAsSelectWithCastSymbolToStringAndIndexOnIt() throws Exception {
        execute("create table old(s symbol,l long, ts timestamp)");
        execute("create table new as (select * from old), index(s), cast(s as string)");
        assertQuery("new")
                .noLeakCheck()
                .expectSize()
                .returns("s\tl\tts\n");
    }

    @Test(expected = SqlException.class)
    public void testCreateTableAsSelectWithIndexOnSymbolCastedToString() throws Exception {
        execute("create table old(s symbol,l long, ts timestamp)");
        execute("create table new as (select * from old), cast(s as string), index(s)");
        assertQuery("new")
                .noLeakCheck()
                .expectSize()
                .returns("s\tl\tts\n");
    }

    @Test
    public void testCreateTableAsSelectWithMultipleCasts() throws Exception {
        execute("create table old(s symbol,l long, ts timestamp)");
        execute("create table new as (select * from old), cast(s as string), cast(l as long), cast(ts as date)");
        assertQuery("new")
                .noLeakCheck()
                .expectSize()
                .returns("s\tl\tts\n");
    }

    @Test
    public void testCreateTableAsSelectWithMultipleIndexes() throws Exception {
        execute("create table old(s1 symbol,s2 symbol, s3 symbol)");
        execute("create table new as (select * from old), index(s1), index(s2), index(s3)");
        assertQuery("new")
                .noLeakCheck()
                .expectSize()
                .returns("s1\ts2\ts3\n");
        assertColumnsIndexed("new", "s1", "s2", "s3");
    }

    @Test
    public void testCreateTableAsSelectWithMultipleInterleavedCastAndIndexes() throws Exception {
        execute("create table old(s string,sym symbol, ts timestamp)");
        execute("create table new as (select * from old), cast(s as symbol), index(s), cast(ts as date), index(sym), cast(sym as symbol)");
        assertQuery("new")
                .noLeakCheck()
                .expectSize()
                .returns("s\tsym\tts\n");
        assertColumnsIndexed("new", "s", "sym");
    }

    @Test
    public void testCreateTableAsSelectWithMultipleInterleavedCastAndIndexesV2() throws Exception {
        execute("create table old(s string,sym symbol, ts timestamp)");
        execute("create table new as (select * from old), cast(s as symbol), index(s), cast(ts as date), index(sym), cast(sym as symbol)");
        assertQuery("select * from new")
                .noLeakCheck()
                .expectSize()
                .returns("s\tsym\tts\n");
        assertColumnsIndexed("new", "s", "sym");
    }

    @Test
    public void testCreateTableAsSelectWithMultipleInterleavedCastAndIndexesV3() throws Exception {
        execute("create table old(s string,sym symbol, ts timestamp)");
        execute("create table new as (select * from old), index(s), cast(s as symbol), cast(ts as date), index(sym), cast(sym as symbol)");
        assertQuery("select * from new")
                .noLeakCheck()
                .expectSize()
                .returns("s\tsym\tts\n");
        assertColumnsIndexed("new", "s", "sym");
    }

    @Test
    public void testCreateTableAsSelectWithNoIndex() throws Exception {
        execute("create table old(s1 symbol)");
        execute("create table new as (select * from old)");
        assertQuery("select * from new")
                .noLeakCheck()
                .expectSize()
                .returns("s1\n");
    }

    @Test
    public void testCreateTableAsSelectWithOneCast() throws Exception {
        execute("create table old(s1 symbol,s2 symbol, s3 symbol)");
        execute("create table new as (select * from old), cast(s1 as string)");
        assertQuery("select * from new")
                .noLeakCheck()
                .expectSize()
                .returns("s1\ts2\ts3\n");
    }

    @Test
    public void testCreateTableAsSelectWithOneIndex() throws Exception {
        execute("create table old(s1 symbol,s2 symbol, s3 symbol)");
        execute("create table new as (select * from old), index(s1)");
        assertQuery("select * from new")
                .noLeakCheck()
                .expectSize()
                .returns("s1\ts2\ts3\n");
        assertColumnsIndexed("new", "s1");
    }

    @Test
    public void testCreateTableBusyDdlListenerTableFailsAsBusy() throws Exception {
        // a table that the DDL listener writes to for the new table is busy: the CREATE fails as busy,
        // not as a table that exists, and leaves the name free
        assertMemoryLeak(() -> {
            engine.setDdlListener(new DefaultDdlListener() {
                @Override
                public void onTableOrViewOrMatViewCreated(SecurityContext securityContext, TableToken tableToken, int tableKind) {
                    throw EntryUnavailableException.instance("listener table");
                }
            });
            try {
                for (String create : CREATES_OF_T) {
                    assertExceptionNoLeakCheck(create, create.indexOf(" t ") + 1, "table busy [reason=listener table]");
                    assertNull(engine.getTableTokenIfExists("t"));
                }
            } finally {
                engine.setDdlListener(DefaultDdlListener.INSTANCE);
            }
            execute("CREATE TABLE t (x INT)");
            assertQuery("SELECT count() FROM t")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            0
                            """);
        });
    }

    @Test
    public void testCreateTableFromLikeTableWithIndex() throws Exception {
        execute("create table tab (s symbol), index(s)");
        execute("create table x (like tab)");
        assertQuery("select * from x")
                .noLeakCheck()
                .expectSize()
                .returns("s\n");
        assertColumnsIndexed("x", "s");
    }

    @Test
    public void testCreateTableFromLikeTableWithMultipleIndices() throws Exception {
        execute("create table tab (s1 symbol, s2 symbol, s3 symbol), index(s1), index(s2), index(s3)");
        execute("create table x(like tab)");
        assertQuery("select * from x")
                .noLeakCheck()
                .expectSize()
                .returns("s1\ts2\ts3\n");
        assertColumnsIndexed("x", "s1", "s2", "s3");
    }

    @Test
    public void testCreateTableFromLikeTableWithNoIndex() throws Exception {
        execute("create table y (s1 symbol)");
        execute("create table tab (like y)");
        assertQuery("select * from tab")
                .noLeakCheck()
                .expectSize()
                .returns("s1\n");
    }

    @Test
    public void testCreateTableFromLikeTableWithPartition() throws Exception {
        execute(
                "create table x (" +
                        "a INT," +
                        "t timestamp) timestamp(t) partition by MONTH"
        );
        execute("create table tab (like x)");
        assertQuery("select * from tab")
                .noLeakCheck()
                .expectSize()
                .timestamp("t")
                .returns("a\tt\n");
        assertPartitionAndTimestamp();
    }

    @Test
    public void testCreateTableIfNotExistParallel() throws Throwable {
        assertMemoryLeak(() -> {
            int threadCount = 2;
            int tableCount = 100;
            AtomicReference<Throwable> ref = new AtomicReference<>();
            CyclicBarrier barrier = new CyclicBarrier(threadCount);

            ObjList<Thread> threads = new ObjList<>(threadCount);
            for (int i = 0; i < threadCount; i++) {
                threads.add(new Thread(() -> {
                    try {
                        barrier.await();
                        try (
                                SqlCompiler compiler = engine.getSqlCompiler();
                                SqlExecutionContext executionContext = TestUtils.createSqlExecutionCtx(engine)
                        ) {
                            for (int j = 0; j < tableCount; j++) {
                                CompiledQuery query = compiler.query().$("create table if not exists tab").$(j).$(" (x int)")
                                        .compile(executionContext);
                                try (Operation op = query.getOperation()) {
                                    try (OperationFuture fut = op.execute(executionContext, null)) {
                                        final TableToken token = ((CreateTableOperationFuture) fut).getTableToken();
                                        assertNotNull(token);
                                        assertEquals("tab" + j, token.getTableName());
                                    }
                                }
                            }
                        }
                    } catch (Throwable e) {
                        LOG.error().$("Error in thread").$(e).$();
                        ref.set(e);
                    } finally {
                        Path.clearThreadLocals();
                    }
                }));
                threads.get(i).start();
            }

            for (int i = 0; i < threadCount; i++) {
                threads.getQuick(i).join();
            }

            if (ref.get() != null) {
                throw new RuntimeException("One or more parallel tasks failed", ref.get());
            }
        });
    }

    @Test
    public void testCreateTableIfNotExistParallelWal() throws Throwable {
        assertMemoryLeak(() -> {
            int threadCount = 2;
            int tableCount = 100;
            AtomicReference<Throwable> ref = new AtomicReference<>();
            CyclicBarrier barrier = new CyclicBarrier(threadCount);

            ObjList<Thread> threads = new ObjList<>(threadCount);
            for (int i = 0; i < threadCount; i++) {
                threads.add(new Thread(() -> {
                    try {
                        barrier.await();
                        try (SqlExecutionContext executionContext = TestUtils.createSqlExecutionCtx(engine)) {
                            for (int j = 0; j < tableCount; j++) {
                                execute("create table if not exists tab" + j + " (x int, ts timestamp) timestamp(ts) partition by YEAR WAL", executionContext);
                            }
                        }
                    } catch (Throwable e) {
                        ref.set(e);
                    } finally {
                        Path.clearThreadLocals();
                    }
                }));
                threads.get(i).start();
            }

            for (int i = 0; i < threadCount; i++) {
                threads.getQuick(i).join();
            }

            if (ref.get() != null) {
                throw new RuntimeException(ref.get());
            }

            assertEquals(tableCount, getTablesInRegistrySize());
        });
    }

    @Test
    public void testCreateTableIfNotExistsExistingLikeAndDestinationTable() throws Exception {
        execute("create table x (s1 symbol)");
        execute("create table y (s2 symbol)");
        execute("create table if not exists x (like y)");
        assertQuery("select * from x")
                .noLeakCheck()
                .expectSize()
                .returns("s1\n");
    }

    @Test
    public void testCreateTableIfNotExistsExistingLikeTable() throws Exception {
        execute("create table y (s2 symbol)");
        execute("create table if not exists x (like y)");
        assertQuery("select * from x")
                .noLeakCheck()
                .expectSize()
                .returns("s2\n");
    }

    @Test
    public void testCreateTableIfNotExistsFailsOnRacingViewOfName() throws Exception {
        // IF NOT EXISTS is satisfied by a table only: a view, materialized view or live view that took the name
        // after the CREATE checked it fails the CREATE, as it does when the CREATE finds it at its check
        assertMemoryLeak(() -> {
            execute("CREATE TABLE src (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String[][] racingViews = {
                    {
                            "CREATE VIEW t AS (SELECT x FROM src)",
                            "DROP VIEW t",
                            "view or materialized view with the requested name already exists"
                    },
                    {
                            "CREATE MATERIALIZED VIEW t AS (SELECT ts, sum(x) s FROM src SAMPLE BY 1d) PARTITION BY DAY",
                            "DROP MATERIALIZED VIEW t",
                            "view or materialized view with the requested name already exists"
                    },
                    {
                            "CREATE LIVE VIEW t FLUSH EVERY 1s START FROM NOW AS SELECT x, ts, count(*) OVER (PARTITION BY 0 ORDER BY ts ROWS BETWEEN 10 PRECEDING AND CURRENT ROW) rn FROM src",
                            "DROP LIVE VIEW t",
                            "live view with the requested name already exists"
                    }
            };
            final String[] creates = {
                    "CREATE TABLE IF NOT EXISTS t (x INT)",
                    "CREATE TABLE IF NOT EXISTS t (LIKE src)",
                    "CREATE TABLE IF NOT EXISTS t AS (SELECT x FROM src)"
            };
            try (SqlExecutionContext staleContext = newContextMissing("t")) {
                for (String[] racingView : racingViews) {
                    execute(racingView[0]);
                    final TableToken viewToken = engine.verifyTableName("t");
                    for (String create : creates) {
                        try {
                            execute(create, staleContext);
                            fail("expected to fail: " + create);
                        } catch (SqlException e) {
                            assertEquals(create, 27, e.getPosition());
                            TestUtils.assertEquals(racingView[2], e.getFlyweightMessage());
                        }
                        assertEquals(create, viewToken, engine.verifyTableName("t"));
                    }
                    execute(racingView[1]);
                }
            }
        });
    }

    @Test
    public void testCreateTableInlinePostingIndexWithInclude() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE tab (
                        ts TIMESTAMP,
                        s SYMBOL INDEX TYPE POSTING INCLUDE (v),
                        v DOUBLE
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            try (TableReader r = engine.getReader("tab")) {
                int colIndex = r.getMetadata().getColumnIndex("s");
                assertEquals(IndexType.POSTING, r.getMetadata().getColumnIndexType(colIndex));
            }
        });
    }

    @Test
    public void testCreateTableInlinePostingIndexWithIncludeEmptyList() throws Exception {
        // Regression: SqlParser must reject `INCLUDE ()` with a clear error.
        // The ALTER TABLE path at SqlCompilerImpl:2381-2383 explicitly throws
        // "at least one column name expected in INCLUDE"; the CREATE TABLE
        // path in SqlParser silently consumes ')' as a column name and
        // produces a confusing downstream error.
        assertMemoryLeak(() -> assertException(
                "CREATE TABLE tab (ts TIMESTAMP, s SYMBOL INDEX TYPE POSTING INCLUDE (), v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY",
                69,
                "at least one column name expected in INCLUDE"
        ));
    }

    @Test
    public void testCreateTableInlinePostingIndexWithIncludeQuotedIdentifier() throws Exception {
        // Regression: SqlParser must unquote column names in `INCLUDE (...)`,
        // mirroring SqlCompilerImpl:2389 which calls unquote(tok). The bug
        // stores the raw token "v" (with quotes), then
        // CreateTableOperationImpl.resolveCoveringColumnIndices fails its
        // name lookup against the unquoted column map and reports a
        // misleading "INCLUDE column doesn't exist" error.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE tab (
                        ts TIMESTAMP,
                        s SYMBOL INDEX TYPE POSTING INCLUDE ("v"),
                        v DOUBLE
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            try (TableReader r = engine.getReader("tab")) {
                int colIndex = r.getMetadata().getColumnIndex("s");
                assertEquals(IndexType.POSTING, r.getMetadata().getColumnIndexType(colIndex));
                IntList covering = r.getMetadata().getColumnMetadata(colIndex).getCoveringColumnIndices();
                assertNotNull("INCLUDE list missing after CREATE TABLE with quoted identifier", covering);
                assertTrue("quoted INCLUDE column 'v' did not resolve",
                        covering.contains(r.getMetadata().getColumnIndex("v")));
            }
        });
    }

    @Test
    public void testCreateTableLikeTableAllColumnTypes() throws Exception {
        String[][] columnTypes = new String[][]{
                {"a", "INT"},
                {"b", "BYTE"},
                {"c", "SHORT"},
                {"d", "LONG"},
                {"e", "FLOAT"},
                {"f", "DOUBLE"},
                {"g", "DATE"},
                {"h", "BINARY"},
                {"t", "TIMESTAMP"},
                {"n", "TIMESTAMP_NS"},
                {"x", "SYMBOL"},
                {"z", "STRING"},
                {"y", "BOOLEAN"},
                {"l", "LONG256"},
                {"u", "UUID"},
                {"gh1", "GEOHASH(7c)"},
                {"gh2", "GEOHASH(4b)"}
        };

        execute("create table x (" + getColumnDefinitions(columnTypes) + ")");
        execute("create table tab (like x)");
        assertQuery("tab")
                .noLeakCheck()
                .expectSize()
                .returns("a\tb\tc\td\te\tf\tg\th\tt\tn\tx\tz\ty\tl\tu\tgh1\tgh2\n");
        assertColumnTypes(columnTypes);
    }

    @Test
    public void testCreateTableLikeTableNotPresent() throws Exception {
        String likeTableName = "y";
        assertException(
                "create table x (like " + likeTableName + ")",
                21,
                "table does not exist [table=" + likeTableName + "]"
        );
    }

    @Test
    public void testCreateTableLikeTableWithCachedSymbol() throws Exception {
        testCreateTableLikeTableWithCachedSymbol(true);
    }

    @Test
    public void testCreateTableLikeTableWithDedup() throws Exception {
        execute(
                "CREATE TABLE foo (" +
                        "ts TIMESTAMP," +
                        "a INT," +
                        "b STRING" +
                        ") " +
                        "TIMESTAMP(ts) PARTITION BY DAY WAL " +
                        "DEDUP UPSERT KEYS(ts, a)"
        );
        execute("create table foo_clone ( like foo)");
        assertQuery("SHOW COLUMNS FROM foo_clone")
                .noLeakCheck()
                .noRandomAccess()
                .returns("""
                        column\ttype\tindexed\tindexBlockCapacity\tsymbolCached\tsymbolCapacity\tsymbolTableSize\tdesignated\tupsertKey\tindexType\tindexInclude
                        ts\tTIMESTAMP\tfalse\t0\tfalse\t0\t0\ttrue\ttrue\t\t
                        a\tINT\tfalse\t0\tfalse\t0\t0\tfalse\ttrue\t\t
                        b\tSTRING\tfalse\t0\tfalse\t0\t0\tfalse\tfalse\t\t
                        """);
    }

    @Test
    public void testCreateTableLikeTableWithIndexBlockCapacity() throws Exception {
        int indexBlockCapacity = 128;
        execute(
                "create table x (" +
                        "a INT," +
                        "y SYMBOL NOCACHE INDEX CAPACITY " + indexBlockCapacity + "," +
                        "t timestamp) timestamp(t) partition by MONTH"
        );
        execute("create table tab ( like x)");

        assertQuery("tab")
                .noLeakCheck()
                .expectSize()
                .timestamp("t")
                .returns("a\ty\tt\n");
        assertSymbolParameters(new SymbolParameters(null, false, true, indexBlockCapacity));
    }

    @Test
    public void testCreateTableLikeTableWithMaxUncommittedRowsAndO3MaxLag() throws Exception {
        int maxUncommittedRows = 20;
        int o3MaxLag = 200;
        execute(
                "create table y (s2 symbol, ts TIMESTAMP) timestamp(ts)" +
                        " PARTITION BY DAY" +
                        " WITH maxUncommittedRows = " + maxUncommittedRows + ", o3MaxLag = " + o3MaxLag + "us");
        execute("create table x (like y)");
        assertQuery("select * from x")
                .noLeakCheck()
                .expectSize()
                .timestamp("ts")
                .returns("s2\tts\n");
        assertWithClauseParameters(maxUncommittedRows, o3MaxLag);
    }

    @Test
    public void testCreateTableLikeTableWithNotCachedSymbol() throws Exception {
        testCreateTableLikeTableWithCachedSymbol(false);
    }

    @Test
    public void testCreateTableLikeTableWithSymbolCapacity() throws Exception {
        int symbolCapacity = 128;

        execute(
                "create table x (" +
                        "a INT," +
                        "y SYMBOL CAPACITY " + symbolCapacity + " NOCACHE," +
                        "t timestamp) timestamp(t) partition by MONTH"
        );
        execute("create table tab ( like x)");
        assertQuery("select * from tab")
                .noLeakCheck()
                .expectSize()
                .timestamp("t")
                .returns("a\ty\tt\n");
        assertSymbolParameters(new SymbolParameters(symbolCapacity, false, false, null));
    }

    @Test
    public void testCreateTableLikeTableWithWALDisabled() throws Exception {
        createTableLike(false);
    }

    @Test
    public void testCreateTableLikeTableWithWALEnabled() throws Exception {
        createTableLike(true);
    }

    @Test
    public void testCreateTableLosingNameRaceFailsAsExisting() throws Exception {
        // the CREATE checked the name before another session made the table
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT)");
            try (SqlExecutionContext staleContext = newContextMissing("t")) {
                for (String create : new String[]{"CREATE TABLE t (x INT)", "CREATE TABLE t AS (SELECT x::INT x FROM long_sequence(3))"}) {
                    try {
                        execute(create, staleContext);
                        fail("expected to fail: " + create);
                    } catch (SqlException e) {
                        assertEquals(13, e.getPosition());
                        TestUtils.assertEquals("table already exists", e.getFlyweightMessage());
                    }
                }
            }
            assertQuery("SELECT count() FROM t")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            0
                            """);
        });
    }

    @Test
    public void testCreateTableNoSyncSkipsPerSymbolColumnMsync() throws Exception {
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        final AtomicInteger msyncs = new AtomicInteger();
        assertMemoryLeak(msyncCountingFacade(msyncs), () -> {
            final int narrow = createTableCountingMsyncs(msyncs, "narrow", 0);
            final int wide = createTableCountingMsyncs(msyncs, "wide", 64);
            assertEquals("NOSYNC must not msync per symbol column", narrow, wide);
        });
    }

    @Test
    public void testCreateTableOutOfLinePostingCapacityFails() throws Exception {
        assertException(
                "CREATE TABLE tab (s SYMBOL, ts TIMESTAMP), INDEX(s TYPE POSTING CAPACITY 64) TIMESTAMP(ts) PARTITION BY DAY",
                64,
                "CAPACITY is only supported for BITMAP index type"
        );
    }

    @Test
    public void testCreateTableOutOfLinePostingDelta() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (s SYMBOL, ts TIMESTAMP), INDEX(s TYPE POSTING DELTA) TIMESTAMP(ts) PARTITION BY DAY");
            try (TableReader r = engine.getReader("tab")) {
                int colIndex = r.getMetadata().getColumnIndex("s");
                assertEquals(IndexType.POSTING_DELTA, r.getMetadata().getColumnIndexType(colIndex));
            }
        });
    }

    @Test
    public void testCreateTableOutOfLinePostingEf() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (s SYMBOL, ts TIMESTAMP), INDEX(s TYPE POSTING EF) TIMESTAMP(ts) PARTITION BY DAY");
            try (TableReader r = engine.getReader("tab")) {
                int colIndex = r.getMetadata().getColumnIndex("s");
                assertEquals(IndexType.POSTING_EF, r.getMetadata().getColumnIndexType(colIndex));
            }
        });
    }

    @Test
    public void testCreateTableOutOfLinePostingIndex() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (s SYMBOL, ts TIMESTAMP), INDEX(s TYPE POSTING) TIMESTAMP(ts) PARTITION BY DAY");
            try (TableReader r = engine.getReader("tab")) {
                TableReaderMetadata metadata = r.getMetadata();
                int colIndex = metadata.getColumnIndex("s");
                assertTrue(metadata.isColumnIndexed(colIndex));
                assertEquals(IndexType.POSTING, metadata.getColumnIndexType(colIndex));
            }
        });
    }

    @Test
    public void testCreateTableParallel() throws Throwable {
        assertMemoryLeak(() -> {
            int threadCount = 2;
            int tableCount = 100;
            AtomicReference<Throwable> ref = new AtomicReference<>();
            CyclicBarrier barrier = new CyclicBarrier(threadCount);

            ObjList<Thread> threads = new ObjList<>(threadCount);
            for (int i = 0; i < threadCount; i++) {
                int threadId = i;
                threads.add(new Thread(() -> {
                    try {
                        barrier.await();
                        for (int j = 0; j < tableCount; j++) {
                            execute("create table tab" + (threadId * tableCount + j) + " (x int)");
                        }
                    } catch (Throwable e) {
                        ref.set(e);
                    } finally {
                        Path.clearThreadLocals();
                    }
                }));
                threads.get(i).start();
            }

            for (int i = 0; i < threadCount; i++) {
                threads.getQuick(i).join();
            }

            if (ref.get() != null) {
                throw new RuntimeException(ref.get());
            }
        });
    }

    @Test
    public void testCreateTableParallelWal() throws Throwable {
        assertMemoryLeak(() -> {
            int threadCount = 2;
            int tableCount = 100;
            AtomicReference<Throwable> ref = new AtomicReference<>();
            CyclicBarrier barrier = new CyclicBarrier(threadCount);

            ObjList<Thread> threads = new ObjList<>(threadCount);
            for (int i = 0; i < threadCount; i++) {
                threads.add(new Thread(() -> {
                    try {
                        barrier.await();
                        try (SqlExecutionContext executionContext = TestUtils.createSqlExecutionCtx(engine)) {
                            for (int j = 0; j < tableCount; j++) {
                                try {
                                    execute("create table tab" + j + " (x int, ts timestamp) timestamp(ts) partition by YEAR WAL", executionContext);
                                } catch (SqlException e) {
                                    TestUtils.assertEquals("table already exists", e.getFlyweightMessage());
                                }
                            }
                        }
                    } catch (Throwable e) {
                        ref.set(e);
                    } finally {
                        Path.clearThreadLocals();
                    }
                }));
                threads.get(i).start();
            }

            for (int i = 0; i < threadCount; i++) {
                threads.getQuick(i).join();
            }

            if (ref.get() != null) {
                throw new RuntimeException(ref.get());
            }

            assertEquals(tableCount, getTablesInRegistrySize());
        });
    }

    @Test
    public void testCreateTablePostingDelta() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (s SYMBOL INDEX TYPE POSTING DELTA, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            try (TableReader r = engine.getReader("tab")) {
                int colIndex = r.getMetadata().getColumnIndex("s");
                assertEquals(IndexType.POSTING_DELTA, r.getMetadata().getColumnIndexType(colIndex));
            }
        });
    }

    @Test
    public void testCreateTablePostingEf() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (s SYMBOL INDEX TYPE POSTING EF, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            try (TableReader r = engine.getReader("tab")) {
                int colIndex = r.getMetadata().getColumnIndex("s");
                assertEquals(IndexType.POSTING_EF, r.getMetadata().getColumnIndexType(colIndex));
            }
        });
    }

    @Test
    public void testCreateTablePostingIndexCapacityFails() throws Exception {
        assertException(
                "CREATE TABLE tab (s SYMBOL INDEX TYPE POSTING CAPACITY 64, ts TIMESTAMP) TIMESTAMP(ts)",
                46,
                "CAPACITY is only supported for BITMAP index type"
        );
    }

    @Test
    public void testCreateTablePostingIndexShowCreate() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (s SYMBOL INDEX TYPE POSTING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            // A bare INDEX TYPE POSTING (no INCLUDE) is non-covering, so SHOW
            // CREATE TABLE renders no INCLUDE clause. The timestamp auto-include
            // only rounds out an explicit INCLUDE set.
            assertQuery("SHOW CREATE TABLE tab")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            ddl
                            CREATE TABLE 'tab' (\s
                            \ts SYMBOL INDEX TYPE POSTING,
                            \tts TIMESTAMP
                            ) timestamp(ts) PARTITION BY DAY BYPASS WAL;
                            """);
        });
    }

    @Test
    public void testCreateTableSyncMsyncsEverySymbolColumn() throws Exception {
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        final AtomicInteger msyncs = new AtomicInteger();
        assertMemoryLeak(msyncCountingFacade(msyncs), () -> {
            final int narrow = createTableCountingMsyncs(msyncs, "narrow", 0);
            final int wide = createTableCountingMsyncs(msyncs, "wide", 64);
            // the symbol offset (.o) and index key (.k) files of each symbol column
            assertEquals(narrow + 2 * 64, wide);
        });
    }

    @Test
    public void testCreateTableUnknownIndexTypeFails() throws Exception {
        assertException(
                "CREATE TABLE tab (s SYMBOL INDEX TYPE FOOBAR, ts TIMESTAMP) TIMESTAMP(ts)",
                38,
                "unknown index type"
        );
    }

    @Test
    public void testCreateTableWithArrayColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x (arr double[]);");
            assertQuery("show create table x;")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            ddl
                            CREATE TABLE 'x' (\s
                            \tarr DOUBLE[]
                            );
                            """);
        });
    }

    @Test
    public void testCreateTableWithDefaultIndexType() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab (s symbol index, ts timestamp) timestamp(ts)");
            assertQuery("select * from tab")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("s\tts\n");
            try (TableReader r = engine.getReader("tab")) {
                TableReaderMetadata metadata = r.getMetadata();
                int colIndex = metadata.getColumnIndex("s");
                assertTrue(metadata.isColumnIndexed(colIndex));
                assertEquals(configuration.getDefaultSymbolIndexType(), metadata.getColumnIndexType(colIndex));
            }
        });
    }

    @Test
    public void testCreateTableWithIndex() throws Exception {
        execute("create table tab (s symbol), index(s)");
        assertQuery("select * from tab")
                .noLeakCheck()
                .expectSize()
                .returns("s\n");
        assertColumnsIndexed("tab", "s");
    }

    @Test
    public void testCreateTableWithInvalidArrayType() throws Exception {
        assertMemoryLeak(() -> assertException("create table x (ts timestamp, arr varchar[]);", 34, "unsupported array element type [type=VARCHAR]"));
    }

    @Test
    public void testCreateTableWithMultipleIndexes() throws Exception {
        execute("create table tab (s1 symbol, s2 symbol, s3 symbol), index(s1), index(s2), index(s3)");
        assertQuery("select * from tab")
                .noLeakCheck()
                .expectSize()
                .returns("s1\ts2\ts3\n");
        assertColumnsIndexed("tab", "s1", "s2", "s3");
    }

    @Test
    public void testCreateTableWithNoIndex() throws Exception {
        execute("create table tab (s symbol) ");
        assertQuery("select * from tab")
                .noLeakCheck()
                .expectSize()
                .returns("s\n");
    }

    @Test
    public void testCreateTableWithPostingIndex() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (s SYMBOL INDEX TYPE POSTING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            try (TableReader r = engine.getReader("tab")) {
                TableReaderMetadata metadata = r.getMetadata();
                int colIndex = metadata.getColumnIndex("s");
                assertTrue(metadata.isColumnIndexed(colIndex));
                assertEquals(IndexType.POSTING, metadata.getColumnIndexType(colIndex));
            }
        });
    }

    @Test
    public void testCreateTableWithPostingIndexType() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab (s symbol index type posting, ts timestamp) timestamp(ts)");
            assertQuery("select * from tab")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("s\tts\n");
            try (TableReader r = engine.getReader("tab")) {
                TableReaderMetadata metadata = r.getMetadata();
                int colIndex = metadata.getColumnIndex("s");
                assertTrue(metadata.isColumnIndexed(colIndex));
                assertEquals(IndexType.POSTING, metadata.getColumnIndexType(colIndex));
            }
        });
    }

    @Test
    public void testCreateTableWithSymbolIndexType() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab (s symbol index type bitmap, ts timestamp) timestamp(ts)");
            assertQuery("select * from tab")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("s\tts\n");
            try (TableReader r = engine.getReader("tab")) {
                TableReaderMetadata metadata = r.getMetadata();
                int colIndex = metadata.getColumnIndex("s");
                assertTrue(metadata.isColumnIndexed(colIndex));
                assertEquals(IndexType.BITMAP, metadata.getColumnIndexType(colIndex));
            }
        });
    }

    @Test
    public void testCreateTableWithSymbolSectionBeyondOnePage() throws Exception {
        // Files.PAGE_SIZE is 64KB on Windows and 16KB on macOS arm64, so the table needs 8192 / 2048
        // symbol columns there. Creating that many column files takes minutes on CI runners.
        Assume.assumeFalse(Os.isWindows() || Os.isOSX());
        assertMemoryLeak(() -> {
            final int symbolCount = (int) (Files.PAGE_SIZE / Long.BYTES);
            for (String walMode : new String[]{"BYPASS WAL", "WAL"}) {
                final String table = walMode.equals("WAL") ? "wide_wal" : "wide_bypass";
                final StringBuilder ddl = new StringBuilder("CREATE TABLE ").append(table).append(" (ts TIMESTAMP");
                for (int i = 0; i < symbolCount; i++) {
                    ddl.append(", s").append(i).append(" SYMBOL");
                }
                execute(ddl.append(") TIMESTAMP(ts) PARTITION BY DAY ").append(walMode).toString());
                try (
                        Path path = new Path().of(configuration.getDbRoot()).concat(engine.verifyTableName(table)).concat(TableUtils.TXN_FILE_NAME);
                        TxReader txReader = new TxReader(configuration.getFilesFacade()).ofRO(path.$(), ColumnType.TIMESTAMP, PartitionBy.DAY)
                ) {
                    assertTrue(configuration.getFilesFacade().length(path.$())
                            >= TableUtils.TX_BASE_HEADER_SIZE + TableUtils.calculateTxRecordSize(symbolCount * Long.BYTES, 0));
                    assertTrue(txReader.unsafeLoadAll());
                    assertEquals(symbolCount, txReader.getSymbolColumnCount());
                }
            }
        });
    }

    @Test
    public void testCreateTableWithTimestampNSColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x (ns timestamp_ns, s symbol) timestamp(ns) partition by DAY WAL;");
            assertQuery("show create table x;")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            ddl
                            CREATE TABLE 'x' (\s
                            \tns TIMESTAMP_NS,
                            \ts SYMBOL
                            ) timestamp(ns) PARTITION BY DAY;
                            """);
            execute("create table y (like x);");
            assertQuery("select * from x")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ns")
                    .returns("ns\ts\n");

            try (TableReader reader = engine.getReader("x")) {
                assertEquals(PartitionBy.DAY, reader.getPartitionedBy());
                assertEquals(0, reader.getMetadata().getTimestampIndex());
            }

            assertQuery("show create table y;")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            ddl
                            CREATE TABLE 'y' (\s
                            \tns TIMESTAMP_NS,
                            \ts SYMBOL
                            ) timestamp(ns) PARTITION BY DAY;
                            """);
            assertQuery("SHOW COLUMNS FROM y")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            column\ttype\tindexed\tindexBlockCapacity\tsymbolCached\tsymbolCapacity\tsymbolTableSize\tdesignated\tupsertKey\tindexType\tindexInclude
                            ns\tTIMESTAMP_NS\tfalse\t0\tfalse\t0\t0\ttrue\tfalse\t\t
                            s\tSYMBOL\tfalse\t256\ttrue\t128\t0\tfalse\tfalse\t\t
                            """);

            execute(
                    "CREATE TABLE z (" +
                            "ns TIMESTAMP_NS," +
                            "a INT," +
                            "b STRING" +
                            ") " +
                            "TIMESTAMP(ns) PARTITION BY DAY WAL " +
                            "DEDUP UPSERT KEYS(ns, a)"
            );
            assertQuery("show create table z;")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            ddl
                            CREATE TABLE 'z' (\s
                            \tns TIMESTAMP_NS,
                            \ta INT,
                            \tb STRING
                            ) timestamp(ns) PARTITION BY DAY
                            DEDUP UPSERT KEYS(ns,a);
                            """);
        });
    }

    @Test
    public void testCreateWalAndNonWalTablesParallel() throws Throwable {
        assertMemoryLeak(() -> {
            int threadCount = 3;
            int tableCount = 100;
            AtomicReference<Throwable> ref = new AtomicReference<>();
            CyclicBarrier barrier = new CyclicBarrier(2 * threadCount);

            ObjList<Thread> threads = new ObjList<>(threadCount);
            for (int i = 0; i < threadCount; i++) {
                threads.add(new Thread(() -> {
                    try {
                        barrier.await();
                        try (SqlExecutionContext executionContext = TestUtils.createSqlExecutionCtx(engine)) {
                            for (int j = 0; j < tableCount; j++) {
                                try {
                                    execute("create table tab" + j + " (x int)", executionContext);
                                    execute("drop table tab" + j, executionContext);
                                } catch (SqlException e) {
                                    TestUtils.assertContains(e.getFlyweightMessage(), "table already exists");
                                    Os.pause();
                                }
                            }
                        }
                    } catch (Throwable e) {
                        ref.set(e);
                    } finally {
                        Path.clearThreadLocals();
                    }
                }));
                threads.get(2 * i).start();

                threads.add(new Thread(() -> {
                    try {
                        barrier.await();
                        try (SqlExecutionContext executionContext = TestUtils.createSqlExecutionCtx(engine)) {
                            for (int j = 0; j < tableCount; j++) {
                                try {
                                    execute("create table tab" + j + " (x int, ts timestamp) timestamp(ts) Partition by DAY WAL ", executionContext);
                                    execute("drop table tab" + j, executionContext);
                                } catch (SqlException e) {
                                    TestUtils.assertContains(e.getFlyweightMessage(), "table already exists");
                                    Os.pause();
                                }
                            }
                        }
                    } catch (Throwable e) {
                        ref.set(e);
                    } finally {
                        Path.clearThreadLocals();
                    }
                }));
                threads.get(2 * i + 1).start();
            }

            for (int i = 0; i < threads.size(); i++) {
                threads.getQuick(i).join();
            }

            if (ref.get() != null) {
                throw new RuntimeException(ref.get());
            }
        });
    }

    @Test
    public void testCtasCopiesAllNullCaseCast() throws Exception {
        // The cast an all-NULL CASE takes is the follow-up the NULL-column refusal suggests. The copy
        // read the CASE as an INT, which threw before the CASE folded to the NULL literal.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO t VALUES
                      ('2026-04-01T00:00:00.000000Z', 1),
                      ('2026-04-01T00:30:00.000000Z', -1),
                      ('2026-04-01T01:00:00.000000Z', NULL)""");
            drainWalQueue();
            for (String walMode : new String[]{"WAL", "BYPASS WAL"}) {
                execute("CREATE TABLE t2 AS (SELECT ts, (CASE WHEN x > 0 THEN NULL END)::int c FROM t) TIMESTAMP(ts) PARTITION BY DAY " + walMode);
                drainWalQueue();
                assertQuery("SELECT \"column\", type FROM table_columns('t2')")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("""
                                column\ttype
                                ts\tTIMESTAMP
                                c\tINT
                                """);
                assertQuery("SELECT ts, c FROM t2")
                        .noLeakCheck()
                        .expectSize()
                        .timestamp("ts")
                        .returns("""
                                ts\tc
                                2026-04-01T00:00:00.000000Z\tnull
                                2026-04-01T00:30:00.000000Z\tnull
                                2026-04-01T01:00:00.000000Z\tnull
                                """);
                execute("DROP TABLE t2");
            }
            // without the cast the CASE stays of the NULL type, which no column can store
            assertExceptionNoLeakCheck(
                    "CREATE TABLE t4 AS (SELECT ts, (CASE WHEN x > 0 THEN NULL END) c FROM t)",
                    0,
                    "cannot create NULL-type column, please use type cast, e.g. c::type"
            );
        });
    }

    @Test
    public void testDropIndexPosting() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL INDEX TYPE POSTING) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T00:00:00', 'A'),
                    ('2024-01-01T01:00:00', 'B'),
                    ('2024-01-01T02:00:00', 'A')
                    """);

            try (TableReader r = engine.getReader("t")) {
                assertTrue(r.getMetadata().isColumnIndexed(r.getMetadata().getColumnIndex("s")));
                assertEquals(IndexType.POSTING, r.getMetadata().getColumnIndexType(r.getMetadata().getColumnIndex("s")));
            }

            execute("ALTER TABLE t ALTER COLUMN s DROP INDEX");

            try (TableReader r = engine.getReader("t")) {
                assertFalse(r.getMetadata().isColumnIndexed(r.getMetadata().getColumnIndex("s")));
            }

            assertQuery("SELECT * FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\ts
                            2024-01-01T00:00:00.000000Z\tA
                            2024-01-01T01:00:00.000000Z\tB
                            2024-01-01T02:00:00.000000Z\tA
                            """);
        });
    }

    @Test
    public void testIndexPostingWithoutTypeKeywordFails() throws Exception {
        assertException(
                "CREATE TABLE tab (s SYMBOL INDEX POSTING, ts TIMESTAMP) TIMESTAMP(ts)",
                33,
                "capacity"
        );
    }

    @Test
    public void testPostingIndexInsertAndQuery() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL INDEX TYPE POSTING) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T00:00:00', 'A'),
                    ('2024-01-01T01:00:00', 'B'),
                    ('2024-01-01T02:00:00', 'A'),
                    ('2024-01-01T03:00:00', 'C'),
                    ('2024-01-01T04:00:00', 'B'),
                    ('2024-01-01T05:00:00', 'A')
                    """);
            drainWalQueue();

            try (TableReader r = engine.getReader("t")) {
                TableReaderMetadata metadata = r.getMetadata();
                int colIndex = metadata.getColumnIndex("s");
                assertTrue(metadata.isColumnIndexed(colIndex));
                assertEquals(IndexType.POSTING, metadata.getColumnIndexType(colIndex));
            }

            // Verify all rows are readable
            assertQuery("SELECT count() FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            count
                            6
                            """);
        });
    }

    @Test
    public void testPostingIndexWhereFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL INDEX TYPE POSTING) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T00:00:00', 'A'),
                    ('2024-01-01T01:00:00', 'B'),
                    ('2024-01-01T02:00:00', 'A'),
                    ('2024-01-01T03:00:00', 'C'),
                    ('2024-01-01T04:00:00', 'B'),
                    ('2024-01-01T05:00:00', 'A')
                    """);
            drainWalQueue();

            // Query BEFORE releaseAllWriters (unsealed sparse gens). A bare
            // INDEX TYPE POSTING is non-covering, so SELECT * takes the plain
            // posting-filter cursor: it supports random access and reports a
            // lazy size (size() == -1), unlike the covering cursor.
            assertQuery("SELECT * FROM t WHERE s = 'A'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\ts
                            2024-01-01T00:00:00.000000Z\tA
                            2024-01-01T02:00:00.000000Z\tA
                            2024-01-01T05:00:00.000000Z\tA
                            """);

            // Release writers (triggers seal)
            engine.releaseAllWriters();

            // Query AFTER seal (dense gen, stride-indexed)
            assertQuery("SELECT * FROM t WHERE s = 'A'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\ts
                            2024-01-01T00:00:00.000000Z\tA
                            2024-01-01T02:00:00.000000Z\tA
                            2024-01-01T05:00:00.000000Z\tA
                            """);

            assertQuery("SELECT * FROM t WHERE s = 'B'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\ts
                            2024-01-01T01:00:00.000000Z\tB
                            2024-01-01T04:00:00.000000Z\tB
                            """);

            assertQuery("SELECT * FROM t WHERE s = 'C'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\ts
                            2024-01-01T03:00:00.000000Z\tC
                            """);

            // Non-existent symbol returns no rows
            assertQuery("SELECT * FROM t WHERE s = 'Z'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\ts
                            """);
        });
    }

    @Test
    public void testPostingIndexWhereFilterBeforeWriterRelease() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL INDEX TYPE POSTING) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T00:00:00', 'A'),
                    ('2024-01-01T01:00:00', 'B'),
                    ('2024-01-01T02:00:00', 'A'),
                    ('2024-01-01T03:00:00', 'C'),
                    ('2024-01-01T04:00:00', 'B'),
                    ('2024-01-01T05:00:00', 'A')
                    """);
            drainWalQueue();
            // Do NOT call engine.releaseAllWriters() — the writer is still open.
            // PostingIndexWriter must flush pending data during commit so that
            // readers can see it without waiting for close/seal.
            assertQuery("SELECT * FROM t WHERE s = 'A'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\ts
                            2024-01-01T00:00:00.000000Z\tA
                            2024-01-01T02:00:00.000000Z\tA
                            2024-01-01T05:00:00.000000Z\tA
                            """);
        });
    }

    @Test
    public void testShowColumnsKeepsLegacyOrdinals() throws Exception {
        // Regression test: SHOW COLUMNS must preserve the column ordering
        // that existed before the posting-index feature, so that JDBC
        // clients reading by ordinal (ResultSet.getString(1), etc.) keep
        // working on upgrade. The two new columns ("indexType" and
        // "indexInclude") must land AFTER the legacy columns, not between
        // them.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_show_ord (ts TIMESTAMP, s SYMBOL) TIMESTAMP(ts)");
            assertQuery("SHOW COLUMNS FROM t_show_ord")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            column\ttype\tindexed\tindexBlockCapacity\tsymbolCached\tsymbolCapacity\tsymbolTableSize\tdesignated\tupsertKey\tindexType\tindexInclude
                            ts\tTIMESTAMP\tfalse\t0\tfalse\t0\t0\ttrue\tfalse\t\t
                            s\tSYMBOL\tfalse\t256\ttrue\t128\t0\tfalse\tfalse\t\t
                            """);
        });
    }

    // the rows of the dropped table must not show in a table that a CREATE makes in its directory
    private static TableToken createAndDropNonWalTable() throws SqlException {
        execute("CREATE TABLE t (x INT)");
        execute("INSERT INTO t VALUES (42)");
        final TableToken droppedToken = engine.verifyTableName("t");
        execute("DROP TABLE t");
        return droppedToken;
    }

    private static int createTableCountingMsyncs(AtomicInteger msyncs, String table, int symbolCount) throws SqlException {
        final StringBuilder ddl = new StringBuilder("CREATE TABLE ").append(table).append(" (ts TIMESTAMP");
        for (int i = 0; i < symbolCount; i++) {
            ddl.append(", s").append(i).append(" SYMBOL");
        }
        ddl.append(") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        msyncs.set(0);
        execute(ddl);
        return msyncs.get();
    }

    private static int getTablesInRegistrySize() {
        ObjHashSet<TableToken> bucket = new ObjHashSet<>();
        engine.getTableTokens(bucket, true);
        return bucket.size();
    }

    private static FilesFacade msyncCountingFacade(AtomicInteger msyncs) {
        return new TestFilesFacadeImpl() {
            @Override
            public void msync(long addr, long len, boolean async) {
                msyncs.incrementAndGet();
                super.msync(addr, len, async);
            }
        };
    }

    // the engine's clock stops at the given milliseconds, or runs with the wall clock again for -1
    private static void setEngineMillis(long millis) {
        currentMicros = millis < 0 ? -1 : millis * 1000;
    }

    // holds the pools of the table's directory, as a borrow of the table does, until released
    private static Thread startPoolsHolder(TableToken tableToken, CountDownLatch release, AtomicReference<Throwable> error) throws InterruptedException {
        final CountDownLatch locked = new CountDownLatch(1);
        final Thread holder = new Thread(() -> {
            try {
                assertTrue(engine.lockReadersAndMetadata(tableToken));
                try {
                    locked.countDown();
                    assertTrue(release.await(30, TimeUnit.SECONDS));
                } finally {
                    engine.unlockReadersAndMetadata(tableToken);
                }
            } catch (Throwable th) {
                error.set(th);
            } finally {
                locked.countDown();
                Path.clearThreadLocals();
            }
        }, "pools-holder");
        holder.start();
        assertTrue(locked.await(30, TimeUnit.SECONDS));
        return holder;
    }

    // The CTAS found the name t free, and another session made its own table t before the CTAS made one: the CTAS
    // finds the name taken, as IF NOT EXISTS allows, and leaves that table as it is, a non-WAL and a WAL table alike.
    private void assertCreateAsSelectIfNotExistsKeepsRacingTable(
            String racingCreate,
            @Nullable String racingInsert,
            String select,
            String expected
    ) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE src AS (SELECT x::INT x, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(3)) TIMESTAMP(ts)");
            try (SqlExecutionContext staleContext = newContextMissing("t")) {
                for (String walClause : new String[]{"", " PARTITION BY DAY WAL"}) {
                    execute(racingCreate + walClause);
                    if (racingInsert != null) {
                        execute(racingInsert);
                    }
                    drainWalQueue();
                    final TableToken racingToken = engine.verifyTableName("t");
                    final String ctas = "CREATE TABLE IF NOT EXISTS t AS (" + select + ") TIMESTAMP(ts)" + walClause;
                    execute(ctas, staleContext);
                    drainWalQueue();
                    assertEquals(ctas, racingToken, engine.verifyTableName("t"));
                    assertQuery("SELECT * FROM t")
                            .noLeakCheck()
                            .expectSize()
                            .timestamp("ts")
                            .returns(expected);
                    execute("DROP TABLE t");
                }
            }
        });
    }

    private void assertColumnTypes(String[][] columnTypes) throws Exception {
        assertMemoryLeak(() -> {
            try (TableReader reader = engine.getReader("tab")) {
                TableReaderMetadata metadata = reader.getMetadata();
                for (int i = 0; i < columnTypes.length; i++) {
                    String[] arr = columnTypes[i];
                    assertEquals(arr[0], metadata.getColumnName(i));
                    assertEquals(arr[1], ColumnType.nameOf(metadata.getColumnType(i)));
                }
            }
        });
    }

    private void assertColumnsIndexed(String tableName, String... columnNames) throws Exception {
        assertMemoryLeak(() -> {
            try (TableReader r = engine.getReader(tableName)) {
                TableReaderMetadata metadata = r.getMetadata();
                IntList indexed = new IntList();
                indexed.setPos(metadata.getColumnCount());

                for (String columnName : columnNames) {
                    int i = metadata.getColumnIndex(columnName);
                    indexed.setQuick(i, 1);

                    assertTrue("Column " + columnName + " should be indexed!", metadata.isColumnIndexed(i));
                }

                for (int i = 0, len = indexed.size(); i < len; i++) {
                    if (indexed.getQuick(i) == 0) {
                        String columnName = metadata.getColumnName(i);
                        assertFalse("Column " + columnName + " shouldn't be indexed!", metadata.isColumnIndexed(i));
                    }
                }
            }
        });
    }

    private void assertPartitionAndTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            try (TableReader reader = engine.getReader("tab")) {
                assertEquals(PartitionBy.MONTH, reader.getPartitionedBy());
                assertEquals(1, reader.getMetadata().getTimestampIndex());
            }
        });
    }

    private void assertSymbolParameters(SymbolParameters parameters) throws Exception {
        engine.clear();
        assertMemoryLeak(() -> {
            try (TableReader reader = engine.getReader("tab")) {
                if (parameters.symbolCapacity != null) {
                    assertEquals(parameters.symbolCapacity.intValue(), reader.getSymbolMapReader(1).getSymbolCapacity());
                }
                assertEquals(parameters.isCached, reader.getSymbolMapReader(1).isCached());
                assertEquals(parameters.isIndexed, reader.getMetadata().isColumnIndexed(1));
                if (parameters.indexBlockCapacity != null) {
                    assertEquals(parameters.indexBlockCapacity.intValue(), reader.getMetadata().getIndexValueBlockCapacity(1));
                }
            }
        });
    }

    private void assertUnsupportedIndexType(String sql, int position) throws Exception {
        assertMemoryLeak(() -> {
            try {
                execute(sql, sqlExecutionContext);
                fail();
            } catch (SqlException e) {
                assertEquals(position, e.getPosition());
                TestUtils.assertContains(e.getFlyweightMessage(), "indexes are supported only for SYMBOL columns: x");
            }
        });
    }

    private void assertWalEnabled(boolean isWalEnabled) throws Exception {
        assertMemoryLeak(() -> {
            try (TableReader reader = engine.getReader("x")) {
                assertEquals(isWalEnabled, reader.getMetadata().isWalEnabled());
            }
        });
    }

    private void assertWithClauseParameters(int maxUncommittedRows, int o3MaxLag) throws Exception {
        assertMemoryLeak(() -> {
            try (TableReader reader = engine.getReader("x")) {
                assertEquals(o3MaxLag, reader.getMetadata().getO3MaxLag());
                assertEquals(maxUncommittedRows, reader.getMetadata().getMaxUncommittedRows());
            }
        });
    }

    private void createTableLike(boolean isWalEnabled) throws Exception {
        String walParameterValue = isWalEnabled ? "WAL" : "BYPASS WAL";
        execute("create table y (s2 symbol, ts TIMESTAMP) timestamp(ts) PARTITION BY DAY " + walParameterValue);
        execute("create table x (like y)");
        assertQuery("select * from x")
                .noLeakCheck()
                .expectSize()
                .timestamp("ts")
                .returns("s2\tts\n");
        assertWalEnabled(isWalEnabled);
    }

    private String getColumnDefinitions(String[][] columnTypes) {
        StringBuilder result = new StringBuilder();
        for (String[] arr : columnTypes) {
            result.append(arr[0]).append(" ").append(arr[1]).append(",");
        }
        result = new StringBuilder(result.substring(0, result.length() - 1));
        return result.toString();
    }

    private void testCreateTableLikeTableWithCachedSymbol(boolean isSymbolCached) throws Exception {
        String symbolCacheParameterValue = isSymbolCached ? "CACHE" : "NOCACHE";

        execute(
                "create table x (" +
                        "a INT," +
                        "y SYMBOL " + symbolCacheParameterValue + "," +
                        "t timestamp) timestamp(t) partition by MONTH"
        );
        execute("create table tab ( like x)");
        assertQuery("select * from tab")
                .noLeakCheck()
                .expectSize()
                .timestamp("t")
                .returns("a\ty\tt\n");
        SymbolParameters parameters = new SymbolParameters(null, isSymbolCached, false, null);
        assertSymbolParameters(parameters);
    }

    private record SymbolParameters(Integer symbolCapacity, boolean isCached, boolean isIndexed,
                                    Integer indexBlockCapacity) {
    }
}
