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
import io.questdb.cairo.EntryUnavailableException;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.PartitionBy;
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
    public void testCreateTableArrayWithMismatchedBrackets() throws Exception {
        assertMemoryLeak(() -> {
            assertException("create table x (arr double[);", 26, "syntax error at column type definition, expected array type: 'DOUBLE[]...', but found: 'double[)'");
            assertException("create table x (arr double[][);", 28, "syntax error at column type definition, expected array type: 'DOUBLE[][]...', but found: 'double[][)'");
            assertException("create table x (arr double]);", 16, "arr has an unmatched `]` - were you trying to define an array?");
            assertException("create table x (arr double[]]);", 16, "arr has an unmatched `]` - were you trying to define an array?");
        });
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
    public void testCreateTableAsSelectWaitsForNonWalDropOfSameName() throws Exception {
        assertCreateWaitsForNonWalDropOfSameName(
                "CREATE TABLE t AS (SELECT 7 x, 'ctas'::SYMBOL s FROM long_sequence(1))",
                """
                        x\ts
                        7\tctas
                        1\tnew
                        """
        );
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
    public void testCreateTableFailsAsBusyWhileNonWalDropHoldsPools() throws Exception {
        assertCreateFailsAsBusyWhileNonWalDropHoldsPools("CREATE TABLE t (x INT)", 13, false);
    }

    @Test
    public void testCreateTableFailsAsBusyWhileRoleSwitchWaits() throws Exception {
        assertCreateFailsAsBusyWhileNonWalDropHoldsPools("CREATE TABLE t (x INT)", 13, true);
    }

    @Test
    public void testCreateTableFailsWhenOtherTableDirIsItsLockFile() throws Exception {
        // The lock file of the non-WAL table t is t.lock in the database root, which is the directory
        // of the non-WAL table t.lock when table directory names are not mangled, as on the server. No
        // attempt can lock it, so the create fails at once, and not as busy, which HTTP /exec retries.
        configOverrideMangleTableDirNames(false);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE \"t.lock\" (x INT)");
            final String error = "cannot lock table [table=t, lockFile=t.lock, reason=missing or owned by other process]";
            assertExceptionNoLeakCheck("CREATE TABLE t (x INT)", 13, "Could not create table, " + error);
            // not a success without a table
            assertExceptionNoLeakCheck("CREATE TABLE IF NOT EXISTS t (x INT)", 27, "Could not create table, " + error);
            assertExceptionNoLeakCheck("CREATE TABLE t AS (SELECT 1 x FROM long_sequence(1))", 13, error);
            assertNull(engine.getTableTokenIfExists("t"));

            // the create gave the name back
            execute("DROP TABLE \"t.lock\"");
            execute("CREATE TABLE t (x INT)");
            assertQuery("SELECT * FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("x\n");
        });
    }

    @Test
    public void testCreateTableFailsWhenRegistryHoldsItsLockFile() throws Exception {
        // The table name registry holds tables.d.lock in the database root for the life of the engine,
        // the lock file of the non-WAL table tables.d when table directory names are not mangled.
        configOverrideMangleTableDirNames(false);
        assertMemoryLeak(() -> {
            assertExceptionNoLeakCheck(
                    "CREATE TABLE \"tables.d\" (x INT)",
                    13,
                    "Could not create table, cannot lock table [table=tables.d, lockFile=tables.d.lock, reason=missing or owned by other process]"
            );
            assertNull(engine.getTableTokenIfExists("tables.d"));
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
    public void testCreateTableIfNotExistsFailsAsBusyWhileNonWalDropHoldsPools() throws Exception {
        // not a success without a table
        assertCreateFailsAsBusyWhileNonWalDropHoldsPools("CREATE TABLE IF NOT EXISTS t (x INT)", 27, false);
    }

    @Test
    public void testCreateTableIfNotExistsWaitsForNonWalDropOfSameName() throws Exception {
        assertCreateWaitsForNonWalDropOfSameName(
                "CREATE TABLE IF NOT EXISTS t (x INT, s SYMBOL)",
                """
                        x\ts
                        1\tnew
                        """
        );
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
    public void testCreateTableLikeWaitsForNonWalDropOfSameName() throws Exception {
        assertCreateWaitsForNonWalDropOfSameName(
                "CREATE TABLE t (LIKE src)",
                """
                        x\ts
                        1\tnew
                        """
        );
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
    public void testCreateTableRacingCreateOfSameNameFailsAsExisting() throws Exception {
        // a create in progress holds the name: the error says that the table exists, not that it is busy
        assertMemoryLeak(() -> {
            final long firstThreadId = Thread.currentThread().threadId();
            final AtomicBoolean isSecondCreateRun = new AtomicBoolean();
            final AtomicReference<Throwable> secondCreateError = new AtomicReference<>();
            final PoolListener previousListener = engine.getPoolListener();
            engine.setPoolListener((factoryType, thread, tableToken, event, segment, position) -> {
                if (previousListener != null) {
                    previousListener.onEvent(factoryType, thread, tableToken, event, segment, position);
                }
                if (thread == firstThreadId
                        && factoryType == PoolListener.SRC_TABLE_METADATA
                        && event == PoolListener.EV_LOCK_SUCCESS
                        && tableToken != null
                        && "t".equals(tableToken.getTableName())
                        && isSecondCreateRun.compareAndSet(false, true)) {
                    // the first create holds the name while it locks the pools of the table directory
                    final Thread second = new Thread(() -> {
                        try (SqlExecutionContext context = TestUtils.createSqlExecutionCtx(engine)) {
                            execute("CREATE TABLE t (y LONG)", context);
                        } catch (Throwable th) {
                            secondCreateError.set(th);
                        } finally {
                            Path.clearThreadLocals();
                        }
                    }, "second-create");
                    second.start();
                    try {
                        second.join();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            });
            try {
                execute("CREATE TABLE t (x INT)");
            } finally {
                engine.setPoolListener(previousListener);
            }
            assertTrue("the second create did not run", isSecondCreateRun.get());
            final Throwable e = secondCreateError.get();
            assertTrue("expected the name to be taken, got: " + e, e instanceof SqlException);
            TestUtils.assertEquals("table already exists", ((SqlException) e).getFlyweightMessage());
            assertEquals(13, ((SqlException) e).getPosition());
            assertQuery("SELECT * FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("x\n");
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
    public void testCreateTableWaitsForNonWalDropOfSameName() throws Exception {
        assertCreateWaitsForNonWalDropOfSameName(
                "CREATE TABLE t (x INT, s SYMBOL)",
                """
                        x\ts
                        1\tnew
                        """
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

    /**
     * Drops the non-WAL table t, and runs createSql on another thread at the moment the DROP has
     * given the name back and still holds the pools of the table directory, which the next non-WAL
     * table of the name reuses. The DROP releases the pools once the create met them busy
     * dropResumeBusyAttemptCount times or, with 0, once the create ended. With isCreateFenced, the
     * create holds the role-switch read lock, as pg-wire and HTTP run DDL, and a role switch asks
     * for the write lock once the create met the busy pools: the switch must get it. Counts the
     * attempts of the create that met the busy pools, and returns the error of the create, or null.
     */
    private static Throwable createWhileNonWalDropHoldsPools(
            String createSql,
            int dropResumeBusyAttemptCount,
            boolean isCreateFenced,
            AtomicInteger busyAttemptCount
    ) throws Exception {
        final TableToken droppedToken = engine.verifyTableName("t");
        assertFalse(droppedToken.isWal());
        final long dropThreadId = Thread.currentThread().threadId();
        final CountDownLatch nameReleasedLatch = new CountDownLatch(1);
        final CountDownLatch createBusyLatch = new CountDownLatch(1);
        final CountDownLatch dropResumeLatch = new CountDownLatch(1);
        final AtomicBoolean isDropPaused = new AtomicBoolean();
        final AtomicBoolean isDropResumedInTime = new AtomicBoolean();
        final AtomicBoolean isRoleSwitchLocked = new AtomicBoolean();
        final AtomicReference<Throwable> createError = new AtomicReference<>();
        final AtomicReference<Throwable> roleSwitchError = new AtomicReference<>();
        final Thread creator = new Thread(() -> {
            try (SqlExecutionContext context = TestUtils.createSqlExecutionCtx(engine)) {
                assertTrue("the DROP did not give the name back", nameReleasedLatch.await(30, TimeUnit.SECONDS));
                if (isCreateFenced) {
                    final Lock readLock = engine.getRoleSwitchReadLock();
                    readLock.lock();
                    try {
                        execute(createSql, context);
                    } finally {
                        readLock.unlock();
                    }
                } else {
                    execute(createSql, context);
                }
            } catch (Throwable th) {
                createError.set(th);
            } finally {
                dropResumeLatch.countDown();
                Path.clearThreadLocals();
            }
        }, "creator");
        // the role switch, such as a demote, waits for the read lock of the fenced create
        final Thread roleSwitch = isCreateFenced ? new Thread(() -> {
            try {
                assertTrue("the create did not meet the busy pools", createBusyLatch.await(30, TimeUnit.SECONDS));
                final Lock writeLock = engine.getRoleSwitchWriteLock();
                // shorter than the wait of the DROP for the create, so that a create that keeps
                // trying fails on the role switch
                if (writeLock.tryLock(10, TimeUnit.SECONDS)) {
                    isRoleSwitchLocked.set(true);
                    writeLock.unlock();
                }
            } catch (Throwable th) {
                roleSwitchError.set(th);
            }
        }, "role-switch") : null;
        final long creatorThreadId = creator.threadId();
        final PoolListener previousListener = engine.getPoolListener();
        engine.setPoolListener((factoryType, thread, tableToken, event, segment, position) -> {
            if (previousListener != null) {
                previousListener.onEvent(factoryType, thread, tableToken, event, segment, position);
            }
            if (tableToken == null || !droppedToken.getDirName().equals(tableToken.getDirName())) {
                return;
            }
            if (thread == creatorThreadId && event == PoolListener.EV_LOCK_BUSY) {
                final int attemptCount = busyAttemptCount.incrementAndGet();
                if (attemptCount == 1) {
                    createBusyLatch.countDown();
                }
                if (attemptCount == dropResumeBusyAttemptCount) {
                    dropResumeLatch.countDown();
                }
            } else if (thread == dropThreadId
                    && factoryType == PoolListener.SRC_READER
                    && event == PoolListener.EV_UNLOCKED
                    && engine.getTableTokenIfExists("t") == null
                    && isDropPaused.compareAndSet(false, true)) {
                // The DROP releases the reader pool first and the table metadata pool, which a
                // create locks first, last: pause it in between.
                nameReleasedLatch.countDown();
                try {
                    isDropResumedInTime.set(dropResumeLatch.await(30, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        });
        creator.start();
        if (roleSwitch != null) {
            roleSwitch.start();
        }
        try {
            execute("DROP TABLE t");
        } finally {
            engine.setPoolListener(previousListener);
            // the create must not wait for a DROP that failed before it gave the name back
            nameReleasedLatch.countDown();
            creator.join();
            if (roleSwitch != null) {
                // the role switch must not wait for a create that never met the busy pools
                createBusyLatch.countDown();
                roleSwitch.join();
            }
        }
        assertTrue("the DROP did not pause after it gave the name back", isDropPaused.get());
        if (roleSwitch != null) {
            if (roleSwitchError.get() != null) {
                throw new AssertionError("the role switch failed", roleSwitchError.get());
            }
            assertTrue("the role switch did not get the write lock", isRoleSwitchLocked.get());
            assertEquals(0, engine.getRoleSwitchReadLockCount());
        }
        assertTrue("the create neither met the busy pools nor ended", isDropResumedInTime.get());
        return createError.get();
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

    // While a non-WAL DROP of the same name holds the pools of the table directory, the create tries
    // again until its spin lock timeout, sleeping between attempts, then fails as busy at the name of
    // the table, which it gives back. A fenced create, which holds the role-switch read lock, gives up
    // as soon as a role switch waits for the write lock instead.
    private void assertCreateFailsAsBusyWhileNonWalDropHoldsPools(
            String createSql,
            int tableNamePosition,
            boolean isCreateFenced
    ) throws Exception {
        // The create gives up after 100 ms instead of the 5 s of the test configuration. A fenced
        // create would try for a minute: only the role switch ends its attempts in time.
        spinLockTimeout = isCreateFenced ? 60_000 : 100;
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT)");
            final AtomicInteger busyAttemptCount = new AtomicInteger();
            final long startMillis = configuration.getMillisecondClock().getTicks();
            final Throwable createError = createWhileNonWalDropHoldsPools(createSql, 0, isCreateFenced, busyAttemptCount);
            assertTrue("expected a busy error, got: " + createError, createError instanceof EntryUnavailableException);
            final CairoException e = (CairoException) createError;
            TestUtils.assertEquals("table busy [reason=busyTableReaderMetaPool]", e.getFlyweightMessage());
            assertEquals(tableNamePosition, e.getPosition());
            if (!isCreateFenced) {
                // the create tried again until the spin lock timeout passed on the clock of the engine
                final long waitMillis = configuration.getMillisecondClock().getTicks() - startMillis;
                assertTrue("the create gave up after " + waitMillis + " ms", waitMillis >= spinLockTimeout);
                // Each failed attempt logs an error, so the create sleeps between attempts, 1 ms first and
                // twice as long each time up to 32 ms: about 9 attempts in 100 ms, where a spin makes thousands.
                final int attemptCount = busyAttemptCount.get();
                assertTrue("attempts: " + attemptCount, attemptCount > 1 && attemptCount <= 20);
            }
            assertNull(engine.getTableTokenIfExists("t"));

            execute(createSql);
            assertQuery("SELECT * FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("x\n");
        });
    }

    // A create of a non-WAL table that races a non-WAL DROP of the same name waits for the DROP to
    // release the pools of the table directory, then creates the table.
    private void assertCreateWaitsForNonWalDropOfSameName(String createSql, String expectedRows) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE src (x INT, s SYMBOL)");
            execute("CREATE TABLE t (x INT, s SYMBOL)");
            execute("INSERT INTO t VALUES (42, 'dropped')");
            final AtomicInteger busyAttemptCount = new AtomicInteger();
            // The DROP releases the pools at the 5th attempt of the create, some 15 ms in: a create
            // that gives up before its spin lock timeout fails.
            final Throwable createError = createWhileNonWalDropHoldsPools(createSql, 5, false, busyAttemptCount);
            if (createError != null) {
                throw new AssertionError("the create failed", createError);
            }
            assertTrue("busy attempts: " + busyAttemptCount.get(), busyAttemptCount.get() >= 5);
            assertFalse(engine.verifyTableName("t").isWal());

            // a new table, without the rows of the dropped one
            execute("INSERT INTO t VALUES (1, 'new')");
            assertQuery("SELECT * FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expectedRows);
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
