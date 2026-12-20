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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.MetadataCacheWriter;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableFlagResolverImpl;
import io.questdb.cairo.TableNameRegistryRO;
import io.questdb.cairo.TableNameRegistryStore;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriteMode;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.mig.EngineMigration;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCMARW;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.griffin.SqlException;
import io.questdb.std.Chars;
import io.questdb.std.LowerCaseCharSequenceIntHashMap;
import io.questdb.std.MemoryTag;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

public class DeltaTableModeTest extends AbstractCairoTest {
    private static int providerCalls;
    private static boolean rejectMetadataReads;

    @BeforeClass
    public static void setUpStatic() throws Exception {
        engineFactory = configuration -> new CairoEngine(configuration) {
            @Override
            public TableMetadata getTableMetadata(TableToken token, long desiredVersion) {
                Assert.assertFalse("writer routing opened a metadata reader", rejectMetadataReads);
                return super.getTableMetadata(token, desiredVersion);
            }

            @Override
            public boolean isDeltaTableSupported() {
                return true;
            }

            @Override
            protected TableWriterAPI createDeltaTableWriter(TableToken token, String reason) {
                Assert.assertTrue("provider must receive the current Delta token", token.isDelta());
                providerCalls++;
                return super.createDeltaTableWriter(token, reason);
            }
        };
        AbstractCairoTest.setUpStatic();
    }

    @Test
    public void testCheckpointRefusesDeltaAndMigrationPreservesVersion() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createDelta();
            EngineMigration.migrateEngineTo(engine, ColumnType.VERSION, ColumnType.MIGRATION_VERSION, true);
            assertMeta(token, TableUtils.META_FORMAT_VERSION_DELTA, TableWriteMode.DELTA_RUNS);
            final java.nio.file.Path sentinel = java.nio.file.Path.of(
                    configuration.getCheckpointRoot().toString(), configuration.getDbDirectory().toString(), "existing-checkpoint");
            Files.createDirectories(sentinel.getParent());
            Files.writeString(sentinel, "keep");
            final CairoException error = Assert.assertThrows(CairoException.class, () -> execute("CHECKPOINT CREATE"));
            TestUtils.assertContains(error.getFlyweightMessage(), "checkpoint and backup are not supported for Delta tables");
            // Refused before an existing checkpoint is replaced.
            Assert.assertEquals("keep", Files.readString(sentinel));
            Assert.assertFalse(engine.getCheckpointStatus().isInProgress());
            assertMeta(token, TableUtils.META_FORMAT_VERSION_DELTA, TableWriteMode.DELTA_RUNS);
        });
    }

    @Test
    public void testDropRacingReplaceTableTokenDoesNotResurrectDroppedName() throws Exception {
        assertMemoryLeak(() -> {
            for (int iter = 0; iter < 50; iter++) {
                final String name = "race_drop_replace_" + iter;
                execute("CREATE TABLE " + name + " (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final TableToken token = engine.verifyTableName(name);
                final CountDownLatch ready = new CountDownLatch(2);
                final CountDownLatch start = new CountDownLatch(1);
                final AtomicReference<Throwable> failure = new AtomicReference<>();
                final Thread dropper = new Thread(() -> {
                    ready.countDown();
                    try {
                        start.await();
                        engine.getTableNameRegistry().dropTable(token);
                    } catch (Throwable th) {
                        failure.compareAndSet(null, th);
                    } finally {
                        Path.clearThreadLocals();
                    }
                });
                final Thread replacer = new Thread(() -> {
                    ready.countDown();
                    try {
                        start.await();
                        try {
                            engine.getTableNameRegistry().replaceTableToken(token.withDelta());
                        } catch (CairoException expected) {
                            Assert.assertTrue(expected.isTableDoesNotExist());
                        }
                    } catch (Throwable th) {
                        failure.compareAndSet(null, th);
                    } finally {
                        Path.clearThreadLocals();
                    }
                });
                dropper.start();
                replacer.start();
                ready.await();
                start.countDown();
                dropper.join(10_000);
                replacer.join(10_000);
                Assert.assertFalse("dropper thread hung", dropper.isAlive());
                Assert.assertFalse("replacer thread hung", replacer.isAlive());
                if (failure.get() != null) {
                    throw new AssertionError("race iteration " + iter + " failed", failure.get());
                }
                Assert.assertNull("dropped table must not remain live in registry", engine.getTableTokenIfExists(name));
                Assert.assertNull("dropped table dir must not remain live in reverse map", engine.getTableTokenByDirName(token.getDirName()));
            }
            Assert.assertTrue(engine.reloadTableNames());
            for (int iter = 0; iter < 50; iter++) {
                Assert.assertNull(engine.getTableTokenIfExists("race_drop_replace_" + iter));
            }
        });
    }

    @Test
    public void testLegacyRegistryKeepsWalTokenWhenMetaMissingOrZeroed() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_broken (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE t_healthy (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken broken = engine.verifyTableName("t_broken");
            final TableToken healthy = engine.verifyTableName("t_healthy");
            final java.nio.file.Path meta = java.nio.file.Path.of(root, broken.getDirName(), TableUtils.META_FILE_NAME);
            final java.nio.file.Path backup = java.nio.file.Path.of(root, broken.getDirName(), "_meta.bak");
            final byte[] originalMeta = Files.readAllBytes(meta);

            // 1. Missing _meta (crash between _meta -> _meta.prev and _meta.swp -> _meta): keep WAL token.
            replaceRegistryFlags(broken, 0);
            Files.move(meta, backup);
            try {
                Assert.assertTrue(engine.reloadTableNames());
                final TableToken reloaded = engine.verifyTableName("t_broken");
                Assert.assertEquals(broken, reloaded);
                Assert.assertFalse(reloaded.isDelta());
                Assert.assertEquals(healthy, engine.verifyTableName("t_healthy"));
            } finally {
                Files.move(backup, meta);
            }

            // 2. Truncated _meta: keep WAL token.
            replaceRegistryFlags(broken, 0);
            Files.write(meta, new byte[10]);
            try {
                Assert.assertTrue(engine.reloadTableNames());
                final TableToken reloaded = engine.verifyTableName("t_broken");
                Assert.assertEquals(broken, reloaded);
                Assert.assertFalse(reloaded.isDelta());
            } finally {
                Files.write(meta, originalMeta);
            }

            // 3. Zeroed _meta (NOSYNC power loss): keep WAL token.
            replaceRegistryFlags(broken, 0);
            Files.write(meta, new byte[originalMeta.length]);
            try {
                Assert.assertTrue(engine.reloadTableNames());
                final TableToken reloaded = engine.verifyTableName("t_broken");
                Assert.assertEquals(broken, reloaded);
                Assert.assertFalse(reloaded.isDelta());
            } finally {
                Files.write(meta, originalMeta);
            }

            // 4. Unknown _meta format version: keep WAL token (exercises CairoException catch).
            replaceRegistryFlags(broken, 0);
            final byte[] unknownVersionMeta = originalMeta.clone();
            ByteBuffer.wrap(unknownVersionMeta).order(ByteOrder.LITTLE_ENDIAN)
                    .putInt((int) TableUtils.META_OFFSET_VERSION, TableUtils.META_FORMAT_VERSION_DELTA + 10);
            Files.write(meta, unknownVersionMeta);
            try {
                Assert.assertTrue(engine.reloadTableNames());
                final TableToken reloaded = engine.verifyTableName("t_broken");
                Assert.assertEquals(broken, reloaded);
                Assert.assertFalse(reloaded.isDelta());
            } finally {
                Files.write(meta, originalMeta);
            }

            // 5. Readable _meta with a mismatched table ID must still fail closed.
            replaceRegistryFlags(broken, 0);
            final byte[] wrongIdMeta = originalMeta.clone();
            ByteBuffer.wrap(wrongIdMeta).order(ByteOrder.LITTLE_ENDIAN)
                    .putInt((int) TableUtils.META_OFFSET_TABLE_ID, broken.getTableId() + 99);
            Files.write(meta, wrongIdMeta);
            try {
                assertRefused(engine::reloadTableNames, "invalid legacy table registry identity");
            } finally {
                Files.write(meta, originalMeta);
            }
        });
    }

    @Test
    public void testRenameRacingReplaceTableTokenPreservesDeltaFlag() throws Exception {
        assertMemoryLeak(() -> {
            for (int iter = 0; iter < 50; iter++) {
                final String oldName = "race_ren_old_" + iter;
                final String newName = "race_ren_new_" + iter;
                execute("CREATE TABLE " + oldName + " (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final TableToken token = engine.verifyTableName(oldName);
                final CountDownLatch ready = new CountDownLatch(2);
                final CountDownLatch start = new CountDownLatch(1);
                final AtomicReference<Throwable> failure = new AtomicReference<>();
                final Thread renamer = new Thread(() -> {
                    ready.countDown();
                    try {
                        start.await();
                        engine.getTableNameRegistry().rename(oldName, newName, token);
                    } catch (Throwable th) {
                        failure.compareAndSet(null, th);
                    } finally {
                        Path.clearThreadLocals();
                    }
                });
                final Thread replacer = new Thread(() -> {
                    ready.countDown();
                    try {
                        start.await();
                        try {
                            engine.getTableNameRegistry().replaceTableToken(token.withDelta());
                        } catch (CairoException expected) {
                            Assert.assertTrue(expected.isTableDoesNotExist());
                        }
                    } catch (Throwable th) {
                        failure.compareAndSet(null, th);
                    } finally {
                        Path.clearThreadLocals();
                    }
                });
                renamer.start();
                replacer.start();
                ready.await();
                start.countDown();
                renamer.join(10_000);
                replacer.join(10_000);
                Assert.assertFalse("renamer thread hung", renamer.isAlive());
                Assert.assertFalse("replacer thread hung", replacer.isAlive());
                if (failure.get() != null) {
                    throw new AssertionError("rename race iteration " + iter + " failed", failure.get());
                }
                final TableToken live = engine.verifyTableName(newName);
                if (live.isDelta()) {
                    Assert.assertTrue(engine.reloadTableNames());
                    Assert.assertTrue("Delta flag lost on reload after rename race", engine.verifyTableName(newName).isDelta());
                }
            }
            // Deterministic ordering: replaceTableToken completes before rename(oldToken, newToken) with stale WAL tokens.
            execute("CREATE TABLE race_det_old (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken staleOld = engine.verifyTableName("race_det_old");
            final TableToken staleAlias = engine.getTableNameRegistry().addTableAlias("race_det_new", staleOld);
            Assert.assertFalse(staleAlias.isDelta());
            engine.getTableNameRegistry().replaceTableToken(staleOld.withDelta());
            engine.getTableNameRegistry().rename(staleOld, staleAlias);
            Assert.assertTrue(engine.verifyTableName("race_det_new").isDelta());
            Assert.assertTrue(engine.reloadTableNames());
            Assert.assertTrue(engine.verifyTableName("race_det_new").isDelta());
        });
    }

    @Test
    public void testNativeTtlRefusesDeltaCreationAndConversion() throws Exception {
        assertMemoryLeak(() -> {
            final SqlException createError = Assert.assertThrows(SqlException.class, () -> execute(
                    "CREATE TABLE rejected (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY TTL 1 DAY DELTA"));
            TestUtils.assertContains(createError.getFlyweightMessage(), "TTL is not supported for Delta tables");
            Assert.assertNull(engine.getTableTokenIfExists("rejected"));

            execute("CREATE TABLE original (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY TTL 1 DAY WAL");
            final TableToken token = engine.verifyTableName("original");
            assertRefused(() -> engine.getDeltaTableCoordinator().validateSwitch(token), "TTL is not supported for Delta tables");
            Assert.assertEquals(0, engine.getTableSequencerAPI().lastTxn(token));
            Assert.assertFalse(engine.verifyTableName("original").isDelta());
        });
    }

    @Test
    public void testCreateReopenAndMetadataRewrite() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createDelta();
            Assert.assertTrue(token.isWal());
            Assert.assertTrue(token.isDelta());
            Assert.assertEquals(TableToken.Type.TABLE, token.getType());
            assertEmptyDelta(token);
            assertMeta(token, TableUtils.META_FORMAT_VERSION_DELTA, TableWriteMode.DELTA_RUNS);
            try (TableReader reader = engine.getReader(token)) {
                Assert.assertEquals(0, reader.getTxn());
                Assert.assertEquals(0, reader.getTxFile().getSeqTxn());
                Assert.assertEquals(0, reader.getPartitionCount());
            }
            try (TableReader pinned = engine.getReader(token); TableWriter writer = engine.getWriter(token, "test metadata preservation")) {
                writer.setMetaMaxUncommittedRows(42);
                writer.addColumn("extra", ColumnType.LONG, sqlExecutionContext.getSecurityContext());
                Assert.assertTrue(pinned.reload());
                Assert.assertEquals(TableWriteMode.DELTA_RUNS, pinned.getMetadata().getWriteMode());
                Assert.assertEquals(TableWriteMode.DELTA_RUNS, writer.getMetadata().getWriteMode());
                assertRefused(() -> writer.newRow(0), "native row writes are not supported");
            }
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            assertEmptyDelta(token);
            assertMeta(token, TableUtils.META_FORMAT_VERSION_DELTA, TableWriteMode.DELTA_RUNS);
            try (TableReader reader = engine.getReader(token)) {
                Assert.assertEquals(TableWriteMode.DELTA_RUNS, reader.getMetadata().getWriteMode());
                Assert.assertEquals(42, reader.getMetadata().getMaxUncommittedRows());
                Assert.assertEquals(3, reader.getMetadata().getColumnCount());
            }
            try (CairoEngine reopened = new CairoEngine(configuration)) {
                TableToken reopenedToken = reopened.verifyTableName("d");
                Assert.assertTrue(reopened.isDeltaTable(reopenedToken));
                try (TableReader reader = reopened.getReader(reopenedToken)) {
                    Assert.assertEquals(TableWriteMode.DELTA_RUNS, reader.getMetadata().getWriteMode());
                    Assert.assertEquals(0, reader.size());
                }
                assertRefused(() -> reopened.getTableWriterAPI(reopenedToken, "test"), "Delta table writer is not available");
            }
        });
    }

    @Test
    public void testDropRecreateCannotRouteUsingPreviousIdentity() throws Exception {
        assertMemoryLeak(() -> {
            TableToken previous = createDelta();
            Assert.assertTrue(engine.isDeltaTable(previous));
            execute("DROP TABLE d");
            execute("CREATE TABLE d (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            TableToken current = engine.verifyTableName("d");
            Assert.assertNotEquals(previous, current);
            Assert.assertFalse(engine.isDeltaTable(current));
            Assert.assertThrows(TableReferenceOutOfDateException.class, () -> engine.isDeltaTable(previous));
            try (TableWriterAPI writer = engine.getTableWriterAPI(current, "test")) {
                Assert.assertTrue(writer instanceof WalWriter);
            }
        });
    }

    @Test
    public void testInvalidMetadataAndLegacyReservedBytes() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE w (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            TableToken token = engine.verifyTableName("w");
            engine.releaseAllReaders();
            try (Path path = new Path(); MemoryCMARW mem = Vm.getCMARWInstance()) {
                path.of(configuration.getDbRoot()).concat(token).concat(TableUtils.META_FILE_NAME);
                mem.smallFile(configuration.getFilesFacade(), path.$(), MemoryTag.MMAP_DEFAULT);
                mem.putInt(TableUtils.META_OFFSET_WRITE_MODE, 987654);
                TableUtils.validateMeta(path, mem, new LowerCaseCharSequenceIntHashMap(), ColumnType.VERSION);
                Assert.assertEquals(TableWriteMode.WAL_SEGMENTS, TableUtils.getWriteMode(mem));
                mem.putInt(TableUtils.META_OFFSET_VERSION, TableUtils.META_FORMAT_VERSION_DELTA);
                assertRefused(() -> TableUtils.validateMeta(path, mem, new LowerCaseCharSequenceIntHashMap(), ColumnType.VERSION), "invalid Delta table metadata");
                mem.putInt(TableUtils.META_OFFSET_WRITE_MODE, TableWriteMode.DELTA_RUNS);
                TableUtils.validateMeta(path, mem, new LowerCaseCharSequenceIntHashMap(), ColumnType.VERSION);
                assertRefused(() -> TableUtils.validateMetaVersion(path, mem, TableUtils.META_OFFSET_VERSION, ColumnType.VERSION, ColumnType.MAX_STORAGE_VERSION), "metadata version does not match");
                mem.putBool(TableUtils.META_OFFSET_WAL_ENABLED, false);
                assertRefused(() -> TableUtils.validateMeta(path, mem, new LowerCaseCharSequenceIntHashMap(), ColumnType.VERSION), "invalid Delta table metadata");
                mem.putBool(TableUtils.META_OFFSET_WAL_ENABLED, true);
                mem.putInt(TableUtils.META_OFFSET_PARTITION_BY, PartitionBy.NONE);
                assertRefused(() -> TableUtils.validateMeta(path, mem, new LowerCaseCharSequenceIntHashMap(), ColumnType.VERSION), "invalid Delta table metadata");
                mem.putInt(TableUtils.META_OFFSET_PARTITION_BY, PartitionBy.DAY);
                mem.putInt(TableUtils.META_OFFSET_VERSION, TableUtils.META_FORMAT_VERSION_DELTA + 1);
                assertRefused(() -> TableUtils.validateMeta(path, mem, new LowerCaseCharSequenceIntHashMap(), ColumnType.VERSION), "metadata version does not match");
                mem.putInt(TableUtils.META_OFFSET_VERSION, ColumnType.VERSION);
            }
            try (TableReader reader = engine.getReader(token)) {
                Assert.assertEquals(TableWriteMode.WAL_SEGMENTS, reader.getMetadata().getWriteMode());
            }
        });
    }

    @Test
    public void testInvalidStructureRejectedBeforeFiles() throws Exception {
        assertMemoryLeak(() -> {
            TableModel unknown = new TableModel(configuration, "invalid", PartitionBy.DAY) {
                @Override
                public int getWriteMode() {
                    return 2;
                }
            };
            unknown.timestamp().wal();
            assertRefused(() -> createThroughEngine(unknown), "unsupported table write mode");
            Assert.assertNull(engine.getTableTokenIfExists("invalid"));
            TableModel nonWal = new TableModel(configuration, "invalid", PartitionBy.DAY) {
                @Override
                public int getWriteMode() {
                    return TableWriteMode.DELTA_RUNS;
                }
            };
            nonWal.timestamp().noWal();
            assertRefused(() -> createThroughEngine(nonWal), "Delta tables require WAL sequencing");
            Assert.assertNull(engine.getTableTokenIfExists("invalid"));
        });
    }

    @Test
    public void testMissingOrMismatchedCacheUsesTokenWithoutMetadata() throws Exception {
        assertMemoryLeak(() -> {
            TableToken delta = createDelta();
            execute("CREATE TABLE w (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            TableToken wal = engine.verifyTableName("w");
            try (MetadataCacheWriter cache = engine.getMetadataCache().writeLock()) {
                cache.clearCache();
            }
            Assert.assertTrue(engine.isDeltaTable(delta));
            Assert.assertFalse(engine.isDeltaTable(wal));
            // Simulate the cache being behind the registry while two names are being exchanged.
            try (MetadataCacheWriter cache = engine.getMetadataCache().writeLock()) {
                cache.hydrateTable(wal);
                cache.renameTable(wal, wal.renamed("d"));
            }
            rejectMetadataReads = true;
            try {
                Assert.assertTrue(engine.isDeltaTable(delta));
                Assert.assertFalse(engine.isDeltaTable(wal));
                assertRefused(() -> engine.getTableWriterAPI(delta, "test"), "Delta table writer is not available");
                assertRefused(() -> engine.getTableWriterAPI("d", "test"), "Delta table writer is not available");
                assertRefused(() -> engine.getWalWriter(delta), "WAL writers are not supported");
            } finally {
                rejectMetadataReads = false;
            }
        });
    }

    @Test
    public void testRegistryDiscoveryPreservesDeltaMode() throws Exception {
        assertMemoryLeak(() -> {
            TableToken delta = createDelta();
            engine.closeNameRegistry();
            Files.delete(java.nio.file.Path.of(root, "tables.d.0"));
            Assert.assertTrue(engine.reloadTableNames());
            assertTokenAndModeEquals(delta, engine.verifyTableName("d"));
            assertRefused(() -> engine.getWalWriter(delta), "WAL writers are not supported");
        });
    }

    @Test
    public void testRegistryDiscoveryAllowsUnknownMetaVersionOnBypassWalTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ok_tbl (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE bad_ver (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            TableToken badToken = engine.verifyTableName("bad_ver");
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            engine.closeNameRegistry();
            Files.deleteIfExists(java.nio.file.Path.of(root, "tables.d.0"));
            try (Path path = new Path(); MemoryCMARW mem = Vm.getCMARWInstance()) {
                path.of(root).concat(badToken).concat(TableUtils.META_FILE_NAME);
                mem.smallFile(configuration.getFilesFacade(), path.$(), MemoryTag.MMAP_DEFAULT);
                mem.putInt(TableUtils.META_OFFSET_VERSION, 999);
            }
            // One table with an unknown _meta version must not prevent server startup.
            Assert.assertTrue(engine.reloadTableNames());
            Assert.assertNotNull(engine.verifyTableName("ok_tbl"));
            TableToken reloadedBad = engine.verifyTableName("bad_ver");
            Assert.assertFalse(reloadedBad.isDelta());
            assertRefused(() -> engine.getReader(reloadedBad), "metadata version does not match runtime version");
        });
    }

    @Test
    public void testRegistryDiscoveryRejectsInvalidDeltaMode() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createDelta();
            engine.closeNameRegistry();
            Files.delete(java.nio.file.Path.of(root, "tables.d.0"));
            try (Path path = new Path(); MemoryCMARW mem = Vm.getCMARWInstance()) {
                path.of(root).concat(token).concat(TableUtils.META_FILE_NAME);
                mem.smallFile(configuration.getFilesFacade(), path.$(), MemoryTag.MMAP_DEFAULT);
                mem.putInt(TableUtils.META_OFFSET_WRITE_MODE, 2);
                try {
                    // One table with invalid Delta metadata must not prevent server startup;
                    // the registry defers refusal to opening that table.
                    Assert.assertTrue(engine.reloadTableNames());
                    TableToken reloaded = engine.verifyTableName("d");
                    Assert.assertFalse(reloaded.isDelta());
                    assertRefused(() -> engine.getReader(reloaded), "invalid Delta table metadata");
                } finally {
                    mem.putInt(TableUtils.META_OFFSET_WRITE_MODE, TableWriteMode.DELTA_RUNS);
                }
            }
            engine.closeNameRegistry();
            Files.deleteIfExists(java.nio.file.Path.of(root, "tables.d.0"));
            Assert.assertTrue(engine.reloadTableNames());
            assertTokenAndModeEquals(token, engine.verifyTableName("d"));
        });
    }

    @Test
    public void testRegistryLegacyProjectionRecoversDeltaAndCompacts() throws Exception {
        assertLegacyRegistryProjection(true);
    }

    @Test
    public void testRegistryLegacyProjectionAllowsPendingBypassConversion() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE d (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            TableToken token = engine.verifyTableName("d");
            execute("ALTER TABLE d SET TYPE BYPASS WAL");
            replaceRegistryFlags(token, 0);
            // Model an old binary stopping after the metadata rewrite but before registry conversion.
            engine.releaseAllReaders();
            try (Path path = new Path(); MemoryCMARW mem = Vm.getCMARWInstance()) {
                path.of(root).concat(token).concat(TableUtils.META_FILE_NAME);
                mem.smallFile(configuration.getFilesFacade(), path.$(), MemoryTag.MMAP_DEFAULT);
                mem.putBool(TableUtils.META_OFFSET_WAL_ENABLED, false);
            }
            Assert.assertTrue(engine.reloadTableNames());
            engine.releaseInactive();
            engine.load();
            Assert.assertFalse(engine.verifyTableName("d").isWal());
            Assert.assertFalse(engine.verifyTableName("d").isDelta());
        });
    }

    @Test
    public void testRegistryLegacyProjectionRecoversWalAndCompacts() throws Exception {
        assertLegacyRegistryProjection(false);
    }

    @Test
    public void testRegistryLegacyProjectionSkipsDroppedMetadata() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createDelta();
            replaceRegistryFlags(token, 0);
            execute("DROP TABLE d");
            Files.delete(java.nio.file.Path.of(root, token.getDirName(), TableUtils.META_FILE_NAME));
            Assert.assertTrue(engine.reloadTableNames());
            Assert.assertNull(engine.getTableTokenIfExists("d"));
            Assert.assertTrue(engine.isTableDropped(token));
        });
    }

    @Test
    public void testRegistryModernReloadAndWriterAcquisitionDoNotOpenMetadata() throws Exception {
        AtomicBoolean reject = new AtomicBoolean();
        assertMemoryLeak(new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                Assert.assertFalse("unexpected metadata open: " + name, reject.get() && Utf8s.endsWithAscii(name, "/_meta"));
                return super.openRO(name);
            }
        }, () -> {
            TableToken token = createDelta();
            try (MetadataCacheWriter cache = engine.getMetadataCache().writeLock()) {
                cache.clearCache();
            }
            reject.set(true);
            rejectMetadataReads = true;
            try {
                Assert.assertTrue(engine.reloadTableNames());
                assertTokenAndModeEquals(token, engine.verifyTableName("d"));
                assertRefused(() -> engine.getTableWriterAPI(token, "test"), "Delta table writer is not available");
                assertRefused(() -> engine.getTableWriterAPI("d", "test"), "Delta table writer is not available");
                assertRefused(() -> engine.getWalWriterUnsafe(token), "WAL writers are not supported");
                assertRefused(() -> new WalWriter(configuration, token, engine.getTableSequencerAPI(), engine.getDdlListener(token), engine.getWalDirectoryPolicy(), engine.getWalLocker(), engine.getRecentWriteTracker(), engine.getTelemetryWal()), "WAL writers are not supported");
            } finally {
                reject.set(false);
                rejectMetadataReads = false;
            }
            assertEmptyDelta(token);
        });
    }

    @Test
    public void testRegistryReadOnlyReloadPreservesDeltaBeforeAndAfterCompaction() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createDelta();
            try (TableNameRegistryRO registry = new TableNameRegistryRO(engine, new TableFlagResolverImpl(configuration.getSystemTableNamePrefix().toString()))) {
                registry.reload();
                assertTokenAndModeEquals(token, registry.getTableToken("d"));
                replaceRegistryFlags(token, 0);
                registry.reload();
                assertTokenAndModeEquals(token, registry.getTableToken("d"));
                Assert.assertFalse(Files.exists(java.nio.file.Path.of(root, "tables.d.1")));
                Assert.assertTrue(engine.reloadTableNames());
                Assert.assertTrue(Files.exists(java.nio.file.Path.of(root, "tables.d.1")));
                registry.reload();
                assertTokenAndModeEquals(token, registry.getTableToken("d"));
            }
        });
    }

    @Test
    public void testRegistryUnknownProjectionFailsClosed() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createDelta();
            long flags = replaceRegistryFlags(token, 17);
            try {
                assertRefused(() -> engine.reloadTableNames(), "invalid table registry flags");
            } finally {
                replaceRegistryFlags(token, flags);
                Assert.assertTrue(engine.reloadTableNames());
            }
            assertTokenAndModeEquals(token, engine.verifyTableName("d"));
        });
    }

    @Test
    public void testRenamedTokenPreservesDeltaAndRejectsOldName() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createDelta();
            TableToken renamed = engine.getTableNameRegistry().rename("d", "renamed", token);
            Assert.assertTrue(renamed.isDelta());
            Assert.assertThrows(CairoException.class, () -> engine.getTableWriterAPI(token, "test"));
            assertRefused(() -> engine.getTableWriterAPI(renamed, "test"), "Delta table writer is not available");
            Assert.assertTrue(engine.reloadTableNames());
            assertTokenAndModeEquals(renamed, engine.verifyTableName("renamed"));
        });
    }

    @Test
    public void testWriterRoutingRejectsMismatchedIdAndDirectory() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createDelta();
            TableToken wrongId = new TableToken("d", token.getDirName(), null, token.getTableId() + 1, true, false, false).withDelta();
            TableToken wrongDirectory = new TableToken("d", "anotherDirectory", null, token.getTableId(), true, false, false).withDelta();
            assertWriterIdentityRejected(wrongId);
            assertWriterIdentityRejected(wrongDirectory);
            assertEmptyDelta(token);
        });
    }

    @Test
    public void testWriterRoutingUsesCurrentModeForStaleTokens() throws Exception {
        assertMemoryLeak(() -> {
            TableToken delta = createDelta();
            TableToken staleWal = new TableToken("d", delta.getDirName(), null, delta.getTableId(), true, false, false);
            execute("CREATE TABLE w (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            TableToken wal = engine.verifyTableName("w");
            TableToken staleDelta = wal.withDelta();
            Assert.assertEquals(delta, staleWal);
            Assert.assertEquals(wal, staleDelta);
            try (MetadataCacheWriter cache = engine.getMetadataCache().writeLock()) {
                cache.clearCache();
            }
            rejectMetadataReads = true;
            try {
                Assert.assertTrue(engine.isDeltaTable(staleWal));
                Assert.assertFalse(engine.isDeltaTable(staleDelta));
                assertRefused(() -> engine.getTableWriterAPI(staleWal, "test"), "Delta table writer is not available");
                assertRefused(() -> engine.getWalWriter(staleWal), "WAL writers are not supported");
                assertRefused(() -> engine.getWalWriterUnsafe(staleWal), "WAL writers are not supported");
                assertRefused(() -> new WalWriter(configuration, staleWal, engine.getTableSequencerAPI(), engine.getDdlListener(staleWal), engine.getWalDirectoryPolicy(), engine.getWalLocker(), engine.getRecentWriteTracker(), engine.getTelemetryWal()), "WAL writers are not supported");
                try (TableWriterAPI writer = engine.getTableWriterAPI(staleDelta, "test")) {
                    Assert.assertTrue(writer instanceof WalWriter);
                    Assert.assertSame(wal, writer.getTableToken());
                }
                try (WalWriter writer = engine.getWalWriterUnsafe(staleDelta)) {
                    Assert.assertSame(wal, writer.getTableToken());
                }
                try (WalWriter writer = engine.getWalWriter(staleDelta)) {
                    Assert.assertSame(wal, writer.getTableToken());
                }
            } finally {
                rejectMetadataReads = false;
            }
            assertEmptyDelta(delta);
        });
    }

    @Test
    public void testPendingLegacyConversionCannotDowngradeEmptyDelta() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createDelta();
            try (Path path = new Path()) {
                path.of(configuration.getDbRoot()).concat(token);
                TableUtils.createConvertFile(configuration.getFilesFacade(), path, (byte) TableUtils.TABLE_TYPE_NON_WAL);
            }
            engine.releaseInactive();
            engine.load();
            Assert.assertTrue(engine.verifyTableName("d").isWal());
            Assert.assertTrue(engine.isDeltaTable(token));
            assertMeta(token, TableUtils.META_FORMAT_VERSION_DELTA, TableWriteMode.DELTA_RUNS);
            assertEmptyDelta(token);
        });
    }

    @Test
    public void testWriterRoutingAndDirectWalConstructorRefuseWithoutPayload() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createDelta();
            providerCalls = 0;
            assertRefused(() -> engine.getTableWriterAPI(token, "test"), "Delta table writer is not available");
            assertRefused(() -> engine.getTableWriterAPI("d", "test"), "Delta table writer is not available");
            Assert.assertEquals(2, providerCalls);
            assertRefused(() -> engine.getWalWriter(token), "WAL writers are not supported");
            assertRefused(() -> engine.getWalWriterUnsafe(token), "WAL writers are not supported");
            assertRefused(() -> new WalWriter(configuration, token, engine.getTableSequencerAPI(), engine.getDdlListener(token), engine.getWalDirectoryPolicy(), engine.getWalLocker(), engine.getRecentWriteTracker(), engine.getTelemetryWal()), "WAL writers are not supported");
            assertEmptyDelta(token);
            execute("CREATE TABLE w (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE b (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            try (TableWriterAPI writer = engine.getTableWriterAPI("w", "test")) {
                Assert.assertTrue(writer instanceof WalWriter);
            }
            try (TableWriterAPI writer = engine.getTableWriterAPI("b", "test")) {
                Assert.assertTrue(writer instanceof TableWriter);
            }
            Assert.assertEquals(2, providerCalls);
            assertMeta(engine.verifyTableName("w"), ColumnType.VERSION, TableWriteMode.WAL_SEGMENTS);
            // Opening its TableWriter stamped the downgrade lock.
            assertMeta(engine.verifyTableName("b"), ColumnType.DOWNGRADE_LOCKED_STORAGE_VERSION, TableWriteMode.WAL_SEGMENTS);
        });
    }

    @Test
    public void testRebaseRefusesEmptyDeltaBeforeReplacingIdentity() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
            TableToken token = createDelta();
            execute("ALTER TABLE d SUSPEND WAL");
            assertRefused(() -> engine.rebaseWalTable(token), "cannot rebase WAL for a Delta table");
            assertTokenAndModeEquals(token, engine.verifyTableName("d"));
            assertMeta(token, TableUtils.META_FORMAT_VERSION_DELTA, TableWriteMode.DELTA_RUNS);
            assertEmptyDelta(token);
        });
    }

    @Test
    public void testReverseTypeChangeRejectedForEmptyDelta() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createDelta();
            assertExceptionNoLeakCheck("ALTER TABLE d SET TYPE WAL", -1, "cannot change table type");
            assertExceptionNoLeakCheck("ALTER TABLE d SET TYPE BYPASS WAL", -1, "cannot change table type");
            Assert.assertFalse(Files.exists(java.nio.file.Path.of(configuration.getDbRoot().toString(), token.getDirName(), "_convert")));
            assertMeta(token, TableUtils.META_FORMAT_VERSION_DELTA, TableWriteMode.DELTA_RUNS);
        });
    }

    private static void assertEmptyDelta(TableToken token) throws Exception {
        try (Stream<java.nio.file.Path> files = Files.list(java.nio.file.Path.of(configuration.getDbRoot().toString(), token.getDirName()))) {
            files.filter(Files::isDirectory).forEach(path -> Assert.assertEquals("unexpected partition or WAL directory: " + path, "txn_seq", path.getFileName().toString()));
        }
    }

    private static void assertLegacyRegistryProjection(boolean delta) throws Exception {
        AtomicBoolean reject = new AtomicBoolean();
        assertMemoryLeak(new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                Assert.assertFalse("modern registry reopened metadata: " + name, reject.get() && Utf8s.endsWithAscii(name, "/_meta"));
                return super.openRO(name);
            }
        }, () -> {
            execute("CREATE TABLE d (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY " + (delta ? "DELTA" : "WAL"));
            TableToken token = engine.verifyTableName("d");
            if (!delta) {
                // Ordinary metadata versions must ignore old reserved bytes at the mode offset.
                try (Path path = new Path(); MemoryCMARW mem = Vm.getCMARWInstance()) {
                    path.of(root).concat(token).concat(TableUtils.META_FILE_NAME);
                    mem.smallFile(configuration.getFilesFacade(), path.$(), MemoryTag.MMAP_DEFAULT);
                    mem.putInt(TableUtils.META_OFFSET_WRITE_MODE, 987654);
                }
            }
            replaceRegistryFlags(token, 0);
            Assert.assertTrue(engine.reloadTableNames());
            assertTokenAndModeEquals(token, engine.verifyTableName("d"));
            Assert.assertTrue("legacy projection must be compacted", Files.exists(java.nio.file.Path.of(root, "tables.d.1")));
            reject.set(true);
            try {
                Assert.assertTrue(engine.reloadTableNames());
                assertTokenAndModeEquals(token, engine.verifyTableName("d"));
            } finally {
                reject.set(false);
            }
        });
    }

    private static void assertMeta(TableToken token, int version, int mode) {
        try (Path path = new Path(); MemoryCMARW mem = Vm.getCMARWInstance()) {
            path.of(configuration.getDbRoot()).concat(token).concat(TableUtils.META_FILE_NAME);
            mem.smallFile(configuration.getFilesFacade(), path.$(), MemoryTag.MMAP_DEFAULT);
            Assert.assertEquals(version, mem.getInt(TableUtils.META_OFFSET_VERSION));
            Assert.assertEquals(mode, TableUtils.getWriteMode(mem));
        }
    }

    private static void assertRefused(Runnable code, String message) {
        try {
            code.run();
            Assert.fail("expected refusal: " + message);
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), message);
        }
    }

    private static void assertTokenAndModeEquals(TableToken expected, TableToken actual) {
        Assert.assertEquals(expected, actual);
        Assert.assertEquals(expected.isDelta(), actual.isDelta());
    }

    private static void assertWriterIdentityRejected(TableToken token) {
        Assert.assertThrows(TableReferenceOutOfDateException.class, () -> engine.isDeltaTable(token));
        Assert.assertThrows(TableReferenceOutOfDateException.class, () -> engine.getTableWriterAPI(token, "test"));
        Assert.assertThrows(TableReferenceOutOfDateException.class, () -> engine.getWalWriter(token));
        Assert.assertThrows(TableReferenceOutOfDateException.class, () -> engine.getWalWriterUnsafe(token));
        Assert.assertThrows(TableReferenceOutOfDateException.class, () -> new WalWriter(configuration, token, engine.getTableSequencerAPI(), engine.getDdlListener(token), engine.getWalDirectoryPolicy(), engine.getWalLocker(), engine.getRecentWriteTracker(), engine.getTelemetryWal()));
    }

    private static void createThroughEngine(TableModel model) {
        try (Path path = new Path(); MemoryCMARW mem = Vm.getCMARWInstance()) {
            engine.createTable(sqlExecutionContext.getSecurityContext(), mem, path, false, model, false);
        }
    }

    private static TableToken createDelta() throws Exception {
        execute("CREATE TABLE d (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY DELTA");
        return engine.verifyTableName("d");
    }

    private static long replaceRegistryFlags(TableToken token, long flags) {
        try (Path path = new Path(); MemoryCMARW mem = Vm.getCMARWInstance()) {
            path.of(root);
            final int lastVersion = TableNameRegistryStore.findLastTablesFileVersion(
                    configuration.getFilesFacade(),
                    path,
                    new StringSink()
            );
            path.of(root).concat("tables.d.").put(lastVersion);
            mem.smallFile(configuration.getFilesFacade(), path.$(), MemoryTag.MMAP_DEFAULT);
            try {
                final long mapMem = mem.getLong(0);
                long offset = Long.BYTES;
                long foundOffset = -1;
                while (offset < mapMem) {
                    final int operation = mem.getInt(offset);
                    offset += Integer.BYTES;
                    final String tableName = Chars.toString(mem.getStrA(offset));
                    offset += Vm.getStorageLength(tableName);
                    final String dirName = Chars.toString(mem.getStrA(offset));
                    offset += Vm.getStorageLength(dirName);
                    offset += 2L * Integer.BYTES;
                    if (operation == 0) {
                        if (Chars.equals(tableName, token.getTableName()) && Chars.equals(dirName, token.getDirName())) {
                            foundOffset = offset;
                        }
                        offset += 8L * Long.BYTES;
                    }
                }
                Assert.assertTrue("table entry not found in tables.d." + lastVersion + ": " + token, foundOffset > 0);
                final long previous = mem.getLong(foundOffset);
                mem.putLong(foundOffset, flags);
                return previous;
            } finally {
                mem.close(false);
            }
        }
    }
}
