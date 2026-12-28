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
import io.questdb.cairo.ColumnVersionWriter;
import io.questdb.cairo.MetadataCacheWriter;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableFlagResolverImpl;
import io.questdb.cairo.TableModeState;
import io.questdb.cairo.TableNameRegistry;
import io.questdb.cairo.TableNameRegistryRO;
import io.questdb.cairo.TableNameRegistryStore;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriteMode;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.mig.EngineMigration;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCMARW;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cairo.wal.seq.TableSequencerAPI;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.std.Chars;
import io.questdb.std.FilesFacade;
import io.questdb.std.LowerCaseCharSequenceIntHashMap;
import io.questdb.std.MemoryTag;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.wal.WalTableSqlTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

public class DeltaTableModeTest extends AbstractCairoTest {
    private static boolean isReadOnly;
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
            public boolean isReadOnlyMode() {
                return isReadOnly || super.isReadOnlyMode();
            }

            @Override
            protected TableWriterAPI createDeltaTableWriter(TableToken token, String reason) {
                Assert.assertTrue("provider must receive the current Delta token", isDeltaTable(token));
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
    public void testDropDamagedTableReleasesName() throws Exception {
        assertMemoryLeak(() -> WalTableSqlTest.assertDropReleasesDamagedTable("DELTA"));
    }

    @Test
    public void testDropTableRefusedBeforeNotifyDroppedWhenDeltaPublicationPending() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_WRITER_ALTER_MAX_WAIT_TIMEOUT, 50);
            TableToken delta = createDelta();
            TableSequencerAPI api = engine.getTableSequencerAPI();

            long reservedTxn = api.reserveDeltaTxn(delta, TestUtils.getSequencerMetadataVersion(engine, delta), 0);
            Assert.assertEquals(1, reservedTxn);
            try {
                CairoException error = Assert.assertThrows(CairoException.class, () -> api.dropTableWithNotification(delta));
                TestUtils.assertContains(error.getFlyweightMessage(), "Delta publication is pending");
                // Refused DROP must not have removed the table name from the registry.
                Assert.assertNotNull(engine.getTableTokenIfExists(delta.getTableName()));
                Assert.assertFalse(engine.isTableDropped(delta));
            } finally {
                api.finishDeltaTxn(delta, reservedTxn);
            }
            Assert.assertTrue(api.dropTableWithNotification(delta));
            Assert.assertTrue(engine.isTableDropped(delta));
        });
    }

    @Test
    public void testForceDropRefusesFinalizedDeltaTable() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createDelta();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                CompiledQuery query = compiler.compile("ALTER TABLE d FORCE DROP PARTITION LIST '2020-01-01'", sqlExecutionContext);
                CairoException error = Assert.assertThrows(CairoException.class, () -> query.execute(null));
                TestUtils.assertContains(error.getFlyweightMessage(), "force WAL bypass is not supported for Delta tables");
            }
            Assert.assertEquals(0, engine.getTableSequencerAPI().lastTxn(token));
            Assert.assertTrue(engine.isDeltaTable(engine.getUpdatedTableToken(token)));
        });
    }

    @Test
    public void testGetSequencedWriterRefusesReadOnlyOnDeltaTable() throws Exception {
        assertMemoryLeak(() -> {
            TableToken deltaToken = createDelta();
            Assert.assertTrue(engine.isDeltaTable(deltaToken));
            isReadOnly = true;
            try {
                CairoException error = Assert.assertThrows(
                        CairoException.class,
                        () -> engine.getTableWriterAPI(deltaToken, "read-only-delta")
                );
                Assert.assertTrue(error.isReadOnlyAccessRefusal());
            } finally {
                isReadOnly = false;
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
                Assert.assertFalse(engine.isDeltaTable(reloaded));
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
                Assert.assertFalse(engine.isDeltaTable(reloaded));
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
                Assert.assertFalse(engine.isDeltaTable(reloaded));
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
                Assert.assertFalse(engine.isDeltaTable(reloaded));
            } finally {
                Files.write(meta, originalMeta);
            }

            // 5. Readable _meta with a mismatched table ID (including Delta-marked _meta):
            // keep legacy WAL token without failing startup or promoting to Delta.
            replaceRegistryFlags(broken, 0);
            final byte[] wrongIdMeta = originalMeta.clone();
            ByteBuffer.wrap(wrongIdMeta).order(ByteOrder.LITTLE_ENDIAN)
                    .putInt((int) TableUtils.META_OFFSET_TABLE_ID, broken.getTableId() + 99)
                    .putInt((int) TableUtils.META_OFFSET_VERSION, TableUtils.META_FORMAT_VERSION_DELTA)
                    .putInt((int) TableUtils.META_OFFSET_WRITE_MODE, TableWriteMode.DELTA_RUNS);
            Files.write(meta, wrongIdMeta);
            try {
                Assert.assertTrue(engine.reloadTableNames());
                final TableToken reloaded = engine.verifyTableName("t_broken");
                Assert.assertEquals(broken, reloaded);
                Assert.assertFalse(engine.isDeltaTable(reloaded));
                Assert.assertEquals(healthy, engine.verifyTableName("t_healthy"));
            } finally {
                Files.write(meta, originalMeta);
            }
        });
    }

    @Test
    public void testNativeTtlRefusesDeltaCreation() throws Exception {
        assertMemoryLeak(() -> {
            final SqlException createError = Assert.assertThrows(SqlException.class, () -> execute(
                    "CREATE TABLE rejected (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY TTL 1 DAY DELTA"));
            TestUtils.assertContains(createError.getFlyweightMessage(), "TTL is not supported for Delta tables");
            Assert.assertNull(engine.getTableTokenIfExists("rejected"));
        });
    }

    @Test
    public void testCreateReopenAndMetadataRewrite() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createDelta();
            Assert.assertTrue(token.isWal());
            Assert.assertTrue(engine.isDeltaTable(token));
            Assert.assertEquals(TableModeState.DeltaRuns.INSTANCE, engine.getTableModeState(token));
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
                Assert.assertEquals(TableWriteMode.DELTA_RUNS, writer.getWriteMode());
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
    public void testStartRepairsInterruptedMetadataChange() throws Exception {
        // Adaptive restores the files from the save point, whatever the change left.
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        // A reader gives up on metadata it cannot open after this time on the real clock.
        spinLockTimeout = 100;
        setCurrentMicros(-1);
        assertMemoryLeak(() -> {
            final TableToken token = createDelta();
            final java.nio.file.Path dir = java.nio.file.Path.of(configuration.getDbRoot().toString(), token.getDirName());
            final java.nio.file.Path meta = dir.resolve(TableUtils.META_FILE_NAME);
            final java.nio.file.Path prev = dir.resolve(TableUtils.META_PREV_FILE_NAME);
            final java.nio.file.Path todo = dir.resolve(TableUtils.TODO_FILE_NAME);

            // Before _todo_ is armed: no _meta, and an older swap left its own file under the first name.
            final byte[] older = Files.readAllBytes(meta);
            try (TableWriter writer = engine.getWriter(token, "test")) {
                writer.addColumn("a", ColumnType.INT, AllowAllSecurityContext.INSTANCE);
            }
            RecoveryCoordinatorTest.crashMetaSwap(token, false);
            Files.move(prev, dir.resolve(TableUtils.META_PREV_FILE_NAME + ".1"));
            Files.write(prev, older);
            Files.delete(todo);
            assertRepairedAtStart(token, 3);

            // The same, after an earlier start opened a table writer, which left an empty _meta.
            RecoveryCoordinatorTest.crashMetaSwap(token, false);
            Files.delete(todo);
            Files.createFile(meta);
            assertRepairedAtStart(token, 3);

            // _todo_ is armed, before and after the new _meta is in place.
            RecoveryCoordinatorTest.crashMetaSwap(token, false);
            assertRepairedAtStart(token, 3);
            RecoveryCoordinatorTest.crashMetaSwap(token, true);
            assertRepairedAtStart(token, 3);

            // _cv is committed, _txn is not.
            RecoveryCoordinatorTest.crashMetaSwap(token, true);
            try (Path path = new Path();
                 ColumnVersionWriter columnVersions = new ColumnVersionWriter(configuration, path.of(dir.toString()).concat(TableUtils.COLUMN_VERSION_FILE_NAME).$(), true)) {
                columnVersions.upsertDefaultTxnName(2, 7, 0);
                columnVersions.commit();
            }
            assertRepairedAtStart(token, 3);

            // No file has the metadata that _txn names: the instance starts, and the table stays as it is.
            Files.move(meta, dir.resolve("_meta.bak"));
            try (CairoEngine ignored = new CairoEngine(configuration)) {
                Assert.assertFalse(Files.exists(meta));
            }
            Files.move(dir.resolve("_meta.bak"), meta);
            assertRepairedAtStart(token, 3);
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
            assertTokenAndModeEquals(true, delta, engine.verifyTableName("d"));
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
            Assert.assertFalse(engine.isDeltaTable(reloadedBad));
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
                    Assert.assertFalse(engine.isDeltaTable(reloaded));
                    assertRefused(() -> engine.getReader(reloaded), "invalid Delta table metadata");
                } finally {
                    mem.putInt(TableUtils.META_OFFSET_WRITE_MODE, TableWriteMode.DELTA_RUNS);
                }
            }
            engine.closeNameRegistry();
            Files.deleteIfExists(java.nio.file.Path.of(root, "tables.d.0"));
            Assert.assertTrue(engine.reloadTableNames());
            assertTokenAndModeEquals(true, token, engine.verifyTableName("d"));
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
            Assert.assertFalse(engine.isDeltaTable(engine.verifyTableName("d")));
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
                Assert.assertFalse("unexpected metadata open: " + name, reject.get() && Utf8s.endsWithAscii(name, io.questdb.std.Files.SEPARATOR + TableUtils.META_FILE_NAME));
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
                assertTokenAndModeEquals(true, token, engine.verifyTableName("d"));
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
                assertTokenAndModeEquals(registry, true, token, registry.getTableToken("d"));
                replaceRegistryFlags(token, 0);
                registry.reload();
                assertTokenAndModeEquals(registry, true, token, registry.getTableToken("d"));
                Assert.assertFalse(Files.exists(java.nio.file.Path.of(root, "tables.d.1")));
                Assert.assertTrue(engine.reloadTableNames());
                Assert.assertTrue(Files.exists(java.nio.file.Path.of(root, "tables.d.1")));
                registry.reload();
                assertTokenAndModeEquals(registry, true, token, registry.getTableToken("d"));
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
            assertTokenAndModeEquals(true, token, engine.verifyTableName("d"));
        });
    }

    @Test
    public void testLegacyDeltaSkipsCompactionWhenMetaMissingAndRecoversOnNextReload() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createDelta();
            java.nio.file.Path meta = java.nio.file.Path.of(root, token.getDirName(), TableUtils.META_FILE_NAME);
            java.nio.file.Path backup = java.nio.file.Path.of(root, token.getDirName(), "_meta.bak");
            byte[] originalMeta = Files.readAllBytes(meta);

            replaceRegistryFlags(token, 0);
            Files.move(meta, backup);
            try {
                Assert.assertTrue(engine.reloadTableNames());
                Assert.assertFalse(engine.isDeltaTable(token));
                Assert.assertFalse("unverified legacy entry must skip forced compaction", Files.exists(java.nio.file.Path.of(root, "tables.d.1")));
            } finally {
                Files.move(backup, meta);
            }

            Files.write(meta, new byte[originalMeta.length]);
            try {
                Assert.assertTrue(engine.reloadTableNames());
                Assert.assertFalse(engine.isDeltaTable(token));
                Assert.assertFalse("zeroed legacy _meta must skip forced compaction", Files.exists(java.nio.file.Path.of(root, "tables.d.1")));
            } finally {
                Files.write(meta, originalMeta);
            }

            Assert.assertTrue(engine.reloadTableNames());
            Assert.assertTrue("Delta mode must recover once _meta is restored", engine.isDeltaTable(token));
            Assert.assertTrue("compaction must run once all legacy entries verify", Files.exists(java.nio.file.Path.of(root, "tables.d.1")));
        });
    }

    @Test
    public void testLegacyDeltaWithMissingMetaDoesNotLoseConversionOfAnotherTable() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createDelta();
            execute("CREATE TABLE w (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("ALTER TABLE w SET TYPE BYPASS WAL");
            replaceRegistryFlags(token, 0);
            java.nio.file.Path meta = java.nio.file.Path.of(root, token.getDirName(), TableUtils.META_FILE_NAME);
            java.nio.file.Path backup = java.nio.file.Path.of(root, token.getDirName(), "_meta.bak");
            engine.releaseInactive();
            engine.closeNameRegistry();
            Files.move(meta, backup);
            try {
                engine.reloadTableNames(null);
                engine.load();
                Assert.assertFalse(engine.verifyTableName("w").isWal());
                Assert.assertFalse(engine.isDeltaTable(token));
            } finally {
                Files.move(backup, meta);
            }

            // The next start does not convert anything: it reads what the previous one saved.
            engine.releaseInactive();
            engine.closeNameRegistry();
            engine.reloadTableNames(null);
            Assert.assertFalse("the conversion must be saved", engine.verifyTableName("w").isWal());
            Assert.assertTrue("the legacy entry must stay unverified until _meta is back", engine.isDeltaTable(token));
        });
    }

    @Test
    public void testModeStateSurvivesRenameAndDropUntilPurge() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createDelta();
            Assert.assertEquals(TableModeState.DeltaRuns.INSTANCE, engine.getTableModeState(token));

            TableToken renamed = engine.getTableNameRegistry().rename("d", "d_renamed", token);
            Assert.assertEquals(token.getDirName(), renamed.getDirName());
            Assert.assertEquals(TableModeState.DeltaRuns.INSTANCE, engine.getTableModeState(renamed));
            Assert.assertEquals(TableModeState.DeltaRuns.INSTANCE, engine.getTableNameRegistry().getTableModeStateByDirName(token.getDirName()));

            Assert.assertTrue(engine.getTableNameRegistry().dropTable(renamed));
            Assert.assertTrue(engine.isTableDropped(renamed));
            Assert.assertEquals(TableModeState.DeltaRuns.INSTANCE, engine.getTableNameRegistry().getTableModeStateByDirName(renamed.getDirName()));

            engine.getTableNameRegistry().purgeToken(renamed);
            Assert.assertEquals(TableModeState.WalSegments.INSTANCE, engine.getTableNameRegistry().getTableModeStateByDirName(renamed.getDirName()));
            // Setting mode state on a purged token must be ignored rather than leaking an orphaned map entry.
            engine.getTableNameRegistry().setTableModeState(renamed, TableModeState.DeltaRuns.INSTANCE);
            Assert.assertEquals(TableModeState.WalSegments.INSTANCE, engine.getTableNameRegistry().getTableModeStateByDirName(renamed.getDirName()));
            engine.reconcileTableNameRegistryState();

            // Non-WAL tables and views cannot transition to Delta or SwitchPending mode.
            Assert.assertThrows(IllegalArgumentException.class, () -> engine.getTableNameRegistry().setTableModeState(
                    new TableToken("b", "b", null, 1, false, false, false), TableModeState.DeltaRuns.INSTANCE));
            for (TableToken.Type type : TableToken.Type.values()) {
                if (type != TableToken.Type.TABLE) {
                    Assert.assertThrows(IllegalArgumentException.class, () -> engine.getTableNameRegistry().setTableModeState(
                            new TableToken("v", "v", null, 1, type, true, false, false, false),
                            new TableModeState.SwitchPending(1)));
                }
            }

            execute("CREATE TABLE w (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            TableToken wal = engine.verifyTableName("w");
            Assert.assertEquals(TableModeState.WalSegments.INSTANCE, engine.getTableModeState(wal));
            // The caller has converted the table on disk, so the flag is written whatever the in-memory state is.
            engine.getTableNameRegistry().persistDeltaFlag(wal);
            Assert.assertTrue(engine.reloadTableNames());
            Assert.assertTrue(engine.isDeltaTable(wal));
            engine.reconcileTableNameRegistryState();
            // A late report of the pending switch must not undo the finished one.
            engine.getTableNameRegistry().setTableModeState(wal, new TableModeState.SwitchPending(1));
            Assert.assertEquals(TableModeState.DeltaRuns.INSTANCE, engine.getTableModeState(wal));
        });
    }

    @Test
    public void testPersistDeltaFlagKeepsTableWhenRegistryFileCannotGrow() throws Exception {
        final AtomicBoolean isFull = new AtomicBoolean();
        final AtomicLong lengthAtFailure = new AtomicLong();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean allocate(long fd, long allocatedSize, long size) {
                if (isFull.get()) {
                    // What a process that dies here leaves behind.
                    lengthAtFailure.set(readRegistryLength());
                    return false;
                }
                return super.allocate(fd, allocatedSize, size);
            }
        };
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE w (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            TableToken wal = engine.verifyTableName("w");
            // Reopen the registry file through this facade.
            engine.closeNameRegistry();
            engine.reloadTableNames(null);
            // Every call adds the same two records, so the file fills up at different points of them.
            final TableNameRegistry registry = engine.getTableNameRegistry();
            int failures = 0;
            for (int i = 0; i < 400; i++) {
                final long length = readRegistryLength();
                isFull.set(true);
                try {
                    registry.persistDeltaFlag(wal);
                    continue;
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "No space left");
                    failures++;
                } finally {
                    isFull.set(false);
                }
                Assert.assertEquals("neither record may be visible at the failure", length, lengthAtFailure.get());
                Assert.assertEquals("neither record may be visible after the failure", length, readRegistryLength());
                assertRegistered(wal);
                // The next records replace the failed ones.
                registry.persistDeltaFlag(wal);
                assertRegistered(wal);
            }
            Assert.assertTrue("the file had to grow too rarely [failures=" + failures + ']', failures > 3);
        });
    }

    @Test
    public void testReadOnlyRegistryReloadInvalidFlagsDoesNotLeakMemory() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createDelta();
            long flags = replaceRegistryFlags(token, 17);
            try (TableNameRegistryRO registry = new TableNameRegistryRO(engine, new TableFlagResolverImpl(configuration.getSystemTableNamePrefix().toString()))) {
                assertRefused(registry::reload, "invalid table registry flags");
            } finally {
                replaceRegistryFlags(token, flags);
            }
        });
    }

    @Test
    public void testRenamedTokenPreservesDeltaAndRejectsOldName() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createDelta();
            TableToken renamed = engine.getTableNameRegistry().rename("d", "renamed", token);
            Assert.assertTrue(engine.isDeltaTable(renamed));
            Assert.assertThrows(CairoException.class, () -> engine.getTableWriterAPI(token, "test"));
            assertRefused(() -> engine.getTableWriterAPI(renamed, "test"), "Delta table writer is not available");
            Assert.assertTrue(engine.reloadTableNames());
            assertTokenAndModeEquals(true, renamed, engine.verifyTableName("renamed"));
        });
    }

    @Test
    public void testWriterRoutingRejectsMismatchedIdAndDirectory() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createDelta();
            TableToken wrongId = new TableToken("d", token.getDirName(), null, token.getTableId() + 1, true, false, false);
            TableToken wrongDirectory = new TableToken("d", "anotherDirectory", null, token.getTableId(), true, false, false);
            assertWriterIdentityRejected(wrongId);
            assertWriterIdentityRejected(wrongDirectory);
            assertEmptyDelta(token);
        });
    }

    @Test
    public void testWriterRoutingUsesCurrentModeFromRegistry() throws Exception {
        assertMemoryLeak(() -> {
            TableToken delta = createDelta();
            TableToken copyOfDelta = new TableToken("d", delta.getDirName(), null, delta.getTableId(), true, false, false);
            execute("CREATE TABLE w (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            TableToken wal = engine.verifyTableName("w");
            TableToken copyOfWal = new TableToken("w", wal.getDirName(), null, wal.getTableId(), true, false, false);
            Assert.assertEquals(delta, copyOfDelta);
            Assert.assertEquals(wal, copyOfWal);
            try (MetadataCacheWriter cache = engine.getMetadataCache().writeLock()) {
                cache.clearCache();
            }
            rejectMetadataReads = true;
            try {
                Assert.assertTrue(engine.isDeltaTable(copyOfDelta));
                Assert.assertFalse(engine.isDeltaTable(copyOfWal));
                assertRefused(() -> engine.getTableWriterAPI(copyOfDelta, "test"), "Delta table writer is not available");
                assertRefused(() -> engine.getWalWriter(copyOfDelta), "WAL writers are not supported");
                assertRefused(() -> engine.getWalWriterUnsafe(copyOfDelta), "WAL writers are not supported");
                assertRefused(() -> new WalWriter(configuration, copyOfDelta, engine.getTableSequencerAPI(), engine.getDdlListener(copyOfDelta), engine.getWalDirectoryPolicy(), engine.getWalLocker(), engine.getRecentWriteTracker(), engine.getTelemetryWal()), "WAL writers are not supported");
                try (TableWriterAPI writer = engine.getTableWriterAPI(copyOfWal, "test")) {
                    Assert.assertTrue(writer instanceof WalWriter);
                    Assert.assertSame(wal, writer.getTableToken());
                    Assert.assertEquals(TableWriteMode.WAL_SEGMENTS, writer.getWriteMode());
                }
                try (WalWriter writer = engine.getWalWriterUnsafe(copyOfWal)) {
                    Assert.assertSame(wal, writer.getTableToken());
                }
                try (WalWriter writer = engine.getWalWriter(copyOfWal)) {
                    Assert.assertSame(wal, writer.getTableToken());
                }

                // Transitioning TableModeState in the registry immediately changes routing for an already-held token.
                engine.getTableNameRegistry().setTableModeState(wal, TableModeState.DeltaRuns.INSTANCE);
                try {
                    Assert.assertTrue(engine.isDeltaTable(wal));
                    assertRefused(() -> engine.getTableWriterAPI(wal, "test"), "Delta table writer is not available");
                    assertRefused(() -> engine.getWalWriter(wal), "WAL writers are not supported");
                } finally {
                    engine.getTableNameRegistry().setTableModeState(wal, TableModeState.WalSegments.INSTANCE);
                }
                Assert.assertFalse(engine.isDeltaTable(wal));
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
                Assert.assertEquals(TableWriteMode.WAL_SEGMENTS, writer.getWriteMode());
            }
            try (TableWriterAPI writer = engine.getTableWriterAPI("b", "test")) {
                Assert.assertTrue(writer instanceof TableWriter);
                Assert.assertEquals(TableWriteMode.WAL_SEGMENTS, writer.getWriteMode());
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
            assertTokenAndModeEquals(true, token, engine.verifyTableName("d"));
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
                Assert.assertFalse("modern registry reopened metadata: " + name, reject.get() && Utf8s.endsWithAscii(name, io.questdb.std.Files.SEPARATOR + TableUtils.META_FILE_NAME));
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
            assertTokenAndModeEquals(delta, token, engine.verifyTableName("d"));
            Assert.assertTrue("legacy projection must be compacted", Files.exists(java.nio.file.Path.of(root, "tables.d.1")));
            reject.set(true);
            try {
                Assert.assertTrue(engine.reloadTableNames());
                assertTokenAndModeEquals(delta, token, engine.verifyTableName("d"));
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

    /**
     * A reader opens on the metadata that {@code _txn} names before any table writer does, and a change goes on from it.
     */
    private static void assertRepairedAtStart(TableToken token, int columnCount) {
        engine.releaseAllReaders();
        engine.releaseAllWriters();
        try (CairoEngine started = new CairoEngine(configuration)) {
            try (TableReader reader = started.getReader(token)) {
                Assert.assertEquals(columnCount, reader.getMetadata().getColumnCount());
            }
            try (TableWriter writer = started.getWriter(token, "test")) {
                writer.addColumn("extra", ColumnType.LONG, AllowAllSecurityContext.INSTANCE);
                writer.removeColumn("extra");
            }
        }
    }

    private static void assertTokenAndModeEquals(boolean expectedDelta, TableToken expected, TableToken actual) {
        assertTokenAndModeEquals(engine.getTableNameRegistry(), expectedDelta, expected, actual);
    }

    private static void assertTokenAndModeEquals(TableNameRegistry registry, boolean expectedDelta, TableToken expected, TableToken actual) {
        Assert.assertEquals(expected, actual);
        Assert.assertEquals(expectedDelta, registry.isDeltaTable(actual));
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

    private static void assertRegistered(TableToken token) {
        try (TableNameRegistryRO registry = new TableNameRegistryRO(engine, new TableFlagResolverImpl(configuration.getSystemTableNamePrefix().toString()))) {
            registry.reload();
            Assert.assertEquals(token, registry.getTableToken(token.getTableName()));
            Assert.assertFalse(registry.isTableDropped(token));
        }
    }

    private static TableToken createDelta() throws Exception {
        execute("CREATE TABLE d (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY DELTA");
        return engine.verifyTableName("d");
    }

    private static long readRegistryLength() {
        try (RandomAccessFile file = new RandomAccessFile(java.nio.file.Path.of(root, "tables.d.0").toFile(), "r")) {
            return Long.reverseBytes(file.readLong());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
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
