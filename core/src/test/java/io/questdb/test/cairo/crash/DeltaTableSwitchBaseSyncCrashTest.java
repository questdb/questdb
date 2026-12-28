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

package io.questdb.test.cairo.crash;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.RecoveryCoordinator;
import io.questdb.cairo.TableModeState;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableReaderMetadata;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriteMode;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TxReader;
import io.questdb.std.Files;
import io.questdb.std.str.Path;
import org.junit.Assert;
import org.junit.Test;

import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Predicate;

/**
 * Verifies power-loss durability and active-partition trimming in {@link TableWriter#prepareDeltaTableBases()}.
 */
public class DeltaTableSwitchBaseSyncCrashTest extends AbstractCrashConsistencyTest {

    @Test
    public void testCompleteDeltaTableSwitchRemovesWalMetaPrevAndRepairRejectsWalPrev() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
            execute("CREATE TABLE meta_prev_t (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO meta_prev_t VALUES (1, '2020-01-01T00:00:00.000000Z')");
            execute("ALTER TABLE meta_prev_t ADD COLUMN extra LONG");
            execute("INSERT INTO meta_prev_t VALUES (2, '2020-01-01T01:00:00.000000Z', 20)");
            drainWalQueue();

            final TableToken token = engine.verifyTableName("meta_prev_t");
            final java.nio.file.Path tableDir = Paths.get(root, token.getDirName());
            final java.nio.file.Path liveMeta = tableDir.resolve(TableUtils.META_FILE_NAME);
            final java.nio.file.Path metaPrev = tableDir.resolve(TableUtils.META_PREV_FILE_NAME);
            final byte[] walMetaBytes = java.nio.file.Files.readAllBytes(liveMeta);

            final long switchTxn;
            try (TableWriter writer = engine.getWriter(token, "test-complete-switch")) {
                switchTxn = writer.getSeqTxn() + 1;
                writer.prepareDeltaTableBases();
                writer.completeDeltaTableSwitch(switchTxn);
            }
            Assert.assertFalse("completeDeltaTableSwitch must remove pre-switch WAL _meta.prev", java.nio.file.Files.exists(metaPrev));

            final byte[] deltaMetaBytes = java.nio.file.Files.readAllBytes(liveMeta);
            engine.getTableNameRegistry().setTableModeState(token, TableModeState.DeltaRuns.INSTANCE);
            engine.releaseAllReaders();
            engine.releaseAllWriters();

            // 1. Even if a stale WAL _meta.prev with the same metadataVersion survived alongside a missing _meta,
            //    RecoveryCoordinator.repairDeltaMetadata must refuse to restore WAL_SEGMENTS over a Delta table.
            java.nio.file.Files.write(metaPrev, walMetaBytes);
            java.nio.file.Files.delete(liveMeta);
            new RecoveryCoordinator(engine).recover();
            Assert.assertFalse("repairDeltaMetadata must not restore a WAL _meta.prev onto a Delta table",
                    java.nio.file.Files.exists(liveMeta));

            // 2. A genuine Delta _meta.prev with matching metadataVersion IS restored cleanly.
            java.nio.file.Files.write(metaPrev, deltaMetaBytes);
            new RecoveryCoordinator(engine).recover();
            Assert.assertTrue("repairDeltaMetadata must restore a matching Delta _meta.prev",
                    java.nio.file.Files.exists(liveMeta));
            try (TableReaderMetadata meta = new TableReaderMetadata(configuration, token)) {
                meta.loadMetadata();
                Assert.assertEquals(TableWriteMode.DELTA_RUNS, meta.getWriteMode());
            }
        });
    }

    @Test
    public void testPrepareDeltaTableBasesCrashSweepPreservesCompositeSplitSiblings() throws Exception {
        final String probeTable = "prep_comp_split";
        final String[] expectedHolder = new String[3];
        final int[] opCountHolder = new int[1];

        runWithCrashFacade(() -> {
            seedCompositeSplitSiblingTable(probeTable);
            expectedHolder[0] = sinkResult("SELECT id, v, sym, extra FROM " + probeTable + " ORDER BY ts, id");
            expectedHolder[1] = sinkResult("SELECT v FROM " + probeTable + " WHERE sym = 'c' ORDER BY ts");
            expectedHolder[2] = sinkResult("SELECT v FROM " + probeTable + " WHERE sym = 'd' ORDER BY ts");
            final TableToken token = engine.verifyTableName(probeTable);
            try (TableReader reader = engine.getReader(token)) {
                final TxReader txReader = reader.getTxFile();
                int day1Partitions = 0;
                int compositeDay1Siblings = 0;
                for (int i = 0, n = txReader.getPartitionCount(); i < n; i++) {
                    final long ts = txReader.getPartitionTimestampByIndex(i);
                    if (txReader.getLogicalPartitionTimestamp(ts) == txReader.getPartitionTimestampByIndex(0)) {
                        day1Partitions++;
                        if (i > 0 && txReader.isPartitionComposite(i)) {
                            compositeDay1Siblings++;
                        }
                    }
                }
                Assert.assertTrue("expected split day 2020-01-01, got " + day1Partitions + " partitions", day1Partitions >= 2);
                Assert.assertTrue("expected at least one composite split sibling on 2020-01-01", compositeDay1Siblings >= 1);
            }
            markDurableBaseline();
            final int beforeOps = crashFf.durabilityOpCount();
            runSwitchPrepareSequence(token);
            opCountHolder[0] = crashFf.durabilityOpCount() - beforeOps;
            Assert.assertTrue("expected durability ops during composite-split switch prepare, got " + opCountHolder[0], opCountHolder[0] >= 10);
            Assert.assertEquals("expected 2 logical partition dirs after normalization", 2, listPartitionDirs(token).size());
            execute("DROP TABLE " + probeTable);
            drainWalQueue();
            drainPurgeJob();
        });

        assertCrashSweep(
                probeTable,
                opCountHolder[0],
                "composite-split",
                this::seedCompositeSplitSiblingTable,
                table -> {
                    Assert.assertEquals(expectedHolder[0], sinkResult("SELECT id, v, sym, extra FROM " + table + " ORDER BY ts, id"));
                    Assert.assertEquals(expectedHolder[1], sinkResult("SELECT v FROM " + table + " WHERE sym = 'c' ORDER BY ts"));
                    Assert.assertEquals(expectedHolder[2], sinkResult("SELECT v FROM " + table + " WHERE sym = 'd' ORDER BY ts"));
                }
        );
    }

    @Test
    public void testPrepareDeltaTableBasesCrashSweepPreservesLateRowsAndColumnVersions() throws Exception {
        // Exercises the exact NOSYNC prepareDeltaTableBases() crash window across both composite
        // (merge-append=true) and split (merge-append=false) late-row partitions, ADD COLUMN (_cv bump),
        // and non-compact Parquet partitions (compactParquetPartition deferred removal).
        assertPrepareCrashSweep(true);
        assertPrepareCrashSweep(false);
    }

    @Test
    public void testPrepareDeltaTableBasesSyncsFilesAndDirsForPowerLoss() throws Exception {
        // 1. Healthy run under NOSYNC: partition 0 is closed before prepareDeltaTableBases(),
        // so only TableWriterDeltaSupport.syncFile + syncFiles make its data and dir entries durable.
        assertPrepareBaseCrashOutcome("base_sync_ok", null, true);

        // 2. Negative control: removing TableWriterDeltaSupport.syncFile loses closed partition 0 data.
        assertPrepareBaseCrashOutcome(
                "base_sync_no_file",
                frame -> frame.getClassName().endsWith(".TableWriterDeltaSupport")
                        && "syncFile".equals(frame.getMethodName()),
                false
        );

        // 3. Negative control: removing TableUtils.fsyncDirDurable loses closed partition 0 dir entries.
        assertPrepareBaseCrashOutcome(
                "base_sync_no_dir",
                frame -> frame.getClassName().endsWith(".TableUtils")
                        && "fsyncDirDurable".equals(frame.getMethodName()),
                false
        );
    }

    @Test
    public void testPrepareDeltaTableBasesTrimsActiveNativePartitionWhenMergeAppendDisabled() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, false);
            execute("CREATE TABLE trim_t (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO trim_t VALUES (1, '2020-01-01T00:00:00.000000Z')");
            drainWalQueue();

            final TableToken token = engine.verifyTableName("trim_t");
            try (Path path = new Path()) {
                path.of(root).concat(token).concat("2020-01-01").concat("x.d").$();
                try (TableWriter writer = engine.getWriter(token, "test-trim-base")) {
                    final long lenBefore = Files.length(path.$());
                    Assert.assertTrue("expected untrimmed preallocated column file before switch, got " + lenBefore, lenBefore >= 65_536);
                    writer.prepareDeltaTableBases();
                    // Check immediately before closing the writer so doClose(true) cannot mask a missing trim.
                    final long lenAfter = Files.length(path.$());
                    Assert.assertTrue("expected trimmed column file immediately after prepareDeltaTableBases, got " + lenAfter,
                            lenAfter > 0 && lenAfter < 65_536);
                }
            }
        });
    }

    private void assertCrashSweep(
            String tablePrefix,
            int ops,
            String label,
            TableAction seeder,
            TableAction verifier
    ) throws Exception {
        for (int crashAt = 1; crashAt <= ops; crashAt++) {
            final int point = crashAt;
            final String table = tablePrefix + "_" + point;
            runWithCrashFacade(() -> {
                seeder.run(table);
                markDurableBaseline();
                final TableToken token = engine.verifyTableName(table);
                final int baseOps = crashFf.durabilityOpCount();
                crashFf.armCrashAt(baseOps + point);
                try {
                    runSwitchPrepareSequence(token);
                } catch (CrashSimulationError | CairoException ignored) {
                    // Expected at crash points inside the prepare sequence.
                }
                Assert.assertFalse("crash armed at op " + point + "/" + ops + " (" + label + ") never fired", crashFf.isCrashArmed());

                crashAndReopen();
                engine.getTxnScoreboardPool().remove(token);
                // Opening TableWriter exercises _txn/_cv rollback validation and immediately fails if _txn
                // reached disk ahead of _cv, _geometry, posting indexes, or rewritten partition files.
                try (TableWriter ignored = engine.getWriter(token, "verify-recovery")) {
                    // Writer opened cleanly with intact _txn, _cv, and partition directories.
                }
                verifier.run(table);
                execute("DROP TABLE " + table);
                drainWalQueue();
                drainPurgeJob();
            });
        }
    }

    private void assertPrepareBaseCrashOutcome(
            String tableName,
            Predicate<StackWalker.StackFrame> neuter,
            boolean expectAllRowsDurable
    ) throws Exception {
        runWithCrashFacade(() -> {
            node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
            execute("CREATE TABLE " + tableName + " (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();
            // Seed baseline before inserting rows so partition 0's directory and files are created after it.
            markDurableBaseline();

            execute("INSERT INTO " + tableName + " VALUES (1, '2020-01-01T01:00:00.000000Z'), (2, '2020-01-02T01:00:00.000000Z')");
            drainWalQueue();

            final TableToken token = engine.verifyTableName(tableName);
            if (neuter != null) {
                crashFf.neuterFlushesAt(neuter);
            }
            try (TableWriter writer = engine.getWriter(token, "test-prepare-base")) {
                writer.prepareDeltaTableBases();
            } finally {
                crashFf.neuterFlushesAt(null);
            }
            if (neuter != null) {
                Assert.assertTrue("negative control must intercept at least one durability op", crashFf.neuteredOpCount() > 0);
            }

            crashAndReopen();
            if (expectAllRowsDurable) {
                assertQuery("SELECT x FROM " + tableName + " ORDER BY ts").noLeakCheck().expectSize().returns("x\n1\n2\n");
            } else {
                boolean failedOrLostRow = false;
                try {
                    final String actual = sinkResult("SELECT x FROM " + tableName + " ORDER BY ts");
                    failedOrLostRow = !"x\n1\n2\n".equals(actual);
                } catch (Throwable ignored) {
                    failedOrLostRow = true;
                }
                Assert.assertTrue("neutering base sync must cause data loss or corruption on power loss", failedOrLostRow);
            }
        });
    }

    private void assertPrepareCrashSweep(boolean isMergeAppendEnabled) throws Exception {
        final String probeTable = isMergeAppendEnabled ? "prep_sweep_ma" : "prep_sweep_split";
        final String[] expectedHolder = new String[1];
        final int[] opCountHolder = new int[1];

        runWithCrashFacade(() -> {
            seedLateRowsAndParquetTable(probeTable, isMergeAppendEnabled);
            expectedHolder[0] = sinkResult("SELECT id, sym, extra, note FROM " + probeTable + " ORDER BY ts, id");
            markDurableBaseline();
            final TableToken token = engine.verifyTableName(probeTable);
            final List<String> dirsBefore = listPartitionDirs(token);
            final String parquetDirBefore = dirsBefore.stream().filter(d -> d.startsWith("2020-01-02")).findFirst().orElseThrow();
            final int beforeOps = crashFf.durabilityOpCount();
            runSwitchPrepareSequence(token);
            opCountHolder[0] = crashFf.durabilityOpCount() - beforeOps;
            Assert.assertTrue("expected durability ops during prepareDeltaTableBases, got " + opCountHolder[0], opCountHolder[0] >= 10);
            final List<String> dirsAfter = listPartitionDirs(token);
            // Both squashed native partitions and the compacted Parquet partition must reclaim their old dirs.
            Assert.assertEquals("expected 4 live partition dirs after prepareDeltaTableBases, got " + dirsAfter + " (before=" + dirsBefore + ")",
                    4, dirsAfter.size());
            final String parquetDirAfter = dirsAfter.stream().filter(d -> d.startsWith("2020-01-02")).findFirst().orElseThrow();
            Assert.assertNotEquals("expected non-compact Parquet partition 2020-01-02 to be rewritten",
                    parquetDirBefore, parquetDirAfter);
            execute("DROP TABLE " + probeTable);
            drainWalQueue();
            drainPurgeJob();
        });

        assertCrashSweep(
                probeTable,
                opCountHolder[0],
                "mergeAppend=" + isMergeAppendEnabled,
                table -> seedLateRowsAndParquetTable(table, isMergeAppendEnabled),
                table -> Assert.assertEquals(expectedHolder[0], sinkResult("SELECT id, sym, extra, note FROM " + table + " ORDER BY ts, id"))
        );
    }

    private List<String> listPartitionDirs(TableToken token) throws Exception {
        final java.nio.file.Path tableDir = Paths.get(root, token.getDirName());
        final List<String> dirs = new ArrayList<>();
        try (var stream = java.nio.file.Files.list(tableDir)) {
            stream.filter(java.nio.file.Files::isDirectory)
                    .map(p -> p.getFileName().toString())
                    .filter(name -> name.startsWith("2020-01-"))
                    .sorted()
                    .forEach(dirs::add);
        }
        return dirs;
    }

    private void runSwitchPrepareSequence(TableToken token) {
        try (TableWriter writer = engine.getWriter(token, "test-switch-prepare")) {
            writer.normalizePartitionsForDeltaSwitch();
            writer.prepareDeltaTableBases();
        }
    }

    private void seedCompositeSplitSiblingTable(String tableName) throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        node1.setProperty(PropertyKey.CAIRO_O3_MID_PARTITION_MAX_SPLITS, 1000);
        node1.setProperty(PropertyKey.CAIRO_O3_LAST_PARTITION_MAX_SPLITS, 1000);
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 1);
        node1.setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, 4096);
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, false);
        execute("CREATE TABLE " + tableName + " (id LONG, v LONG, sym SYMBOL INDEX TYPE POSTING INCLUDE (v), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("INSERT INTO " + tableName + " SELECT x, x * 10, 'a', timestamp_sequence('2020-01-01T00:00:00.000000Z', 600_000_000L) FROM long_sequence(120)");
        drainWalQueue();
        // O3 write into the late tail of the active day (prefixHi > 2 * (suffix + o3)) with merge-append off
        // splits 2020-01-01 into two physical siblings: [00:00..17:00) and [17:00..20:00).
        execute("INSERT INTO " + tableName + " SELECT x + 1000, x * 100, 'b', timestamp_sequence('2020-01-01T17:00:00.000000Z', 1_000_000L) FROM long_sequence(5)");
        drainWalQueue();
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, true);
        // Push 2020-01-01 off the end so subsequent O3 writes use merge-append rather than splitting again.
        execute("INSERT INTO " + tableName + " VALUES (9000, 90000, 'z', '2020-01-02T00:00:00.000000Z')");
        drainWalQueue();
        execute("ALTER TABLE " + tableName + " ADD COLUMN extra LONG");
        // Make BOTH the front partition and the split sibling composite while bumping _cv via the added column.
        for (int i = 0; i < 2; i++) {
            execute("INSERT INTO " + tableName + " SELECT x + " + (2000 + i * 100) + ", x * 1000, 'c', timestamp_sequence('2020-01-01T04:00:00.000000Z', 1_000_000L), x FROM long_sequence(5)");
            drainWalQueue();
            execute("INSERT INTO " + tableName + " SELECT x + " + (3000 + i * 100) + ", x * 2000, 'd', timestamp_sequence('2020-01-01T18:00:00.000000Z', 1_000_000L), x FROM long_sequence(5)");
            drainWalQueue();
        }
        // Convert the last partition to Parquet LAST (after O3 writes, which refill denseIndexers) so
        // denseIndexers stays genuinely empty when normalizePartitionsForDeltaSwitch promotes to SYNC
        // and sealPostingIndexForPartition rebuilds covering .pci/.pc sidecars via indexers[].
        execute("ALTER TABLE " + tableName + " CONVERT PARTITION TO PARQUET LIST '2020-01-02'");
        drainWalQueue();
    }

    private void seedLateRowsAndParquetTable(String tableName, boolean isMergeAppendEnabled) throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, isMergeAppendEnabled);
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 1);
        node1.setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, 4096);
        execute("CREATE TABLE " + tableName + " (id LONG, sym SYMBOL INDEX, drop_me LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("INSERT INTO " + tableName + " VALUES " +
                "(1, 'a', 10, '2020-01-01T00:00:00.000000Z')," +
                "(2, 'b', 20, '2020-01-01T12:00:00.000000Z')," +
                "(3, 'a', 30, '2020-01-02T00:00:00.000000Z')," +
                "(4, 'c', 40, '2020-01-03T00:00:00.000000Z')," +
                "(5, 'b', 50, '2020-01-03T12:00:00.000000Z')," +
                "(6, 'a', 60, '2020-01-04T00:00:00.000000Z')");
        drainWalQueue();
        execute("ALTER TABLE " + tableName + " CONVERT PARTITION TO PARQUET LIST '2020-01-02'");
        drainWalQueue();
        // DROP COLUMN after Parquet conversion makes 2020-01-02 genuinely non-compact (triggers
        // compactParquetPartition), while ADD COLUMN bumps _cv and exercises column-version syncs.
        execute("ALTER TABLE " + tableName + " DROP COLUMN drop_me");
        execute("ALTER TABLE " + tableName + " ADD COLUMN extra LONG");
        execute("ALTER TABLE " + tableName + " ADD COLUMN note VARCHAR");
        // Late O3 rows into TWO native partitions (2020-01-01 and 2020-01-03) plus the non-compact
        // Parquet partition (2020-01-02) force >= 3 _cv-bumping partition rewrites in one switch.
        execute("INSERT INTO " + tableName + " VALUES " +
                "(10, 'late', '2020-01-01T06:00:00.000000Z', 100, 'late-p1')," +
                "(11, 'late', '2020-01-03T06:00:00.000000Z', 110, 'late-p3')," +
                "(12, 'last', '2020-01-04T06:00:00.000000Z', 120, 'tail-p4')");
        drainWalQueue();
    }

    private String sinkResult(String sql) throws Exception {
        sink.clear();
        printSql(sql, true);
        return sink.toString();
    }

    @FunctionalInterface
    private interface TableAction {
        void run(String tableName) throws Exception;
    }
}
