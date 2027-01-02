/*******************************************************************************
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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.DurableEpochManifest;
import io.questdb.cairo.O3PartitionPurgeJob;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.PostingSealPurgeJob;
import io.questdb.cairo.RecoveryCoordinator;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.pool.PoolListener;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.griffin.SqlException;
import io.questdb.mp.MPSequence;
import io.questdb.mp.RingQueue;
import io.questdb.mp.SCSequence;
import io.questdb.std.FilesFacade;
import io.questdb.std.Os;
import io.questdb.std.str.Path;
import io.questdb.tasks.PostingSealPurgeTask;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * A posting-index reseal under ADAPTIVE takes no inline save point, so a superseded {@code .pv} the last save
 * point still references outlives the commit that replaced it until the next periodic save point. A crash before
 * that save point recovers from the last one, whose index still reads that {@code .pv} and its covers. The pin
 * of that save point must keep the purge job from removing them, even where the removal would have reached the
 * disk. The purge rows a crash leaves open are replayed by the purge job of every later start until one start
 * finishes them all, in whatever mode the instance then runs, and must not keep readers out of the recovered table.
 */
public class AdaptivePostingResealCrashTest extends AbstractAdaptiveCrashTest {
    private static final long DAY = 86_400_000_000L;
    private static final long DAY1 = 1_704_067_200_000_000L; // 2024-01-01T00:00:00Z
    private static final String EPOCH_METRIC = "questdb_wal_adaptive_epoch_advances_total";
    private static final long HOUR = 3_600_000_000L;
    // A file of a POSTING index of a one-letter column: group 1 is its kind, pk, pv, pci or pcN.
    private static final Pattern INDEX_FILE = Pattern.compile("[a-z]\\.(pk|pv|pci|pc\\d+)(\\..*)?");
    // The rows of newAndOlderDaysSql().
    private static final int NEW_AND_OLDER_DAYS_ROWS = 12;
    private static final int PASSES = 4;
    private static final int ROWS_PER_PASS = 10;
    private static final Pattern SEALED_FILE = Pattern.compile("s\\.(pv|pc\\d+)\\..*");
    // The sealed posting files of the covering column s and the plain column k of the three-day table.
    private static final Pattern SEALED_FILE_S_K = Pattern.compile("[sk]\\.(pv|pc\\d+)\\..*");
    private static final int SYMBOLS = 4;

    // ALTER TABLE SQUASH PARTITIONS after two save points past the split, which pin nothing past it: the squash appends
    // the split to the first day in the directory the save point names, and seals the index there.
    @Test
    public void testAlterSquashInPlacePowerLossAtEveryOp() throws Exception {
        setUpAdaptive();
        setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 1);
        final long[] nameTxn = new long[1];
        sweepHousekeepingSeal(
                (table, rows) -> {
                    createSplitTable(table, rows);
                    insertSplitTableRow(table, rows, DAY1 + DAY + HOUR);
                    applyWithSavePoint();
                    nameTxn[0] = firstPartitionNameTxn(table);
                },
                (table, rows) -> execute("ALTER TABLE " + table + " SQUASH PARTITIONS"),
                (table, rows) -> {
                    assertPartitionRows(table, "402\n1\n");
                    Assert.assertEquals("the squash must append in place", nameTxn[0], firstPartitionNameTxn(table));
                }
        );
    }

    // The squash a commit runs once a day holds more splits than cairo.o3.partition.max.splits, after two save points
    // past the split: it appends the split to the first day in place.
    @Test
    public void testCommitTimeSquashPowerLossAtEveryOp() throws Exception {
        setUpAdaptive();
        setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 1);
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MAX_SPLITS, 1);
        // the split stays hot for the commit after it
        setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_HOT_COMMITS, 2);
        final long[] nameTxn = new long[1];
        sweepHousekeepingSeal(
                (table, rows) -> {
                    createSplitTable(table, rows);
                    insertSplitTableRow(table, rows, DAY1 + DAY + HOUR);
                    applyWithSavePoint();
                    assertPartitionRows(table, "400\n2\n1\n");
                    nameTxn[0] = firstPartitionNameTxn(table);
                },
                (table, rows) -> insertSplitTableRow(table, rows, DAY1 + DAY + 2 * HOUR),
                (table, rows) -> {
                    assertPartitionRows(table, "402\n2\n");
                    Assert.assertEquals("the squash must append in place", nameTxn[0], firstPartitionNameTxn(table));
                }
        );
    }

    @Test
    public void testCrashAndReopenClosesPurgeLogWriterOpenedByWriterClose() throws Exception {
        assertRestartClosesPurgeLogWriter(token -> crashAndReopen());
    }

    @Test
    public void testCrashBeforeNextSavePointRecoversFromLastSavePoint() throws Exception {
        crashBeforeNextSavePoint(true);
    }

    @Test
    public void testKillBeforeNextSavePointRecoversFromLastSavePoint() throws Exception {
        crashBeforeNextSavePoint(false);
    }

    @Test
    public void testKillsLeaveOneGenerationInEveryPartition() throws Exception {
        assertOneGenerationInEveryPartitionAfterCrashes(false);
    }

    @Test
    public void testKillsLeaveOnePostingGeneration() throws Exception {
        assertOnePostingGenerationAfterCrashes(false);
    }

    // A power loss at every durability operation of the apply of a commit that puts rows before the rows of the three
    // days, which rewrites their partitions, and opens three more days, and of the save point after it. The save point
    // before the commit names neither the rewritten directories nor the new ones, and the seals of the commit flush
    // their key files alone. Recovery and the replay read every row through both indexes, and so does the table after
    // the next save point.
    @Test
    public void testPowerLossAtEveryOpOfNewAndRewrittenPartitions() throws Exception {
        setUpAdaptive();
        runWithCrashFacade(() -> {
            // the save point covers a seal only where it flushes the whole filesystem
            crashFf.setSyncfsFileSystemWide(true);
            int swept = 0;
            for (int op = 1; ; op++) {
                final String table = "n" + op;
                final TableToken token = createThreeDayTable(table);
                final String tableDir = Paths.get(root, token.getDirName()).toString();
                markDurableBaseline();
                try (
                        PostingSealPurgeJob job = new PostingSealPurgeJob(engine);
                        O3PartitionPurgeJob partitionPurge = new O3PartitionPurgeJob(engine, 1)
                ) {
                    execute(threeDaySql(table, 1));
                    drainWalQueue();
                    runPurgeJobs(job, partitionPurge);
                    fsyncTableDirs(tableDir);
                    // the save point right before the swept commit
                    savePointPass(table, 2);
                    runPurgeJobs(job, partitionPurge);
                    fsyncTableDirs(tableDir);
                }
                // The commit is in the WAL; the sweep covers the apply that seals and the save point after it.
                execute(newAndOlderDaysSql(table));
                final Set<Long> fds = new HashSet<>(crashFf.noCacheOpenFdsSnapshot());
                final int opsBefore = crashFf.durabilityOpCount();
                crashFf.armCrashAt(opsBefore + op);
                node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_MAX_ROWS, 1);
                try {
                    drainWalQueue();
                } catch (CrashSimulationError ignore) {
                    // the power loss
                } finally {
                    node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_MAX_ROWS, Long.MAX_VALUE);
                }
                if (crashFf.isCrashArmed()) {
                    // The apply made fewer operations: every one is swept.
                    crashFf.armCrashAt(0);
                    // The seals of the six partitions flush their key files alone, before the save point flushes the
                    // open indexers of the last one.
                    final List<String> ops = crashFf.durabilityOpLog().subList(opsBefore, crashFf.durabilityOpCount());
                    final List<String> indexFlushes = indexFileFlushes(ops);
                    Assert.assertEquals("index files flushed: " + ops, Collections.nCopies(6, "pk"), indexFlushes.subList(0, Math.min(6, indexFlushes.size())));
                    break;
                }
                swept++;
                final String where = "power loss at op " + op;
                engine.releaseAllReaders();
                engine.releaseAllWriters();
                engine.releaseCrashOrphanedWriters();
                reclaimLingeringNonCacheFds(fds);
                discardPurgeQueue();
                recoverAfterCrash(new TableToken[]{token});
                evictPurgeLogScoreboard();
                Assert.assertFalse(where + ": recovery suspended the table", anyTableSuspended(token));
                // The crashed commit is in the WAL, so recovery applies it again.
                assertNewAndOlderDaysRowsThroughIndex(table, 2, where);
                savePointPass(table, 3);
                try (
                        PostingSealPurgeJob job = new PostingSealPurgeJob(engine);
                        O3PartitionPurgeJob partitionPurge = new O3PartitionPurgeJob(engine, 1)
                ) {
                    runPurgeJobs(job, partitionPurge);
                }
                assertNewAndOlderDaysRowsThroughIndex(table, 3, where + ", after the next save point");
                // A smaller database keeps the next power loss quick.
                execute("DROP TABLE " + table);
                drainWalQueue();
                drainPurgeJob();
            }
            // the key file of the covering index in each of the six partitions, and the save point
            Assert.assertTrue("operations swept: " + swept, swept > 6);
        });
    }

    // A power loss at every durability operation of the apply of a pass that reseals two older partitions and the
    // active one in place and ends with a save point, after two such passes since the last save point. Recovery reads
    // every generation the restored txn needs, and after the next save point every partition holds one generation of
    // each POSTING column.
    @Test
    public void testPowerLossAtEveryOpOfOlderPartitionResealLeavesOneGeneration() throws Exception {
        setUpAdaptive();
        runWithCrashFacade(() -> {
            int swept = 0;
            int savePointKept = 0;
            for (int op = 1; ; op++) {
                final String table = "w" + op;
                final TableToken token = createThreeDayTable(table);
                final String tableDir = Paths.get(root, token.getDirName()).toString();
                markDurableBaseline();
                try (
                        PostingSealPurgeJob job = new PostingSealPurgeJob(engine);
                        O3PartitionPurgeJob partitionPurge = new O3PartitionPurgeJob(engine, 1)
                ) {
                    for (int pass = 1; pass <= 2; pass++) {
                        execute(threeDaySql(table, pass));
                        drainWalQueue();
                        runPurgeJobs(job, partitionPurge);
                        fsyncTableDirs(tableDir);
                    }
                }
                // The commit is in the WAL; the sweep covers the apply that reseals and the save point after it.
                execute(threeDaySql(table, 3));
                final Set<Long> fds = new HashSet<>(crashFf.noCacheOpenFdsSnapshot());
                crashFf.armCrashAt(crashFf.durabilityOpCount() + op);
                node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_MAX_ROWS, 1);
                try {
                    drainWalQueue();
                } catch (CrashSimulationError ignore) {
                    // the power loss
                } finally {
                    node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_MAX_ROWS, Long.MAX_VALUE);
                }
                if (crashFf.isCrashArmed()) {
                    // The pass made fewer operations: every one is swept.
                    crashFf.armCrashAt(0);
                    break;
                }
                swept++;
                final String where = "power loss at op " + op;
                engine.releaseAllReaders();
                engine.releaseAllWriters();
                engine.releaseCrashOrphanedWriters();
                reclaimLingeringNonCacheFds(fds);
                discardPurgeQueue();
                final long epochsBeforeRecovery = TestUtils.getMetricValue(engine, EPOCH_METRIC);
                recoverAfterCrash(new TableToken[]{token});
                // Recovery takes a new save point when it applies the pass's WAL again, after a lost save point.
                final boolean savePointLost = TestUtils.getMetricValue(engine, EPOCH_METRIC) > epochsBeforeRecovery;
                evictPurgeLogScoreboard();
                Assert.assertFalse(where + ": recovery suspended the table", anyTableSuspended(token));
                final long rows;
                try (TableReader reader = getReader(token)) {
                    rows = reader.size();
                }
                // The crashed pass is in the WAL, so recovery applies it again.
                final int lastPass = (int) (rows / ROWS_PER_PASS) - 1;
                Assert.assertEquals(where + ": rows", 4 * ROWS_PER_PASS, rows);
                assertThreeDayRowsThroughIndex(table, lastPass);
                savePointPass(table, lastPass + 1);
                try (
                        PostingSealPurgeJob job = new PostingSealPurgeJob(engine);
                        O3PartitionPurgeJob partitionPurge = new O3PartitionPurgeJob(engine, 1)
                ) {
                    runPurgeJobs(job, partitionPurge);
                }
                assertThreeDayRowsThroughIndex(table, lastPass + 1);
                if (savePointLost) {
                    assertOneGenerationPerPartitionAndColumn(tableDir, where);
                } else {
                    // The pass's save point is durable, so recovery rolls nothing back. The generation the pass
                    // superseded waits on a purge log row that ADAPTIVE does not make durable, since the purge log
                    // is not a WAL table; this test does not cover that row.
                    savePointKept++;
                }
                // A smaller database keeps the next power loss quick.
                execute("DROP TABLE " + table);
                drainWalQueue();
                drainPurgeJob();
            }
            Assert.assertTrue("operations swept: " + swept + ", save point kept: " + savePointKept, swept - savePointKept > 3);
        });
    }

    // A commit of a WAL writer that stays open waits for its group flush, and the apply runs ahead of it. The apply
    // reseals the index of the three partitions in place and leaves the new value and cover files to the next save
    // point, so the key files on disk name files that a power loss takes. Recovery cuts them back to the save point
    // only when the WAL on disk holds a transaction after it, so the seals flush the sequencer log before any key
    // file. After a power loss before the group flush, recovery replays the commit, and the commit after it takes
    // the txn the power loss took back.
    @Test
    public void testPowerLossBeforeGroupFlushOfAppliedCommit() throws Exception {
        setUpAdaptive();
        // no group flush before the writer closes
        setProperty(PropertyKey.CAIRO_ADAPTIVE_COMMIT_GROUP_WINDOW, 600_000_000L);
        runWithCrashFacade(() -> {
            // the save point covers a seal only where it flushes the whole filesystem
            crashFf.setSyncfsFileSystemWide(true);
            final TableToken token = createThreeDayTable("w");
            final String tableDir = Paths.get(root, token.getDirName()).toString();
            try (
                    PostingSealPurgeJob job = new PostingSealPurgeJob(engine);
                    O3PartitionPurgeJob partitionPurge = new O3PartitionPurgeJob(engine, 1)
            ) {
                execute(threeDaySql("w", 1));
                drainWalQueue();
                runPurgeJobs(job, partitionPurge);
                savePointPass("w", 2);
                runPurgeJobs(job, partitionPurge);
                fsyncTableDirs(tableDir);
            }
            markDurableBaseline();
            final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTracker(token);
            final WalWriter walWriter = engine.getWalWriter(token);
            try {
                appendThreeDayPass(walWriter, 3);
                walWriter.commit();
                Assert.assertTrue("the commit must wait for its group flush", tracker.getLocalDurableSeqTxn() < tracker.getSeqTxn());
                final int opsBefore = crashFf.durabilityOpCount();
                drainWalQueue();
                final List<String> ops = crashFf.durabilityOpLog().subList(opsBefore, crashFf.durabilityOpCount());
                Assert.assertTrue("the seals must flush the sequencer log first: " + ops, ops.size() > 3 && ops.get(0).contains("/txn_seq/"));
                for (int i = 0, n = ops.size(); i < n; i++) {
                    Assert.assertTrue("the seals must flush the sequencer log and their key files alone: " + ops,
                            ops.get(i).contains("/txn_seq/") || ops.get(i).endsWith(".pk"));
                }
                powerLossDroppingPending(walWriter);
            } finally {
                walWriter.close();
            }
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            engine.releaseCrashOrphanedWriters();
            discardPurgeQueue();
            recoverAfterCrash(new TableToken[]{token});
            evictPurgeLogScoreboard();
            Assert.assertFalse("recovery suspended the table", anyTableSuspended(token));
            assertThreeDayRowsThroughIndex("w", 3);
            savePointPass("w", 4);
            try (
                    PostingSealPurgeJob job = new PostingSealPurgeJob(engine);
                    O3PartitionPurgeJob partitionPurge = new O3PartitionPurgeJob(engine, 1)
            ) {
                runPurgeJobs(job, partitionPurge);
            }
            assertThreeDayRowsThroughIndex("w", 4);
            assertOneGenerationPerPartitionAndColumn(tableDir, "power loss");
        });
    }

    @Test
    public void testPowerLossesLeaveOneGenerationInEveryPartition() throws Exception {
        assertOneGenerationInEveryPartitionAfterCrashes(true);
    }

    @Test
    public void testPowerLossesLeaveOnePostingGeneration() throws Exception {
        assertOnePostingGenerationAfterCrashes(true);
    }

    // The instance restarts in each mode after the kill (ADAPTIVE is the control), for two starts with no write
    // between. Every first start restores the save point. An adaptive start keeps it and pins the table, and the pin
    // holds the rows that end above the save point. A start in another mode then leaves adaptive: it makes the table
    // durable, removes the save point and drops the pin. The held rows stay in the purge log, so that start replays
    // them with no pin, and so does the second start, also when that one runs in ADAPTIVE.
    @Test
    public void testPurgeLogReplayAfterKillKeepsReadersOpen() throws Exception {
        setUpAdaptive();
        runWithCrashFacade(() -> {
            final StringBuilder failures = new StringBuilder();
            // The modes of the two starts after the kill.
            for (String[] modes : new String[][]{
                    {"adaptive", "adaptive"},
                    {"nosync", "nosync"},
                    {"async", "async"},
                    {"sync", "sync"},
                    {"nosync", "adaptive"}
            }) {
                setCommitMode("adaptive");
                final String name = modes[0] + ", then " + modes[1];
                final String table = "t_" + modes[0] + "_" + modes[1];
                execute("CREATE TABLE " + table + " (ts TIMESTAMP, s SYMBOL INDEX TYPE POSTING INCLUDE (v), v LONG) "
                        + "TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, s)");
                execute("INSERT INTO " + table + " VALUES " + row(DAY1 + 10 * HOUR, 0) + ", " + row(DAY1 + DAY + 10 * HOUR, 1));
                // The first apply takes the save point the kill recovers from.
                drainWalQueue();
                final TableToken token = engine.verifyTableName(table);
                try (PostingSealPurgeJob job = new PostingSealPurgeJob(engine)) {
                    runPurgeJob(job);
                    // Each in-place commit reseals its partition. The first reseal of each day supersedes a .pv the
                    // save point names, so the pin holds its purge row open.
                    insertAndApply(table, row(DAY1 + 11 * HOUR, 2), job);
                    insertAndApply(table, row(DAY1 + DAY + 11 * HOUR, 3), job);
                    // A reader up to the kill holds open the purges of the next .pv of each day: windows above the
                    // save point.
                    try (TableReader ignore = getReader(token)) {
                        insertAndApply(table, row(DAY1 + 12 * HOUR, 4), job);
                        insertAndApply(table, row(DAY1 + 13 * HOUR, 5), job);
                        insertAndApply(table, row(DAY1 + DAY + 12 * HOUR, 6), job);
                        Assert.assertEquals("purge rows open at the kill", 4, job.getOutstandingPurgeTasks());
                    }
                }
                // Only the control keeps the save point through the first start, so only it is pinned at either start.
                final boolean control = "adaptive".equals(modes[0]);
                for (int start = 1; start <= 2; start++) {
                    setCommitMode(modes[start - 1]);
                    kill(token);
                    Assert.assertEquals(name + ": pinned at start " + start, control,
                            engine.getTableSequencerAPI().getTxnTracker(token).getPinnedEpochTxn() > -1);
                    Assert.assertEquals(name + ": save point at start " + start, control, hasSavePoint(token));
                    Assert.assertEquals(name, CommitMode.fromString(modes[start - 1]), engine.getConfiguration().getCommitMode());
                    // A start builds the purge job, which replays the open rows of its log, before any WAL apply.
                    try (PostingSealPurgeJob job = new PostingSealPurgeJob(engine)) {
                        // The purge can also run before the WAL apply, as on a server. The first start has restored
                        // the save point's two rows; at the second the live state holds all seven.
                        runPurgeJob(job);
                        assertSymbolRowsThroughIndex(table, start == 1 ? 2 : 7);
                        engine.notifyWalTxnRepublisher(token);
                        drainWalQueue();
                        runPurgeJob(job);
                        // The job stays up, as on a server, and keeps its writer of the purge log.
                        assertQuery("SELECT count(), sum(v) FROM " + table).noLeakCheck().noRandomAccess().expectSize()
                                .returns("count\tsum\n7\t21\n");
                        assertSymbolRowsThroughIndex(table, 7);
                    } catch (Throwable th) {
                        failures.append(name).append(", start ").append(start).append(": ").append(th.getMessage()).append('\n');
                        break;
                    }
                }
            }
            Assert.assertEquals("", failures.toString());
        });
    }

    @Test
    public void testSimulateRestartClosesPurgeLogWriterOpenedByWriterClose() throws Exception {
        assertRestartClosesPurgeLogWriter(token -> simulateRestart(new TableToken[]{token}));
    }

    // A replace commit that empties a split cannot drop it while a reader may hold its parent, so it first moves the
    // parent's last row into a fresh split, and seals the index there.
    @Test
    public void testSplitRemovalPowerLossAtEveryOp() throws Exception {
        setUpAdaptive();
        setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 1);
        sweepHousekeepingSeal(
                AdaptivePostingResealCrashTest::createSplitTable,
                (table, rows) -> {
                    final TableToken token = engine.verifyTableName(table);
                    final long splitTimestamp;
                    try (TableReader reader = getReader(token)) {
                        splitTimestamp = reader.getTxFile().getPartitionTimestampByIndex(1);
                    }
                    // replaces every row of the split with one row in the next day
                    rows.removeIf(row -> row[0] >= splitTimestamp);
                    final long ts = DAY1 + DAY + HOUR;
                    final long v = 1_000;
                    rows.add(new long[]{ts, v});
                    try (WalWriter walWriter = engine.getWalWriter(token)) {
                        final TableWriter.Row row = walWriter.newRow(ts);
                        row.putSym(1, "k" + v % 3);
                        row.putSym(2, "j" + v % 4);
                        row.putLong(3, v);
                        row.append();
                        walWriter.commitWithParams(splitTimestamp, Long.MAX_VALUE, WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE);
                    }
                },
                (table, rows) -> assertPartitionRows(table, "399\n1\n1\n")
        );
    }

    // An adaptive kill after in-place reseals of both days. The next start runs in NOSYNC: it recovers, opens and closes
    // the writer, and dies before the WAL apply commits anything. One more start follows. Every start reads the
    // save point's rows through the index, and the apply then reads every row.
    @Test
    public void testWriterOpenedWithoutApplyThenRestartKeepsSavePointFiles() throws Exception {
        setUpAdaptive();
        runWithCrashFacade(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL INDEX TYPE POSTING INCLUDE (v), v LONG) "
                    + "TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, s)");
            execute("INSERT INTO t VALUES " + row(DAY1 + 10 * HOUR, 0) + ", " + row(DAY1 + DAY + 10 * HOUR, 1));
            // The first apply takes the save point the kill recovers from.
            drainWalQueue();
            final TableToken token = engine.verifyTableName("t");
            try (PostingSealPurgeJob job = new PostingSealPurgeJob(engine)) {
                runPurgeJob(job);
                insertAndApply("t", row(DAY1 + 11 * HOUR, 2), job);
                insertAndApply("t", row(DAY1 + DAY + 11 * HOUR, 3), job);
                try (TableReader ignore = getReader(token)) {
                    insertAndApply("t", row(DAY1 + 12 * HOUR, 4), job);
                    insertAndApply("t", row(DAY1 + 13 * HOUR, 5), job);
                    insertAndApply("t", row(DAY1 + DAY + 12 * HOUR, 6), job);
                }
            }
            setCommitMode("nosync");
            kill(token);
            try (PostingSealPurgeJob ignore = new PostingSealPurgeJob(engine)) {
                assertSavePointRowsThroughIndex();
                try (TableWriter ignore2 = getWriter(token)) {
                    Assert.assertNotNull(ignore2);
                }
                assertSavePointRowsThroughIndex();
            }
            // The process dies before the apply commits anything.
            kill(token);
            try (PostingSealPurgeJob job = new PostingSealPurgeJob(engine)) {
                assertSavePointRowsThroughIndex();
                engine.notifyWalTxnRepublisher(token);
                drainWalQueue();
                runPurgeJob(job);
                assertQuery("SELECT count(), sum(v) FROM t").noLeakCheck().noRandomAccess().expectSize()
                        .returns("count\tsum\n7\t21\n");
                for (int k = 0; k < SYMBOLS; k++) {
                    long count = 0;
                    long sum = 0;
                    for (int v = k; v < 7; v += SYMBOLS) {
                        count++;
                        sum += v;
                    }
                    assertQuery("SELECT count(), sum(v) FROM t WHERE s = '" + (char) ('a' + k) + "'")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\tsum\n" + count + "\t" + sum + "\n");
                }
            }
        });
    }

    // The rows of threeDaySql(table, pass), through a WAL writer that the caller holds.
    private static void appendThreeDayPass(WalWriter walWriter, int pass) {
        for (int i = 0; i < ROWS_PER_PASS; i++) {
            final long v = (long) pass * ROWS_PER_PASS + i;
            final TableWriter.Row row = walWriter.newRow(DAY1 + (i % 3) * DAY + 10L * HOUR + pass * 600_000_000L + i * 30_000_000L);
            row.putSym(1, (char) ('a' + v % SYMBOLS));
            row.putSym(2, (char) ('p' + v % 3));
            row.putLong(3, v);
            row.append();
        }
    }

    private static void applyWithSavePoint() {
        node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_MAX_ROWS, 1);
        try {
            drainWalQueue();
        } finally {
            node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_MAX_ROWS, Long.MAX_VALUE);
        }
    }

    // Every partition directory holds the save point generations of each POSTING column of the three-day table.
    private static void assertOneGenerationPerPartitionAndColumn(String tableDir, String where) {
        final Map<String, List<String>> byPartitionAndColumn = new TreeMap<>();
        final List<String> files = sealedFiles(tableDir, SEALED_FILE_S_K);
        for (int i = 0, n = files.size(); i < n; i++) {
            final java.nio.file.Path file = Paths.get(files.get(i));
            final String name = file.getFileName().toString();
            final String key = file.getParent().getFileName() + "/" + name.substring(0, name.indexOf('.'));
            byPartitionAndColumn.computeIfAbsent(key, k -> new ArrayList<>()).add(name);
        }
        Assert.assertEquals(where + ": partitions and columns with sealed files " + byPartitionAndColumn.keySet(), 6, byPartitionAndColumn.size());
        for (Map.Entry<String, List<String>> e : byPartitionAndColumn.entrySet()) {
            assertSavePointGenerations(where, e.getKey(), e.getValue());
        }
    }

    // Every partition directory holds the save point generations of column s.
    private static void assertOnePostingGenerationPerPartition(String tableDir, String where) {
        final Map<String, List<String>> byPartition = new TreeMap<>();
        final List<String> files = sealedFiles(tableDir);
        for (int i = 0, n = files.size(); i < n; i++) {
            final java.nio.file.Path file = Paths.get(files.get(i));
            byPartition.computeIfAbsent(file.getParent().getFileName().toString(), k -> new ArrayList<>()).add(file.getFileName().toString());
        }
        Assert.assertFalse(where + ": no sealed files", byPartition.isEmpty());
        for (Map.Entry<String, List<String>> e : byPartition.entrySet()) {
            assertSavePointGenerations(where, e.getKey(), e.getValue());
        }
    }

    // At most two generations: the one the restored save point names, and the one the older save point names, which
    // recovery falls back to if the restored one is damaged and so stays until the next save point. Every cover file
    // belongs to one of them.
    private static void assertSavePointGenerations(String where, String key, List<String> names) {
        final List<String> sealTxns = new ArrayList<>();
        for (String name : names) {
            if (name.contains(".pv.")) {
                sealTxns.add(name.substring(name.lastIndexOf('.')));
            }
        }
        Assert.assertFalse(where + ": no .pv in " + key + ": " + names, sealTxns.isEmpty());
        Assert.assertTrue(where + ": more than two .pv in " + key + ": " + names, sealTxns.size() <= 2);
        for (String name : names) {
            Assert.assertTrue(where + ": a cover of another generation in " + key + ": " + names, sealTxns.contains(name.substring(name.lastIndexOf('.'))));
        }
    }

    // A table with a covering POSTING index on k and a plain one on j, and 400 rows in its first day, one second apart.
    // The first apply takes a save point. Then a row at 20:00, and one at 19:00 that splits the day, whose apply takes
    // a save point.
    private static void createSplitTable(String table, List<long[]> rows) throws Exception {
        execute("CREATE TABLE " + table + " (ts TIMESTAMP, k SYMBOL INDEX TYPE POSTING INCLUDE (v), j SYMBOL INDEX TYPE POSTING, "
                + "v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
        final StringBuilder sql = new StringBuilder("INSERT INTO ").append(table).append(" VALUES ");
        for (int i = 1; i <= 400; i++) {
            sql.append(i == 1 ? "" : ", ").append(splitTableRow(rows, DAY1 + i * 1_000_000L));
        }
        execute(sql);
        drainWalQueue();
        insertSplitTableRow(table, rows, DAY1 + 20 * HOUR);
        drainWalQueue();
        insertSplitTableRow(table, rows, DAY1 + 19 * HOUR);
        applyWithSavePoint();
        try (TableReader reader = getReader(engine.verifyTableName(table))) {
            Assert.assertEquals("the first day must split", 2, reader.getTxFile().getPartitionCount());
        }
    }

    // A killed process loses its in-memory purge queue, including what a writer published at close.
    private static void discardPurgeQueue() {
        final SCSequence subSeq = engine.getMessageBus().getPostingSealPurgeSubSeq();
        while (true) {
            final long cursor = subSeq.next();
            if (cursor == -2) {
                continue;
            }
            if (cursor < 0) {
                break;
            }
            subSeq.done(cursor);
        }
    }

    // A fresh process starts the purge log table with a new scoreboard.
    private static void evictPurgeLogScoreboard() {
        final TableToken logToken = engine.getTableTokenIfExists("sys.posting_seal_purge_log");
        if (logToken != null) {
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            engine.getTxnScoreboardPool().remove(logToken);
        }
    }

    // Fills the posting seal purge queue with tasks for a table that does not exist, as a purge job that does not keep
    // up would leave it.
    private static void fillPurgeQueue(TableToken liveToken) {
        final MPSequence pubSeq = engine.getMessageBus().getPostingSealPurgePubSeq();
        final RingQueue<PostingSealPurgeTask> queue = engine.getMessageBus().getPostingSealPurgeQueue();
        final TableToken missingToken = new TableToken("missing", "missing", null, liveToken.getTableId() + 1_000_000, false, false, false);
        int published = 0;
        while (true) {
            final long cursor = pubSeq.next();
            if (cursor == -2) {
                continue;
            }
            if (cursor < 0) {
                break;
            }
            queue.get(cursor).of(missingToken, "missing", TableUtils.COLUMN_NAME_TXN_NONE, published++, 0L, -1L,
                    PartitionBy.NONE, ColumnType.TIMESTAMP_MICRO, 0L, 0L);
            pubSeq.done(cursor);
        }
        Assert.assertTrue("the purge queue is full", published > 0);
    }

    private static long firstPartitionNameTxn(String table) {
        try (TableReader reader = getReader(engine.verifyTableName(table))) {
            return reader.getTxFile().getPartitionNameTxn(0);
        }
    }

    // Makes every removal so far durable, as a journal commit before a power loss would.
    private static void fsyncTableDirs(String tableDir) {
        final FilesFacade ff = engine.getConfiguration().getFilesFacade();
        try (Stream<java.nio.file.Path> paths = Files.walk(Paths.get(tableDir), 1)) {
            paths.filter(Files::isDirectory).forEach(dir -> {
                final long fd = ff.openRONoCache(Path.getThreadLocal(dir.toString()).$());
                Assert.assertTrue(fd > -1);
                ff.fsyncAndClose(fd);
            });
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static boolean hasSavePoint(TableToken token) {
        try (Path path = new Path()) {
            path.of(engine.getConfiguration().getDbRoot()).concat(token);
            return DurableEpochManifest.exists(engine.getConfiguration().getFilesFacade(), path, path.size());
        }
    }

    // The kinds of the index files the durability operations flush before they flush the filesystem, in order.
    private static List<String> indexFileFlushes(List<String> ops) {
        final List<String> kinds = new ArrayList<>();
        for (int i = 0, n = ops.size(); i < n && !ops.get(i).contains(" syncfs "); i++) {
            final String op = ops.get(i);
            final Matcher m = INDEX_FILE.matcher(op.substring(Math.max(op.lastIndexOf('/'), op.lastIndexOf('\\')) + 1));
            if (m.matches()) {
                kinds.add(m.group(1));
            }
        }
        return kinds;
    }

    private static void insertAndApply(String table, String values, PostingSealPurgeJob job) throws Exception {
        execute("INSERT INTO " + table + " VALUES " + values);
        drainWalQueue();
        runPurgeJob(job);
    }

    // One WAL commit of NEW_AND_OLDER_DAYS_ROWS rows over six days, of the values from 1,000: the three days of the
    // three-day table at 05:00, before every row they hold, and the three days after them.
    private static String newAndOlderDaysSql(String table) {
        final StringBuilder sql = new StringBuilder("INSERT INTO ").append(table).append(" VALUES ");
        for (int i = 0; i < NEW_AND_OLDER_DAYS_ROWS; i++) {
            final long v = 1_000 + i;
            final long ts = DAY1 + (i % 6) * DAY + 5L * HOUR + i * 30_000_000L;
            sql.append(i == 0 ? "" : ", ").append('(').append(ts).append("::timestamp, '")
                    .append((char) ('a' + v % SYMBOLS)).append("', '").append((char) ('p' + v % 3)).append("', ")
                    .append(v).append(')');
        }
        return sql.toString();
    }

    // One WAL commit of ROWS_PER_PASS rows in day 1, from 10:00 + 10 minutes per pass, after every earlier row.
    private static String passSql(int pass) {
        final long step = HOUR / 60;
        final long start = DAY1 + 10L * HOUR + pass * ROWS_PER_PASS * step;
        final StringBuilder sql = new StringBuilder("INSERT INTO t VALUES ");
        for (int i = 0; i < ROWS_PER_PASS; i++) {
            final long v = (long) pass * ROWS_PER_PASS + i;
            sql.append(i == 0 ? "" : ",").append('(').append(start + i * step).append("::timestamp, '")
                    .append((char) ('a' + v % SYMBOLS)).append("', ").append(v).append(')');
        }
        return sql.toString();
    }

    private static void insertSplitTableRow(String table, List<long[]> rows, long ts) throws Exception {
        execute("INSERT INTO " + table + " VALUES " + splitTableRow(rows, ts));
    }

    // A row of symbol v % SYMBOLS and value v.
    private static String row(long ts, long v) {
        return "(" + ts + "::timestamp, '" + (char) ('a' + v % SYMBOLS) + "', " + v + ")";
    }

    private static void runPurgeJob(PostingSealPurgeJob job) {
        for (int i = 0; i < 4; i++) {
            Os.sleep(1);
            job.run();
        }
    }

    private static void runPurgeJobs(PostingSealPurgeJob job, O3PartitionPurgeJob partitionPurge) {
        runPurgeJob(job);
        //noinspection StatementWithEmptyBody
        while (partitionPurge.run()) {
        }
    }

    // The sealed posting files of column s: every .pv and every cover file.
    private static List<String> sealedFiles(String tableDir) {
        return sealedFiles(tableDir, SEALED_FILE);
    }

    private static List<String> sealedFiles(String tableDir, Pattern sealedFile) {
        final List<String> files = new ArrayList<>();
        try (Stream<java.nio.file.Path> paths = Files.walk(Paths.get(tableDir))) {
            paths.filter(p -> sealedFile.matcher(p.getFileName().toString()).matches()).forEach(p -> files.add(p.toString()));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return files;
    }

    private static void setUpAdaptive() {
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
        // Every test here starts from an in-place commit resealing its partition's POSTING index, so that a .pv the
        // save point names is superseded and its purge row held open. Only the whole-partition rewrite reseals:
        // with merge-append on (the harness default) the index grows by a generation per commit and supersedes
        // nothing. Pin the production default.
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        // No periodic save point inside a test.
        setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_INTERVAL, 1_000_000_000L);
        setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_MAX_ROWS, Long.MAX_VALUE);
        // A crash takes no save point at writer close.
        setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_FLUSH_ON_CLOSE, "false");
        // Retry a held purge on every job run, so the job would remove the file as soon as nothing held it.
        setProperty(PropertyKey.CAIRO_SQL_COLUMN_PURGE_RETRY_DELAY, 1);
        setProperty(PropertyKey.CAIRO_SQL_COLUMN_PURGE_RETRY_DELAY_LIMIT, 1);
    }

    // Adds the next row of a split table at `ts` to `rows`: row n holds k = 'k' || n % 3, j = 'j' || n % 4 and v = n.
    private static String splitTableRow(List<long[]> rows, long ts) {
        final long v = rows.size() + 1;
        rows.add(new long[]{ts, v});
        return "(" + ts + "::TIMESTAMP, 'k" + v % 3 + "', 'j" + v % 4 + "', " + v + ")";
    }

    // One WAL commit of ROWS_PER_PASS rows over three days, each after every earlier row of its day: with DEDUP, the two
    // older partitions and the active one take the rows in place and reseal both POSTING columns there.
    private static String threeDaySql(String table, int pass) {
        final StringBuilder sql = new StringBuilder("INSERT INTO ").append(table).append(" VALUES ");
        for (int i = 0; i < ROWS_PER_PASS; i++) {
            final long v = (long) pass * ROWS_PER_PASS + i;
            final long ts = DAY1 + (i % 3) * DAY + 10L * HOUR + pass * 600_000_000L + i * 30_000_000L;
            sql.append(i == 0 ? "" : ", ").append('(').append(ts).append("::timestamp, '")
                    .append((char) ('a' + v % SYMBOLS)).append("', '").append((char) ('p' + v % 3)).append("', ")
                    .append(v).append(')');
        }
        return sql.toString();
    }

    // The count and sum of every symbol of both POSTING columns through their index, against the rows of passes 0 to
    // lastPass of the three-day table and the rows of newAndOlderDaysSql().
    private void assertNewAndOlderDaysRowsThroughIndex(String table, int lastPass, String where) throws Exception {
        final long[] count = new long[SYMBOLS + 3];
        final long[] sum = new long[SYMBOLS + 3];
        for (int i = 0, n = (lastPass + 1) * ROWS_PER_PASS + NEW_AND_OLDER_DAYS_ROWS; i < n; i++) {
            final long v = i < (lastPass + 1) * ROWS_PER_PASS ? i : 1_000 + i - (lastPass + 1) * ROWS_PER_PASS;
            count[(int) (v % SYMBOLS)]++;
            sum[(int) (v % SYMBOLS)] += v;
            count[SYMBOLS + (int) (v % 3)]++;
            sum[SYMBOLS + (int) (v % 3)] += v;
        }
        for (int k = 0; k < SYMBOLS + 3; k++) {
            final String filter = k < SYMBOLS ? "s = '" + (char) ('a' + k) + "'" : "k = '" + (char) ('p' + k - SYMBOLS) + "'";
            try {
                assertQuery("SELECT count(), sum(v) FROM " + table + " WHERE " + filter)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\tsum\n" + count[k] + "\t" + sum[k] + "\n");
            } catch (AssertionError e) {
                throw new AssertionError(where + ", " + filter + ": " + e.getMessage(), e);
            }
        }
    }

    // Three crashes, each after passes that reseal two older partitions and the active one in place, for a covering and
    // a plain POSTING column. After each recovery, one more commit, the next save point and a restart's purge jobs
    // leave one generation of each column in every partition.
    private void assertOneGenerationInEveryPartitionAfterCrashes(boolean powerLoss) throws Exception {
        setUpAdaptive();
        runWithCrashFacade(() -> {
            final TableToken token = createThreeDayTable("w");
            final String tableDir = Paths.get(root, token.getDirName()).toString();
            int pass = 0;
            for (int crash = 1; crash <= 3; crash++) {
                if (powerLoss) {
                    markDurableBaseline();
                }
                try (
                        PostingSealPurgeJob job = new PostingSealPurgeJob(engine);
                        O3PartitionPurgeJob partitionPurge = new O3PartitionPurgeJob(engine, 1)
                ) {
                    for (int i = 0; i < PASSES; i++) {
                        execute(threeDaySql("w", ++pass));
                        drainWalQueue();
                        runPurgeJobs(job, partitionPurge);
                        fsyncTableDirs(tableDir);
                    }
                }
                if (powerLoss) {
                    crashFf.powerLoss();
                    engine.releaseAllReaders();
                    engine.releaseAllWriters();
                    engine.releaseCrashOrphanedWriters();
                    discardPurgeQueue();
                    recoverAfterCrash(new TableToken[]{token});
                } else {
                    kill(token);
                    engine.notifyWalTxnRepublisher(token);
                    drainWalQueue();
                }
                evictPurgeLogScoreboard();
                Assert.assertFalse("recovery suspended the table", anyTableSuspended(token));
                assertThreeDayRowsThroughIndex("w", pass);
                savePointPass("w", ++pass);
                try (
                        PostingSealPurgeJob job = new PostingSealPurgeJob(engine);
                        O3PartitionPurgeJob partitionPurge = new O3PartitionPurgeJob(engine, 1)
                ) {
                    runPurgeJobs(job, partitionPurge);
                }
                assertThreeDayRowsThroughIndex("w", pass);
                assertOneGenerationPerPartitionAndColumn(tableDir, (powerLoss ? "power loss " : "kill ") + crash);
            }
        });
    }

    // Three crashes, each after in-place reseals since the last save point. After each recovery, one more commit, the
    // next save point and a restart's purge jobs leave one posting generation in the partition.
    private void assertOnePostingGenerationAfterCrashes(boolean powerLoss) throws Exception {
        setUpAdaptive();
        runWithCrashFacade(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL INDEX TYPE POSTING INCLUDE (v), v LONG) TIMESTAMP(ts) "
                    + "PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, s)");
            execute(passSql(0));
            drainWalQueue();
            final TableToken token = engine.verifyTableName("t");
            final String tableDir = Paths.get(root, token.getDirName()).toString();
            try (PostingSealPurgeJob job = new PostingSealPurgeJob(engine)) {
                runPurgeJob(job);
            }
            int pass = 0;
            for (int crash = 1; crash <= 3; crash++) {
                if (powerLoss) {
                    markDurableBaseline();
                }
                try (
                        PostingSealPurgeJob job = new PostingSealPurgeJob(engine);
                        O3PartitionPurgeJob partitionPurge = new O3PartitionPurgeJob(engine, 1)
                ) {
                    for (int i = 0; i < PASSES; i++) {
                        execute(passSql(++pass));
                        drainWalQueue();
                        runPurgeJobs(job, partitionPurge);
                        fsyncTableDirs(tableDir);
                    }
                }
                if (powerLoss) {
                    crashFf.powerLoss();
                    engine.releaseAllReaders();
                    engine.releaseAllWriters();
                    engine.releaseCrashOrphanedWriters();
                    discardPurgeQueue();
                    recoverAfterCrash(new TableToken[]{token});
                } else {
                    kill(token);
                    engine.notifyWalTxnRepublisher(token);
                    drainWalQueue();
                }
                evictPurgeLogScoreboard();
                Assert.assertFalse("recovery suspended the table", anyTableSuspended(token));
                assertRowsThroughIndex(pass);

                node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_MAX_ROWS, 1);
                execute(passSql(++pass));
                drainWalQueue();
                node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_MAX_ROWS, Long.MAX_VALUE);
                try (
                        PostingSealPurgeJob job = new PostingSealPurgeJob(engine);
                        O3PartitionPurgeJob partitionPurge = new O3PartitionPurgeJob(engine, 1)
                ) {
                    runPurgeJobs(job, partitionPurge);
                }
                assertRowsThroughIndex(pass);
                assertOnePostingGenerationPerPartition(tableDir, "crash " + crash);
            }
        });
    }

    private void assertPartitionRows(String table, String expected) throws Exception {
        assertQuery("SELECT numRows FROM table_partitions('" + table + "')")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("numRows\n" + expected);
    }

    // With the purge queue full, a table writer's close writes its ready purge tasks to sys.posting_seal_purge_log
    // itself, so closing the writers before the rollback opens the log table's writer. The restart must close that
    // writer too, or crash() refuses to roll back under its live mappings.
    private void assertRestartClosesPurgeLogWriter(Consumer<TableToken> restart) throws Exception {
        setUpAdaptive();
        runWithCrashFacade(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL INDEX TYPE POSTING INCLUDE (v), v LONG) "
                    + "TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, s)");
            execute("INSERT INTO t VALUES " + row(DAY1 + 10 * HOUR, 0) + ", " + row(DAY1 + DAY + 10 * HOUR, 1));
            drainWalQueue();
            final TableToken token = engine.verifyTableName("t");
            // Creates the purge log table, as a server start does.
            try (PostingSealPurgeJob job = new PostingSealPurgeJob(engine)) {
                runPurgeJob(job);
            }
            // Only the writer of t is in the pool at the restart.
            engine.releaseAllWriters();
            final int[] logWriterOpens = {0};
            try {
                fillPurgeQueue(token);
                // The in-place commit reseals day 1. Its purge task is ready after the commit, finds the queue full
                // and stays with the writer of t until its close.
                execute("INSERT INTO t VALUES " + row(DAY1 + 11 * HOUR, 2));
                drainWalQueue();
                markDurableBaseline();
                engine.setPoolListener((factoryType, thread, tableToken, event, segment, position) -> {
                    if (factoryType == PoolListener.SRC_WRITER && event == PoolListener.EV_CREATE
                            && tableToken != null && tableToken.getTableName().equals("sys.posting_seal_purge_log")) {
                        logWriterOpens[0]++;
                    }
                });
                try {
                    restart.accept(token);
                } finally {
                    engine.setPoolListener(null);
                }
            } finally {
                discardPurgeQueue();
            }
            Assert.assertEquals("the close of t opens the purge log writer", 1, logWriterOpens[0]);
            new RecoveryCoordinator(engine).recover();
            engine.notifyWalTxnRepublisher(token);
            drainWalQueue();
            evictPurgeLogScoreboard();
            Assert.assertFalse("recovery suspended the table", anyTableSuspended(token));
            assertSymbolRowsThroughIndex("t", 3);
        });
    }

    // The count and sum of every symbol through the index, against the rows of passes 0 to lastPass.
    private void assertRowsThroughIndex(int lastPass) throws Exception {
        final long[] count = new long[SYMBOLS];
        final long[] sum = new long[SYMBOLS];
        for (int pass = 0; pass <= lastPass; pass++) {
            for (int i = 0; i < ROWS_PER_PASS; i++) {
                final long v = (long) pass * ROWS_PER_PASS + i;
                count[(int) (v % SYMBOLS)]++;
                sum[(int) (v % SYMBOLS)] += v;
            }
        }
        for (int k = 0; k < SYMBOLS; k++) {
            // No leak check: it clears the engine's queues, which would lose the purge tasks the replay published.
            assertQuery("SELECT count(), sum(v) FROM t WHERE s = '" + (char) ('a' + k) + "'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\tsum\n" + count[k] + "\t" + sum[k] + "\n");
        }
    }

    // The count and sum of v of every key of a split table through both indexes, against `rows`, and the rows of every
    // key through both indexes, the covered ones for k, against a scan.
    private void assertSplitTableRowsThroughIndex(String table, List<long[]> rows, String where) throws Exception {
        try {
            // the keys k0 to k2, then j0 to j3
            for (int key = 0; key < 7; key++) {
                final int mod = key < 3 ? 3 : 4;
                final int value = key < 3 ? key : key - 3;
                final String filter = (key < 3 ? "k = 'k" : "j = 'j") + value + "'";
                long count = 0;
                long sum = 0;
                for (int i = 0, n = rows.size(); i < n; i++) {
                    if (rows.get(i)[1] % mod == value) {
                        count++;
                        sum += rows.get(i)[1];
                    }
                }
                assertQuery("SELECT count(), sum(v) FROM " + table + " WHERE " + filter)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\tsum\n" + count + "\t" + (count == 0 ? "null" : sum) + "\n");
                // k serves ts and v out of its covering index
                final String columns = key < 3 ? "ts, v" : "*";
                assertSqlCursors(
                        "SELECT " + columns + " FROM " + table + " WHERE " + filter.replace(" =", "::STRING ="),
                        "SELECT " + columns + " FROM " + table + " WHERE " + filter
                );
            }
        } catch (AssertionError | SqlException e) {
            throw new AssertionError(where + ": " + e.getMessage(), e);
        }
    }

    // The save point's rows through the index: one row in each day, v = 0 for symbol a and v = 1 for symbol b.
    private void assertSavePointRowsThroughIndex() throws Exception {
        for (int k = 0; k < 2; k++) {
            assertQuery("SELECT count(), sum(v) FROM t WHERE s = '" + (char) ('a' + k) + "'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\tsum\n1\t" + k + "\n");
        }
    }

    // The count and sum of every symbol of both POSTING columns through their index, against the rows of passes 0 to
    // lastPass of the three-day table.
    // Reads the table's first rows through the posting index, one symbol at a time.
    private void assertSymbolRowsThroughIndex(String table, int rows) throws Exception {
        for (int k = 0; k < SYMBOLS; k++) {
            long count = 0;
            long sum = 0;
            for (int v = k; v < rows; v += SYMBOLS) {
                count++;
                sum += v;
            }
            assertQuery("SELECT count(), sum(v) FROM " + table + " WHERE s = '" + (char) ('a' + k) + "'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\tsum\n" + count + "\t" + (count == 0 ? "null" : sum) + "\n");
        }
    }

    private void assertThreeDayRowsThroughIndex(String table, int lastPass) throws Exception {
        final long[] count = new long[SYMBOLS + 3];
        final long[] sum = new long[SYMBOLS + 3];
        for (int pass = 0; pass <= lastPass; pass++) {
            for (int i = 0; i < ROWS_PER_PASS; i++) {
                final long v = (long) pass * ROWS_PER_PASS + i;
                count[(int) (v % SYMBOLS)]++;
                sum[(int) (v % SYMBOLS)] += v;
                count[SYMBOLS + (int) (v % 3)]++;
                sum[SYMBOLS + (int) (v % 3)] += v;
            }
        }
        for (int k = 0; k < SYMBOLS + 3; k++) {
            final String filter = k < SYMBOLS ? "s = '" + (char) ('a' + k) + "'" : "k = '" + (char) ('p' + k - SYMBOLS) + "'";
            assertQuery("SELECT count(), sum(v) FROM " + table + " WHERE " + filter)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\tsum\n" + count[k] + "\t" + sum[k] + "\n");
        }
    }

    // A power loss or a kill after four in-place reseals since the save point. Recovery reads the save point's
    // .pv; the next start's purge job replays the rows the crash left open without keeping readers out; after the
    // next save point the partition holds one posting generation.
    private void crashBeforeNextSavePoint(boolean powerLoss) throws Exception {
        setUpAdaptive();
        runWithCrashFacade(() -> {
            // DEDUP sends every commit through the O3 path, which appends to the partition in place and reseals
            // its covering index there, so each commit supersedes the .pv and covers the previous one sealed.
            execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL INDEX TYPE POSTING INCLUDE (v), v LONG) TIMESTAMP(ts) "
                    + "PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, s)");
            execute(passSql(0));
            // The first apply takes the save point the crash recovers from.
            drainWalQueue();
            final TableToken token = engine.verifyTableName("t");
            final String tableDir = Paths.get(root, token.getDirName()).toString();

            final List<String> savePointFiles;
            final boolean[] kept;
            final int held;
            try (PostingSealPurgeJob job = new PostingSealPurgeJob(engine)) {
                // Files superseded inside the first commit are not the save point's; they go at once.
                runPurgeJob(job);
                Assert.assertEquals(0, job.getOutstandingPurgeTasks());
                savePointFiles = sealedFiles(tableDir);
                Assert.assertFalse("the save point has no .pv", savePointFiles.isEmpty());
                kept = new boolean[savePointFiles.size()];

                if (powerLoss) {
                    markDurableBaseline();
                }
                final long epochs = TestUtils.getMetricValue(engine, EPOCH_METRIC);
                int pass = 1;
                for (; pass <= PASSES / 2; pass++) {
                    execute(passSql(pass));
                    drainWalQueue();
                    runPurgeJob(job);
                }
                // A reader up to the crash holds the purge of the next .pv open: a window above the save point.
                try (TableReader ignore = getReader(token)) {
                    for (; pass <= PASSES; pass++) {
                        execute(passSql(pass));
                        drainWalQueue();
                        runPurgeJob(job);
                    }
                    held = job.getOutstandingPurgeTasks();
                }
                Assert.assertEquals("save point after the first apply", epochs, TestUtils.getMetricValue(engine, EPOCH_METRIC));

                final FilesFacade ff = engine.getConfiguration().getFilesFacade();
                for (int i = 0, n = savePointFiles.size(); i < n; i++) {
                    kept[i] = ff.exists(Path.getThreadLocal(savePointFiles.get(i)).$());
                }
                // Make every removal durable, as a journal commit before the power loss would.
                fsyncTableDirs(tableDir);
            }
            // The reseal of the save point's files waits for the pin, the one the reader held waits for the reader,
            // the others went at once.
            Assert.assertEquals(2, held);
            for (int i = 0; i < kept.length; i++) {
                Assert.assertTrue("removed before the next save point: " + savePointFiles.get(i), kept[i]);
            }

            if (powerLoss) {
                crashFf.powerLoss();
                engine.releaseAllReaders();
                engine.releaseAllWriters();
                engine.releaseCrashOrphanedWriters();
                discardPurgeQueue();
                recoverAfterCrash(new TableToken[]{token});
                evictPurgeLogScoreboard();
            } else {
                kill(token);
            }
            // The next start's purge job replays the open rows of its log and stays up, as on a server.
            try (PostingSealPurgeJob job = new PostingSealPurgeJob(engine)) {
                if (!powerLoss) {
                    engine.notifyWalTxnRepublisher(token);
                    drainWalQueue();
                }
                Assert.assertFalse("recovery suspended the table", anyTableSuspended(token));
                runPurgeJob(job);
                assertRowsThroughIndex(PASSES);

                // The next save point, then the purge jobs of another start.
                node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_MAX_ROWS, 1);
                execute(passSql(PASSES + 1));
                drainWalQueue();
                node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_MAX_ROWS, Long.MAX_VALUE);
                runPurgeJob(job);
            }
            try (
                    PostingSealPurgeJob job = new PostingSealPurgeJob(engine);
                    O3PartitionPurgeJob partitionPurge = new O3PartitionPurgeJob(engine, 1)
            ) {
                runPurgeJobs(job, partitionPurge);
            }
            assertRowsThroughIndex(PASSES + 1);
            assertOnePostingGenerationPerPartition(tableDir, powerLoss ? "power loss" : "kill");
        });
    }

    // A table with a covering and a plain POSTING column over three days, and its first save point.
    private TableToken createThreeDayTable(String table) throws Exception {
        execute("CREATE TABLE " + table + " (ts TIMESTAMP, s SYMBOL INDEX TYPE POSTING INCLUDE (v), k SYMBOL INDEX TYPE POSTING, "
                + "v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, s)");
        execute(threeDaySql(table, 0));
        // The first apply takes the save point.
        drainWalQueue();
        try (PostingSealPurgeJob job = new PostingSealPurgeJob(engine)) {
            runPurgeJob(job);
        }
        return engine.verifyTableName(table);
    }

    // A kill keeps every byte written but loses the process: its purge queue, scoreboards and sequencer state.
    // The restart recovers every adaptive table before it builds any writer job.
    private void kill(TableToken token) {
        engine.releaseAllReaders();
        engine.releaseAllWriters();
        engine.releaseCrashOrphanedWalWriters();
        engine.releaseAllWalWriters();
        discardPurgeQueue();
        engine.getTxnScoreboardPool().remove(token);
        engine.getTableSequencerAPI().resetForReboot(token);
        new RecoveryCoordinator(engine).recover();
        evictPurgeLogScoreboard();
    }

    // One more pass over the three days, applied with a save point.
    private void savePointPass(String table, int pass) throws Exception {
        node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_MAX_ROWS, 1);
        try {
            execute(threeDaySql(table, pass));
            drainWalQueue();
        } finally {
            node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_MAX_ROWS, Long.MAX_VALUE);
        }
    }

    // Switches the instance mode and checks that the configuration reports it.
    private void setCommitMode(String mode) {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, mode);
        Assert.assertEquals(mode, CommitMode.toString(engine.getConfiguration().getCommitMode()));
    }

    // A power loss at every durability operation of the apply of the WAL transaction `write` logs, which squashes or
    // removes a split, and of the save point after it up to its flush of the filesystem, after which every file the
    // apply wrote is flushed. The seals of the apply flush their key files alone. After recovery and replay, and after
    // a late row that reseals the recovered index and takes the next save point, every row reads back through both
    // indexes.
    private void sweepHousekeepingSeal(SplitTableStep setUp, SplitTableStep write, SplitTableStep done) throws Exception {
        runWithCrashFacade(() -> {
            // the save point covers a seal only where it flushes the whole filesystem
            crashFf.setSyncfsFileSystemWide(true);
            int op = 1;
            while (sweepHousekeepingSealAt(setUp, write, done, op)) {
                op++;
            }
            Assert.assertTrue("operations swept: " + op, op > 4);
        });
    }

    // The power loss of sweepHousekeepingSeal() at the op-th operation. Returns false when it came at the save point's
    // flush of the filesystem.
    private boolean sweepHousekeepingSealAt(SplitTableStep setUp, SplitTableStep write, SplitTableStep done, int op) throws Exception {
        final String table = "h" + op;
        final List<long[]> rows = new ArrayList<>();
        setUp.run(table, rows);
        final TableToken token = engine.verifyTableName(table);
        try (
                PostingSealPurgeJob job = new PostingSealPurgeJob(engine);
                O3PartitionPurgeJob partitionPurge = new O3PartitionPurgeJob(engine, 1)
        ) {
            runPurgeJobs(job, partitionPurge);
        }
        fsyncTableDirs(Paths.get(root, token.getDirName()).toString());
        markDurableBaseline();
        // The WAL transaction is in the WAL; the sweep covers its apply and the save point after it.
        write.run(table, rows);
        final Set<Long> fds = new HashSet<>(crashFf.noCacheOpenFdsSnapshot());
        final int opsBefore = crashFf.durabilityOpCount();
        int crashOp = opsBefore + op;
        crashFf.armCrashAt(crashOp);
        try {
            drainWalQueue();
        } catch (CrashSimulationError ignore) {
            // the power loss
        }
        if (crashFf.isCrashArmed()) {
            // The apply made fewer operations: the power loss comes in the save point.
            final int applyOps = crashFf.durabilityOpCount() - opsBefore;
            crashFf.armCrashAt(0);
            final List<String> ops = crashFf.durabilityOpLog().subList(opsBefore, opsBefore + applyOps);
            final List<String> indexFlushes = indexFileFlushes(ops);
            Assert.assertFalse("no index file flushed: " + ops, indexFlushes.isEmpty());
            Assert.assertEquals("index files flushed: " + ops, Collections.nCopies(indexFlushes.size(), "pk"), indexFlushes);
            done.run(table, rows);
            assertQuery("SELECT ts, v FROM " + table + " WHERE k = 'k0'")
                    .noLeakCheck()
                    .withBatchPlanContaining("Index Scan", "covering index: k")
                    .assertsPlanContaining("CoveringIndex on: k");
            assertQuery("SELECT * FROM " + table + " WHERE j = 'j0'")
                    .noLeakCheck()
                    // BATCH switches between Index Scan (100/400) and Frame Scan (101/401) across the 1/4 selectivity threshold.
                    .withBatchPlanContaining("j = 'j0'")
                    .withBatchPlanNotContaining("Table Scan")
                    .assertsPlanContaining("Index forward scan on: j");
            insertSplitTableRow(table, rows, DAY1 + DAY + 3 * HOUR);
            crashOp = crashFf.durabilityOpCount() + op - applyOps;
            crashFf.armCrashAt(crashOp);
            try {
                applyWithSavePoint();
            } catch (CrashSimulationError ignore) {
                // the power loss
            }
            Assert.assertFalse("the save point did not flush the filesystem", crashFf.isCrashArmed());
        }
        final String where = "power loss at " + crashFf.durabilityOpLog().get(crashOp - 1);
        engine.releaseAllReaders();
        engine.releaseAllWriters();
        engine.releaseCrashOrphanedWriters();
        reclaimLingeringNonCacheFds(fds);
        discardPurgeQueue();
        recoverAfterCrash(new TableToken[]{token});
        evictPurgeLogScoreboard();
        Assert.assertFalse(where + ": recovery suspended the table", anyTableSuspended(token));
        assertSplitTableRowsThroughIndex(table, rows, where);
        insertSplitTableRow(table, rows, DAY1 + 500_000L);
        applyWithSavePoint();
        assertSplitTableRowsThroughIndex(table, rows, where + ", after a late row and the next save point");
        // A smaller database keeps the next power loss quick.
        execute("DROP TABLE " + table);
        drainWalQueue();
        drainPurgeJob();
        return !where.contains(" syncfs ");
    }

    @FunctionalInterface
    private interface SplitTableStep {
        // `rows` holds {ts, v} of every row of the table
        void run(String table, List<long[]> rows) throws Exception;
    }
}
