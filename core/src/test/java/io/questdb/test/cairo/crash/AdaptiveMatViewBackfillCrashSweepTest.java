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
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.RecoveryCoordinator;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.file.BlockFileWriter;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.std.Files;
import io.questdb.std.str.Path;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;

/**
 * Does a user backfill into a materialized view with a REFRESH LIMIT keep its row after a crash at every durability
 * op, or a kill at every kill point, of its WAL commit and apply?
 *
 * <h3>What keeps the row</h3>
 * A refresh never replaces a bucket below {@code frontier - LIMIT}, where the backfill frontier is the end of the
 * newest backfilled bucket plus the LIMIT. So the frontier keeps a backfilled row when the refresh anchor,
 * {@code min(max(base max ts, view max ts), now)}, moves back. The WAL apply of a backfill writes the frontier to the
 * view's {@code _mv.s} before it commits the rows, see {@code ApplyWal2TableJob.processWalCommit()}. A boot reads the
 * frontier of an applied backfill from {@code _mv.s}, and seeds the accepted frontier of a backfill that the view's WAL
 * holds unapplied, see {@code CairoEngine.loadMatViewUnappliedWal()}.
 *
 * <h3>The workload</h3>
 * A WAL table {@code base_price} with rows on two days and a MANUAL DEFERRED view {@code price_1h} =
 * {@code last(price)} per hour, with REFRESH LIMIT 1 HOUR, at a pinned clock of 2024-09-11T06:00. The commit phase
 * writes {@code b 99.0} at 2024-09-10T11:20 into the view and applies it. The row's bucket ends at 12:00, so the
 * frontier is 13:00. A refresh under the current LIMIT commits a floor that covers every accepted backfill, which would
 * hide a lost frontier, so the view never refreshes under the LIMIT before the commit phase. Two setups:
 * <ul>
 *   <li>without a state file: the view never refreshed, so the apply creates {@code _mv.s};</li>
 *   <li>with a state file: the view refreshed once, before the SET REFRESH LIMIT, so the apply rewrites a
 *       {@code _mv.s} that holds a refresh state.</li>
 * </ul>
 *
 * <h3>Which crashes show the order</h3>
 * Under ADAPTIVE the apply's save point makes the view's {@code _txn} and {@code _mv.s} durable together, and a crash
 * before it replays the WAL, so no power loss tells a frontier written before the data commit from one written after
 * it. A SYNC power loss and a kill can: with a state file, each sweep has a crash point between the {@code _txn} write
 * and the {@code _mv.s} write of a persist moved past the commit. The kill sweep without a state file has none, so it
 * covers the recovery of a new {@code _mv.s} only. SYNC makes no new directory entry durable (see
 * {@link DirectoryBarrierCrashTest}), so its sweep runs only with a state file. A negative control removes the flushes
 * of {@code _mv.s} from the SYNC sweep, which must then go red.
 * <p>
 * Under an adaptive group window the sequencer's log of a commit is flushed at the writer's group flush, and the apply
 * can run before it, while ingestion holds the writer. A SQL INSERT returns its writer to the pool, which runs the group
 * flush, so those sweeps write the row through a WAL writer that they return after the apply. A power loss may then keep
 * the frontier and lose the backfill, which only over-protects the bucket. A filesystem-wide {@code syncfs} makes the
 * new {@code _mv.s} durable together with the log, so only the sweep without one reaches that state.
 *
 * <h3>Modelling the boot</h3>
 * As in {@link AdaptiveMatViewBaseChangeCrashSweepTest}, {@link #recoverAfterCrash} drops the view's definition and
 * state, which live in memory, and loads them from disk after {@link RecoveryCoordinator#recover()} and before the WAL
 * apply. It records what the load found.
 *
 * <h3>The oracle</h3>
 * The durable progress of the backfill is one of these stages, non-decreasing in k:
 * <ol start="0">
 *   <li>nothing durable: the view's WAL lacks the backfill, the load seeds no frontier and reads none (under a group
 *       window it may read the frontier);</li>
 *   <li>the WAL record durable: the load seeds the accepted frontier 13:00 from the unapplied record;</li>
 *   <li>the state file durable as well: the load also reads the frontier 13:00 from {@code _mv.s};</li>
 *   <li>the apply durable: the load reads the frontier 13:00 from {@code _mv.s} and seeds none.</li>
 * </ol>
 * At every crash point: no table is suspended, the view is valid and keeps the refresh state of its {@code _mv.s}, and
 * after the WAL apply, where stage 0 writes the backfill again, the view holds the row, with the frontier 13:00 in
 * memory and in {@code _mv.s}. Then {@code DROP PARTITION} of the newest base day and a base row at 11:40 move the
 * anchor to 11:40, whose boundary 10:40 lies below the row's bucket: an INCREMENTAL refresh, then a FULL one, must keep
 * the row, and a base row past the frozen zone must still reach the view. The first crash point keeps nothing, or after
 * a kill at most the WAL record, the last keeps the apply, and some point keeps the state file without the apply.
 */
public class AdaptiveMatViewBackfillCrashSweepTest extends AbstractAdaptiveCrashSweepTest {
    // the end of the backfilled bucket [11:00, 12:00), and the frontier: the bucket end plus the REFRESH LIMIT
    private static final long BACKFILL_BUCKET_END = parseFloorPartialTimestamp("2024-09-10T12:00:00");
    private static final long BACKFILL_FRONTIER = parseFloorPartialTimestamp("2024-09-10T13:00:00");
    private static final String BACKFILL_ROW = "b\t99.0\t2024-09-10T11:20:00.000000Z\n";
    private static final String BACKFILL_SQL = "INSERT INTO price_1h VALUES ('b', 99.0, '2024-09-10T11:20:00.000000Z')";
    private static final long BACKFILL_TS = parseFloorPartialTimestamp("2024-09-10T11:20:00");
    private static final String CREATE_VIEW_SQL = "CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS ("
            + "SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h) PARTITION BY DAY";
    // a group window that the pinned clock never runs out, so only a writer's return to the pool flushes its batch
    private static final long GROUP_WINDOW_US = 50_000;
    private static final String LOST_FRONTIER_MESSAGE = "durably applied backfill must have its frontier in _mv.s";
    // a base row past the frozen zone: the anchor moves to 14:00, whose boundary 13:00 lies below its bucket
    private static final String MANAGED_ZONE_ROW = "a\t6.0\t2024-09-10T14:00:00.000000Z\n";
    private static final int STAGE_APPLIED_DURABLE = 3;
    private static final int STAGE_NOTHING_DURABLE = 0;
    private static final int STAGE_STATE_FILE_DURABLE = 2;
    private static final int STAGE_WAL_DURABLE = 1;
    // the rows of the refresh that the setup with a state file runs before the SET REFRESH LIMIT
    private static final String VIEW_REFRESHED_ROWS = "a\t1.0\t2024-09-10T10:00:00.000000Z\na\t2.0\t2024-09-10T11:00:00.000000Z\n";
    // what the boot load of recoverAfterCrash() found, before the WAL apply
    private long bootAcceptedBucketEnd;
    private long bootAcceptedFrontier;
    private long bootAppliedSeqTxn;
    private long bootLastRefreshBaseTxn;
    private long bootPersistedBucketEnd;
    private long bootPersistedFrontier;
    private long bootSeqTxn;

    @Test
    public void testBackfillWithStateFileSurvivesAdaptivePowerLoss() throws Exception {
        runInCommitMode(CommitMode.ADAPTIVE, 0, () -> assertPowerLossSweep(new BackfillWorkload(true, false, false)));
    }

    @Test
    public void testBackfillWithStateFileSurvivesKill() throws Exception {
        runInCommitMode(CommitMode.NOSYNC, 0, () -> assertKillSweep(new BackfillWorkload(true, false, true)));
    }

    @Test
    public void testBackfillWithStateFileSurvivesSyncPowerLoss() throws Exception {
        runInCommitMode(CommitMode.SYNC, 0, () -> assertPowerLossSweep(new BackfillWorkload(true, false, false)));
    }

    @Test
    public void testBackfillWithoutStateFileSurvivesAdaptivePowerLoss() throws Exception {
        runInCommitMode(CommitMode.ADAPTIVE, 0, () -> assertPowerLossSweep(new BackfillWorkload(false, false, false)));
    }

    @Test
    public void testBackfillWithoutStateFileSurvivesAdaptivePowerLossWithGroupWindow() throws Exception {
        runInCommitMode(CommitMode.ADAPTIVE, GROUP_WINDOW_US, () -> {
            Assert.assertEquals(GROUP_WINDOW_US, engine.getConfiguration().getAdaptiveCommitGroupWindowUs());
            assertPowerLossSweep(new BackfillWorkload(false, true, false));
        });
    }

    @Test
    public void testBackfillWithoutStateFileSurvivesAdaptivePowerLossWithGroupWindowWithoutFsWideSyncfs() throws Exception {
        runInCommitMode(CommitMode.ADAPTIVE, GROUP_WINDOW_US, () -> {
            Assert.assertEquals(GROUP_WINDOW_US, engine.getConfiguration().getAdaptiveCommitGroupWindowUs());
            // The save point flushes the view's directory, which makes the new _mv.s durable, before it flushes the
            // sequencer's log: a crash in between keeps the frontier and loses the backfill.
            crashFf.setSyncfsFileSystemWide(false);
            assertPowerLossSweep(new BackfillWorkload(false, true, false));
        });
    }

    @Test
    public void testBackfillWithoutStateFileSurvivesAdaptivePowerLossWithoutFsWideSyncfs() throws Exception {
        runInCommitMode(CommitMode.ADAPTIVE, 0, () -> {
            // the save point flushes the table's files one by one, as on macOS
            crashFf.setSyncfsFileSystemWide(false);
            assertPowerLossSweep(new BackfillWorkload(false, false, false));
        });
    }

    @Test
    public void testBackfillWithoutStateFileSurvivesKill() throws Exception {
        runInCommitMode(CommitMode.NOSYNC, 0, () -> assertKillSweep(new BackfillWorkload(false, false, true)));
    }

    @Test
    public void testSyncSweepGoesRedWithoutStateFileFlush() throws Exception {
        runInCommitMode(CommitMode.SYNC, 0, () -> {
            final Throwable red = assertSweepGoesRedWithNeuteredFlushes(
                    new BackfillWorkload(true, false, false),
                    "the flushes of the view's _mv.s",
                    // The first io.questdb.cairo frame of the _mv.s msync is MemoryCMARWImpl.sync, which the _txn msync
                    // shares, so the predicate looks for the state file's writer on the whole stack: in the commit
                    // phase only _mv.s goes through a BlockFileWriter.
                    _ -> StackWalker.getInstance().walk(frames -> frames.anyMatch(
                            frame -> frame.getClassName().equals(BlockFileWriter.class.getName())
                    ))
            );
            TestUtils.assertContains(red.getMessage(), LOST_FRONTIER_MESSAGE);
        });
    }

    /**
     * Drops the view's definition and state and loads them from disk after recovery and before the WAL apply, as a
     * booting server does, and records what the load found, see the class description.
     */
    @Override
    protected void recoverAfterCrash(TableToken[] tokens) {
        simulateRestart(tokens);
        new RecoveryCoordinator(engine).recover();
        final TableToken mvTt = engine.verifyTableName("price_1h");
        engine.getDependentViewGraph().removeView(mvTt);
        engine.getMatViewStateStore().removeViewState(mvTt);
        bootAppliedSeqTxn = readOnDiskTxnSeqTxn(mvTt, PartitionBy.DAY);
        engine.buildViewGraphs();
        final MatViewState state = engine.getMatViewStateStore().getViewState(mvTt);
        bootPersistedFrontier = state.getPersistedBackfillFrontier();
        bootPersistedBucketEnd = state.getPersistedBackfillBucketEnd();
        bootAcceptedFrontier = state.getAcceptedBackfillFrontier();
        bootAcceptedBucketEnd = state.getAcceptedBackfillBucketEnd();
        bootLastRefreshBaseTxn = state.getLastRefreshBaseTxn();
        bootSeqTxn = engine.getTableSequencerAPI().lastTxn(mvTt);
        for (TableToken tt : tokens) {
            engine.notifyWalTxnRepublisher(tt);
        }
        drainWalQueue();
    }

    // Asserts the stages of a sweep: non-decreasing in k, the apply durable at the last point, and the state file
    // durable without the apply at some point, which no SYNC or kill point shows when the frontier is written after the
    // data commit.
    private static void assertStages(SweepResult r) {
        final int[] stages = r.recoveredByK();
        final String stagesByK = Arrays.toString(Arrays.copyOfRange(stages, r.firstSweptK, r.lastSweptK + 1));
        boolean hasStateFileStage = false;
        for (int k = r.firstSweptK; k <= r.lastSweptK; k++) {
            if (k > r.firstSweptK) {
                Assert.assertTrue("the recovered stage must be non-decreasing at k=" + k + ", stages: " + stagesByK,
                        stages[k] >= stages[k - 1]);
            }
            hasStateFileStage |= stages[k] == STAGE_STATE_FILE_DURABLE;
        }
        Assert.assertEquals("the last crash point must keep the apply, stages: " + stagesByK,
                STAGE_APPLIED_DURABLE, stages[r.lastSweptK]);
        Assert.assertTrue("some crash point must keep the state file without the apply, stages: " + stagesByK,
                hasStateFileStage);
    }

    private void assertKillSweep(BackfillWorkload workload) throws Exception {
        final SweepResult r = forEachKillPoint(workload);
        LOG.info().$("[mat-view backfill kill sweep] N=").$(r.n)
                .$(", stageByK=").$(Arrays.toString(r.recoveredByK())).$();
        assertStages(r);
        // A kill keeps the page cache, and the commit phase can pass its first kill point after the sequencer record,
        // which the kill then keeps.
        Assert.assertTrue("the first kill point must not keep the state file",
                r.recoveredByK()[r.firstSweptK] <= STAGE_WAL_DURABLE);
    }

    private void assertPowerLossSweep(BackfillWorkload workload) throws Exception {
        final SweepResult r = forEachAdaptiveCrashPoint(workload);
        LOG.info().$("[mat-view backfill power-loss sweep] N=").$(r.n)
                .$(", stageByK=").$(Arrays.toString(r.recoveredByK())).$();
        Assert.assertFalse("the cap must not truncate the sweep", r.truncated);
        assertStages(r);
        // The WAL writer flushes its columns and events before it sequences the commit.
        Assert.assertEquals("the first crash point must keep nothing of the backfill",
                STAGE_NOTHING_DURABLE, r.recoveredByK()[r.firstSweptK]);
    }

    private void runInCommitMode(int commitMode, long groupWindowUs, TestUtils.LeakProneCode body) throws Exception {
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, CommitMode.toString(commitMode));
        setProperty(PropertyKey.CAIRO_ADAPTIVE_COMMIT_GROUP_WINDOW, groupWindowUs);
        // under ADAPTIVE, a save point after every apply, so the commit phase's apply takes one
        setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_INTERVAL, 0);
        try {
            Assert.assertEquals(commitMode, engine.getConfiguration().getCommitMode());
            runWithCrashFacade(() -> {
                crashFf.modelSharedJournal = false;
                body.run();
            });
        } finally {
            setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
            setProperty(PropertyKey.CAIRO_ADAPTIVE_COMMIT_GROUP_WINDOW, "0");
            setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_INTERVAL, 1000);
        }
    }

    private final class BackfillWorkload implements AdaptiveCrashWorkload {
        private final boolean isAppliedBeforeGroupFlush;
        private final boolean isKillSweep;
        private final boolean isWithStateFile;
        private long backfillSeqTxn;
        private TableToken baseTt;
        private TableToken mvTt;

        BackfillWorkload(boolean isWithStateFile, boolean isAppliedBeforeGroupFlush, boolean isKillSweep) {
            this.isWithStateFile = isWithStateFile;
            this.isAppliedBeforeGroupFlush = isAppliedBeforeGroupFlush;
            this.isKillSweep = isKillSweep;
        }

        @Override
        public void commit() throws Exception {
            try {
                if (isAppliedBeforeGroupFlush) {
                    try (WalWriter writer = engine.getWalWriter(mvTt)) {
                        final TableWriter.Row row = writer.newRow(BACKFILL_TS);
                        row.putSym(0, "b");
                        row.putDouble(1, 99.0);
                        row.append();
                        writer.commit();
                        // The clock is pinned, so the group window never runs out: the apply runs before the group
                        // flush, which the writer's return to the pool runs.
                        drainWalQueue();
                    }
                } else {
                    execute(BACKFILL_SQL);
                    drainWalQueue();
                }
            } catch (Throwable th) {
                rethrowFiredCrash();
                throw th;
            }
            // The WAL apply turns a crash into a suspended view instead of throwing it, so the phase rethrows a crash
            // that fired on the way, as AdaptiveMatViewBaseChangeCrashSweepTest does.
            rethrowFiredCrash();
        }

        @Override
        public int oracle(int k, int n) throws Exception {
            final String at = isKillSweep
                    ? "kill point k=" + k + " of " + n + ": "
                    : "k=" + k + " of " + n + " (op " + phaseDurabilityOp(k) + "): ";
            for (TableToken tt : new TableToken[]{baseTt, mvTt}) {
                Assert.assertFalse(at + tt.getTableName() + " must not be suspended after recovery",
                        engine.getTableSequencerAPI().isSuspended(tt));
            }
            final MatViewState state = engine.getMatViewStateStore().getViewState(mvTt);
            Assert.assertFalse(at + "the view must be valid after recovery: " + state.getInvalidationReasonForReport(), state.isInvalid());
            Assert.assertEquals(at + "the boot must find the refresh state of the setup in _mv.s",
                    setupLastRefreshBaseTxn(), bootLastRefreshBaseTxn);

            final int stage;
            if (bootSeqTxn < backfillSeqTxn) {
                Assert.assertTrue(at + "a lost WAL record cannot leave the backfill applied", bootAppliedSeqTxn < backfillSeqTxn);
                Assert.assertEquals(at + "no unapplied backfill to seed a frontier", Long.MIN_VALUE, bootAcceptedFrontier);
                Assert.assertEquals(at + "no unapplied backfill to seed a bucket end", Long.MIN_VALUE, bootAcceptedBucketEnd);
                if (isAppliedBeforeGroupFlush && bootPersistedFrontier != Long.MIN_VALUE) {
                    // the apply wrote the frontier before the group flush of the WAL record: over-protection
                    Assert.assertEquals(at + "boot frontier", BACKFILL_FRONTIER, bootPersistedFrontier);
                    Assert.assertEquals(at + "boot bucket end", BACKFILL_BUCKET_END, bootPersistedBucketEnd);
                } else {
                    Assert.assertEquals(at + "no frontier without the backfill", Long.MIN_VALUE, bootPersistedFrontier);
                    Assert.assertEquals(at + "no bucket end without the backfill", Long.MIN_VALUE, bootPersistedBucketEnd);
                }
                stage = STAGE_NOTHING_DURABLE;
            } else if (bootAppliedSeqTxn < backfillSeqTxn) {
                Assert.assertEquals(at + "the boot must seed the frontier of the unapplied backfill",
                        BACKFILL_FRONTIER, bootAcceptedFrontier);
                Assert.assertEquals(at + "the boot must seed the bucket end of the unapplied backfill",
                        BACKFILL_BUCKET_END, bootAcceptedBucketEnd);
                if (bootPersistedFrontier == Long.MIN_VALUE) {
                    Assert.assertEquals(at + "no bucket end without the frontier", Long.MIN_VALUE, bootPersistedBucketEnd);
                    stage = STAGE_WAL_DURABLE;
                } else {
                    Assert.assertEquals(at + "boot frontier", BACKFILL_FRONTIER, bootPersistedFrontier);
                    Assert.assertEquals(at + "boot bucket end", BACKFILL_BUCKET_END, bootPersistedBucketEnd);
                    stage = STAGE_STATE_FILE_DURABLE;
                }
            } else {
                Assert.assertEquals(at + LOST_FRONTIER_MESSAGE, BACKFILL_FRONTIER, bootPersistedFrontier);
                Assert.assertEquals(at + "durably applied backfill must have its bucket end in _mv.s",
                        BACKFILL_BUCKET_END, bootPersistedBucketEnd);
                Assert.assertEquals(at + "no unapplied backfill to seed a frontier", Long.MIN_VALUE, bootAcceptedFrontier);
                stage = STAGE_APPLIED_DURABLE;
            }

            final String setupRows = isWithStateFile ? VIEW_REFRESHED_ROWS : "";
            if (stage == STAGE_NOTHING_DURABLE) {
                assertViewRows(at + "the view must not hold a lost backfill", setupRows);
                execute(BACKFILL_SQL);
                drainWalQueue();
            }
            final String backfilledRows = setupRows + BACKFILL_ROW;
            assertViewRows(at + "the view must hold the backfill after the apply", backfilledRows);
            Assert.assertEquals(at + "frontier after the apply", BACKFILL_FRONTIER, state.getBackfillFrontier());
            Assert.assertEquals(at + "bucket end after the apply", BACKFILL_BUCKET_END, state.getBackfillBucketEnd());
            Assert.assertEquals(at + "persisted frontier after the apply", BACKFILL_FRONTIER, state.getPersistedBackfillFrontier());
            Assert.assertEquals(at + "persisted bucket end after the apply", BACKFILL_BUCKET_END, state.getPersistedBackfillBucketEnd());

            // The anchor moves back to the base row at 11:40, and the base row gives the INCREMENTAL refresh the
            // backfilled bucket to replace. Only the frontier keeps the row: no refresh committed a floor under the LIMIT.
            execute("ALTER TABLE base_price DROP PARTITION LIST '2024-09-11'");
            execute("INSERT INTO base_price VALUES ('a', 5.0, '2024-09-10T11:40:00.000000Z')");
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainWalAndMatViewQueues();
            Assert.assertFalse(at + "the view must stay valid after INCREMENTAL: " + state.getInvalidationReasonForReport(), state.isInvalid());
            assertViewRows(at + "INCREMENTAL must keep the backfill", backfilledRows);
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();
            Assert.assertFalse(at + "the view must stay valid after FULL: " + state.getInvalidationReasonForReport(), state.isInvalid());
            assertViewRows(at + "FULL must keep the backfill", backfilledRows);

            execute("INSERT INTO base_price VALUES ('a', 6.0, '2024-09-10T14:00:00.000000Z')");
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainWalAndMatViewQueues();
            Assert.assertFalse(at + "the view must stay valid after a refresh of the managed zone: "
                    + state.getInvalidationReasonForReport(), state.isInvalid());
            assertViewRows(at + "a base row past the frozen zone must reach the view", backfilledRows + MANAGED_ZONE_ROW);
            return stage;
        }

        @Override
        public TableToken[] setup(int iteration) throws Exception {
            setCurrentMicros(parseFloorPartialTimestamp("2024-09-11T06:00:00"));
            teardown();
            execute("CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            if (isWithStateFile) {
                execute("INSERT INTO base_price VALUES ('a', 1.0, '2024-09-10T10:30:00.000000Z'), ('a', 2.0, '2024-09-10T11:00:00.000000Z')");
                drainWalQueue();
                execute(CREATE_VIEW_SQL);
                drainWalQueue();
                execute("REFRESH MATERIALIZED VIEW price_1h FULL");
                drainWalAndMatViewQueues();
                execute("INSERT INTO base_price VALUES ('a', 3.0, '2024-09-11T05:00:00.000000Z')");
            } else {
                execute("""
                        INSERT INTO base_price VALUES
                        ('a', 1.0, '2024-09-10T10:30:00.000000Z'),
                        ('a', 2.0, '2024-09-10T11:00:00.000000Z'),
                        ('a', 3.0, '2024-09-11T05:00:00.000000Z')""");
                drainWalQueue();
                execute(CREATE_VIEW_SQL);
            }
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalAndMatViewQueues();
            baseTt = engine.verifyTableName("base_price");
            mvTt = engine.verifyTableName("price_1h");
            backfillSeqTxn = engine.getTableSequencerAPI().lastTxn(mvTt) + 1;
            Assert.assertEquals("the setup must leave _mv.s " + (isWithStateFile ? "present" : "absent"),
                    isWithStateFile, hasStateFile());
            final MatViewState state = engine.getMatViewStateStore().getViewState(mvTt);
            Assert.assertFalse("the view must be valid before the commit phase", state.isInvalid());
            Assert.assertEquals(setupLastRefreshBaseTxn(), state.getLastRefreshBaseTxn());
            Assert.assertEquals(Long.MIN_VALUE, state.getBackfillFrontier());
            Assert.assertEquals(Long.MIN_VALUE, state.getAcceptedBackfillFrontier());
            assertViewRows("the view after setup", isWithStateFile ? VIEW_REFRESHED_ROWS : "");
            return new TableToken[]{baseTt, mvTt};
        }

        @Override
        public void teardown() throws Exception {
            execute("DROP MATERIALIZED VIEW IF EXISTS price_1h");
            execute("DROP TABLE IF EXISTS base_price");
            drainWalAndMatViewQueues();
        }

        private void assertViewRows(String message, String rows) throws Exception {
            try {
                assertQuery("price_1h ORDER BY ts, sym").noLeakCheck().timestamp("ts").expectSize().returns("sym\tprice\tts\n" + rows);
            } catch (AssertionError e) {
                throw new AssertionError(message + ": " + e.getMessage(), e);
            }
        }

        private boolean hasStateFile() {
            try (Path path = new Path()) {
                path.of(engine.getConfiguration().getDbRoot()).concat(mvTt).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME);
                return Files.exists(path.$());
            }
        }

        private void rethrowFiredCrash() {
            final CrashSimulationError fired = crashFf.getFiredCrash();
            if (fired != null) {
                throw fired;
            }
        }

        // The base txn of the refresh that the setup with a state file runs, the base's first insert; without a state
        // file the view never refreshed.
        private long setupLastRefreshBaseTxn() {
            return isWithStateFile ? 1 : -1;
        }
    }
}
