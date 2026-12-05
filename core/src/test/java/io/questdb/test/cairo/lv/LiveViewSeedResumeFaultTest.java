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

package io.questdb.test.cairo.lv;

import io.questdb.PropertyKey;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.lv.LiveViewState;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.std.Numbers;
import io.questdb.std.datetime.microtime.Micros;
import org.junit.Assert;
import org.junit.Test;

/**
 * A seeding live view resumes its sweep once per process, from the newest root of its checkpoint
 * timeline, and writes nothing below the row count of its own table, which it reads first, after it
 * checks that the table holds every block of the view's WAL. A read of the view's table that fails in
 * that resume is a refresh fault: it is charged and paced like any other, the resume runs again on the
 * next turn, and a read that keeps failing runs the flush-retry budget out. It neither stands for an
 * empty table, which would have the sweep append every row on disk a second time, nor leaves the view
 * re-driven on every pass.
 */
public class LiveViewSeedResumeFaultTest extends AbstractLiveViewTest {
    private static final String EXPECTED_ROWS = """
            ts\tx\trn
            2026-04-01T00:00:01.000000Z\t1\t1
            2026-04-01T00:00:02.000000Z\t2\t2
            2026-04-01T00:00:03.000000Z\t3\t3
            2026-04-01T00:00:04.000000Z\t4\t4
            2026-04-01T00:00:05.000000Z\t5\t5
            """;
    private static final String VIEW_ROWS_BEFORE_RESTART = """
            ts\tx\trn
            2026-04-01T00:00:01.000000Z\t1\t1
            2026-04-01T00:00:02.000000Z\t2\t2
            """;
    private static final String WINDOW_SQL = "SELECT ts, x, count(*) OVER (PARTITION BY pg ORDER BY ts ROWS BETWEEN 1_000_000 PRECEDING AND CURRENT ROW) AS rn FROM base";

    @Test
    public void testFailedApplyStateReadIsChargedAndRetried() throws Exception {
        // A tracker of the view's table that nothing has initialised since the WAL notification queue
        // overflowed has the resume read the apply state off disk, from the view's table. That read
        // fails once.
        assertResumeRetriesAFailedViewTableRead(true);
    }

    @Test
    public void testFailedApplyStateReadOfTheScanIsNotCharged() throws Exception {
        // The scan that picks the view reads a cold tracker's apply state too, to retry an apply of the view's
        // WAL that never landed. A failure there reads as an apply still owed: the scan retries the apply, which
        // finds nothing to do, charges nothing, and the resume runs in the same turn.
        final LiveViewTableReadFault fault = new LiveViewTableReadFault();
        assertMemoryLeak(fault, () -> {
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = seedTwoRowsAndRestart(job);
                final TableToken lvToken = instance.getLiveViewToken();
                engine.notifyWalTxnRepublisher(lvToken);
                fault.failTheNextViewTableRead(engine, instance);
                job.run();
                Assert.assertEquals(1, fault.getFailedTxnOpens());
                Assert.assertEquals(0, instance.getRefreshFaultCount());
                Assert.assertTrue(instance.isSeedResumeAttempted());
                driveSeedToCompletion(job, "lv");
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv");
            }
            assertQuery("SELECT ts, x, rn FROM lv").noLeakCheck().timestamp("ts").expectSize().returns(EXPECTED_ROWS);
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testFailedRowCountReadIsChargedAndRetried() throws Exception {
        // The tracker answers the apply state from memory, so the read that fails is the one of the
        // row count the skip-write floor comes from.
        assertResumeRetriesAFailedViewTableRead(false);
    }

    @Test
    public void testLastingApplyStateReadFailureRunsTheBudgetOut() throws Exception {
        assertLastingViewTableReadFailureRunsTheBudgetOut(true);
    }

    @Test
    public void testLastingRowCountReadFailureRunsTheBudgetOut() throws Exception {
        assertLastingViewTableReadFailureRunsTheBudgetOut(false);
    }

    @Test
    public void testUnappliedBlockReadOffDiskDefersTheResume() throws Exception {
        // A seed turn commits a block to the view's WAL that its apply never lands, and the view restarts with
        // the tracker of its table cold. The resume reads the apply state off disk, finds the block owed, and
        // waits for it, uncharged, rather than read the row count below it. Once the block applies, the seed
        // completes with every row once.
        assertMemoryLeak(() -> {
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance before = seedTwoRowsAndRestart(job);
                final TableToken lvToken = before.getLiveViewToken();
                final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTracker(lvToken);
                try (TableWriter ignore = engine.getWriterUnsafe(lvToken, TableUtils.WAL_2_TABLE_WRITE_REASON)) {
                    // The third row's block commits, and the busy writer keeps its apply from landing.
                    job.run();
                    Assert.assertTrue(tracker.getSeqTxn() > tracker.getWriterTxn());
                    engine.getLiveViewRegistry().clear();
                    engine.buildViewGraphs();
                    final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                    Assert.assertNotNull(instance);
                    engine.notifyWalTxnRepublisher(lvToken);
                    for (int i = 0; i < 3; i++) {
                        job.run();
                        Assert.assertFalse(tracker.isInitialised());
                        Assert.assertFalse(instance.isSeedResumeAttempted());
                        Assert.assertEquals(0, instance.getRefreshFaultCount());
                        Assert.assertEquals(LiveViewState.SEED_STATE_SEEDING, instance.getStateReader().getSeedState());
                    }
                }
                driveSeedToCompletion(job, "lv");
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv");
            }
            assertQuery("SELECT ts, x, rn FROM lv").noLeakCheck().timestamp("ts").expectSize().returns(EXPECTED_ROWS);
            execute("DROP LIVE VIEW lv");
        });
    }

    // A read of the view's table that fails on every turn: each turn the back-off lets run is charged, and
    // the second runs the count budget of two out, which invalidates the view, as every seed fault the budget
    // outlives does. The view keeps the rows it had, each once.
    private void assertLastingViewTableReadFailureRunsTheBudgetOut(boolean isTrackerCold) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_FLUSH_RETRY_MAX, 2);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_FLUSH_RETRY_MAX_DURATION_MICROS, Micros.HOUR_MICROS);
        final LiveViewTableReadFault fault = new LiveViewTableReadFault();
        assertMemoryLeak(fault, () -> {
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = seedTwoRowsAndRestart(job);
                final TableToken lvToken = instance.getLiveViewToken();
                try (TableWriter ignore = holdWriterIfTrackerCold(lvToken, isTrackerCold)) {
                    for (int turn = 1; turn <= 2; turn++) {
                        Assert.assertFalse(instance.isInvalid());
                        advanceClockToNextRefreshPass();
                        hooks(job).setSimulatePeerTurnBeforeRefreshLatch(() -> fault.failTheNextViewTableRead(engine, instance));
                        job.run();
                        Assert.assertEquals(turn, fault.getFailedTxnOpens());
                        Assert.assertEquals(turn, instance.getRefreshFaultCount());
                        Assert.assertFalse(instance.isSeedResumeAttempted());
                    }
                    Assert.assertTrue(instance.isInvalid());
                    Assert.assertEquals("flush retry budget exhausted", instance.getInvalidationReason());
                }
            }
            drainWalQueue();
            assertQuery("SELECT ts, x, rn FROM lv").noLeakCheck().timestamp("ts").expectSize().returns(VIEW_ROWS_BEFORE_RESTART);
            execute("DROP LIVE VIEW lv");
        });
    }

    private void assertResumeRetriesAFailedViewTableRead(boolean isTrackerCold) throws Exception {
        final LiveViewTableReadFault fault = new LiveViewTableReadFault();
        assertMemoryLeak(fault, () -> {
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = seedTwoRowsAndRestart(job);
                final TableToken lvToken = instance.getLiveViewToken();
                final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTracker(lvToken);
                try (TableWriter ignore = holdWriterIfTrackerCold(lvToken, isTrackerCold)) {
                    hooks(job).setSimulatePeerTurnBeforeRefreshLatch(() -> fault.failTheNextViewTableRead(engine, instance));
                    job.run();
                    Assert.assertEquals(1, fault.getFailedTxnOpens());
                    Assert.assertEquals("the failed read is a refresh fault", 1, instance.getRefreshFaultCount());
                    Assert.assertEquals("the failed read is charged", 1, instance.getFlushRetryCount());
                    Assert.assertNotEquals("the retry is paced", Numbers.LONG_NULL, instance.getRefreshRetryNotBeforeUs());
                    Assert.assertFalse("the resume runs again", instance.isSeedResumeAttempted());
                    Assert.assertEquals(LiveViewState.SEED_STATE_SEEDING, instance.getStateReader().getSeedState());
                    // A cold tracker stayed cold, so the resume read the apply state off disk.
                    Assert.assertEquals(!isTrackerCold, tracker.isInitialised());

                    // Backing off, the view is not driven again.
                    job.run();
                    Assert.assertEquals(1, instance.getRefreshFaultCount());
                    Assert.assertFalse(instance.isSeedResumeAttempted());
                }

                // Once the back-off ends, the resume runs, and the seed completes on top of the rows on disk.
                driveSeedToCompletion(job, "lv");
                driveRefreshToQuiescence(job);
                Assert.assertEquals(1, instance.getRefreshFaultCount());
                Assert.assertEquals("the seed's progress ends the retry streak", 0, instance.getFlushRetryCount());
                Assert.assertFalse(instance.isInvalid());
                Assert.assertEquals(LiveViewState.SEED_STATE_ACTIVE, instance.getStateReader().getSeedState());
            }
            assertQuery("SELECT ts, x, rn FROM lv").noLeakCheck().timestamp("ts").expectSize().returns(EXPECTED_ROWS);
            assertQuery(WINDOW_SQL).noLeakCheck().timestamp("ts").noRandomAccess().expectSize().returns(EXPECTED_ROWS);
            execute("DROP LIVE VIEW lv");
        });
    }

    // For a cold tracker: makes the tracker of the view's table cold, as an overflow of the WAL notification
    // queue does, and holds the table's writer, so the apply the resume runs first cannot initialise it.
    private TableWriter holdWriterIfTrackerCold(TableToken lvToken, boolean isTrackerCold) {
        if (!isTrackerCold) {
            return null;
        }
        final TableWriter writer = engine.getWriterUnsafe(lvToken, TableUtils.WAL_2_TABLE_WRITE_REASON);
        engine.notifyWalTxnRepublisher(lvToken);
        Assert.assertFalse(engine.getTableSequencerAPI().getTxnTracker(lvToken).isInitialised());
        return writer;
    }

    // Creates a view over five base rows that seeds one row a turn, runs two turns, and restarts the view.
    // Returns the restarted instance, still seeding, with the first two rows on disk.
    private LiveViewInstance seedTwoRowsAndRestart(LiveViewRefreshJob job) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        execute("CREATE TABLE base (ts TIMESTAMP, x INT, pg SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("""
                INSERT INTO base (ts, x) VALUES
                    ('2026-04-01T00:00:01.000000Z', 1),
                    ('2026-04-01T00:00:02.000000Z', 2),
                    ('2026-04-01T00:00:03.000000Z', 3),
                    ('2026-04-01T00:00:04.000000Z', 4),
                    ('2026-04-01T00:00:05.000000Z', 5)
                """);
        drainWalQueue();
        execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + WINDOW_SQL);
        for (int i = 0; i < 2; i++) {
            job.run();
            drainWalQueue();
        }
        Assert.assertEquals(
                LiveViewState.SEED_STATE_SEEDING,
                engine.getLiveViewRegistry().getViewInstance("lv").getStateReader().getSeedState()
        );
        assertQuery("SELECT ts, x, rn FROM lv").noLeakCheck().timestamp("ts").expectSize().returns(VIEW_ROWS_BEFORE_RESTART);

        // A restart. The read the caller fails is armed ahead of the turn's refresh latch, past the scan
        // that picks the view, which reads a cold tracker's apply state too.
        engine.getLiveViewRegistry().clear();
        engine.buildViewGraphs();
        final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
        Assert.assertNotNull(instance);
        Assert.assertFalse(instance.isSeedResumeAttempted());
        return instance;
    }
}
