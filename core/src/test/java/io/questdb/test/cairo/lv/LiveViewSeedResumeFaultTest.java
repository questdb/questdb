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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.lv.LiveViewRefreshStats;
import io.questdb.cairo.lv.LiveViewState;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.std.Numbers;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.test.tools.TestUtils;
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
    private static final String TIE_SELECT = "SELECT ts, sym, x, sum(x) OVER (PARTITION BY sym ORDER BY ts "
            + "ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS v FROM base";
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
    public void testFilteredSeedCancelAfterTieSkipEndsTheTurn() throws Exception {
        // The third turn skips the 60 rows the turns before it read at the tie group's timestamp by their count,
        // and DROP LIVE VIEW cancels it while it feeds.
        assertCancelledSeedTurnLeavesItsPosition(2, 60, 60);
    }

    @Test
    public void testFilteredSeedCancelInRefilterEndsTheTurn() throws Exception {
        // The first turn read two rows ahead of the first row it fed, so the second runs the filter again over
        // the rows it fed, and DROP LIVE VIEW cancels it there.
        assertCancelledSeedTurnLeavesItsPosition(1, 30, Numbers.LONG_NULL);
    }

    @Test
    public void testFilteredSeedFaultAfterTieSkipResumes() throws Exception {
        // The third turn skips the rows the turns before it fed at the tie group's timestamp by their count, then
        // its filter fails on its fifth row, after the turn fed a row. The recovery re-arms the resume on the
        // snapshot the sweep keeps, which counts the root's rows there again, so no turn runs the filter again
        // over them after the second.
        assertFilteredSeedFaultResumes(2);
    }

    @Test
    public void testFilteredSeedFaultInRefilterTurnResumes() throws Exception {
        // The second turn runs the filter again over the rows the first fed, and the filter fails on the fifth of
        // them, before the turn feeds a row. The next turn re-filters them from the same position.
        assertFilteredSeedFaultResumes(1);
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

    private static void runTurn(LiveViewRefreshJob job) {
        advanceClockToNextRefreshPass();
        job.run();
        drainWalQueue();
    }

    // Runs turns before the turn whose fifth filter run cancels the refresh, as DROP LIVE VIEW does. The turn
    // re-opens the base at the tie group's timestamp. When the sweep knows the base rows there through the last
    // row it fed, it skips them by their count, without the filter, and the cancellation lands while it feeds;
    // otherwise it runs the filter over them again, and the cancellation lands there, before the turn counts a row
    // it skipped or re-filtered. A re-filter cut short counts none of its rows, as
    // testFilteredSeedFaultInRefilterTurnResumes pins: there the turns re-filter the 30 rows once, though a fault
    // cuts the first re-filter short. The turn writes no position: the sweep stands where the turns before it left
    // it, by its last fed timestamp, its rows there and the base rows through them, and the drop ends the view.
    private void assertCancelledSeedTurnLeavesItsPosition(int turns, long dataOffset, long lastFedTsBaseRows) throws Exception {
        try {
            assertMemoryLeak(() -> {
                final LiveViewSeedSweepModel.FilterCallback filter = createTieView();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    for (int turn = 0; turn < turns; turn++) {
                        runTurn(job);
                    }
                    final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                    Assert.assertNotNull(instance);
                    final long lastFedTs = instance.getSeedLastFedTs();
                    Assert.assertEquals(ts("2026-01-01T12:00:00.000000Z"), lastFedTs);
                    Assert.assertEquals(dataOffset, instance.getSeedDataOffset());
                    Assert.assertEquals(turns * 10, instance.getSeedLastFedTsRows());
                    Assert.assertEquals(lastFedTsBaseRows, instance.getSeedLastFedTsBaseRows());
                    final LiveViewRefreshStats stats = job.getStatsForTest();
                    final long resumesBefore = stats.get(LiveViewRefreshStats.SEED_TURN_RESUME_COUNT);
                    final long skippedBefore = stats.get(LiveViewRefreshStats.SEED_TURN_SKIPPED_ROWS);
                    final long refilteredBefore = stats.get(LiveViewRefreshStats.SEED_TURN_REFILTERED_ROWS);
                    final int evaluationsBefore = TestLatchedCounterFunctionFactory.getCount();
                    final int cancelAt = evaluationsBefore + 5;
                    filter.onEvaluation = count -> {
                        if (count == cancelAt) {
                            instance.cancelRefresh();
                        }
                    };
                    runTurn(job);
                    // Uncancelled, the turn runs the filter over the 30 rows it reads to feed its ten, and first,
                    // when it re-filters, over the 30 the turn before it read: the cancellation ends it within its
                    // first 30 runs.
                    final int evaluations = TestLatchedCounterFunctionFactory.getCount();
                    Assert.assertTrue("the turn ended on the cancellation", evaluations >= cancelAt && evaluations < evaluationsBefore + 30);
                    Assert.assertEquals("turns that re-opened the base", 1, stats.get(LiveViewRefreshStats.SEED_TURN_RESUME_COUNT) - resumesBefore);
                    Assert.assertEquals(
                            "rows the turn skipped",
                            lastFedTsBaseRows != Numbers.LONG_NULL ? lastFedTsBaseRows : 0,
                            stats.get(LiveViewRefreshStats.SEED_TURN_SKIPPED_ROWS) - skippedBefore
                    );
                    Assert.assertEquals("rows the turn re-filtered", 0, stats.get(LiveViewRefreshStats.SEED_TURN_REFILTERED_ROWS) - refilteredBefore);
                    Assert.assertEquals(turns * 10, instance.getLvRowsTotal());
                    Assert.assertEquals(dataOffset, instance.getSeedDataOffset());
                    Assert.assertEquals(lastFedTs, instance.getSeedLastFedTs());
                    Assert.assertEquals(turns * 10, instance.getSeedLastFedTsRows());
                    Assert.assertEquals(lastFedTsBaseRows, instance.getSeedLastFedTsBaseRows());
                    Assert.assertEquals(0, instance.getFlushRetryCount());
                    execute("DROP LIVE VIEW lv");
                    driveRefreshToQuiescence(job);
                    Assert.assertNull(engine.getLiveViewRegistry().getViewInstance("lv"));
                }
            });
        } finally {
            TestLatchedCounterFunctionFactory.reset(null);
            setCurrentMicros(-1);
        }
    }

    // Runs turns before the turn whose fifth filter run fails. The fault is charged once, the seed completes with
    // every row once, the view takes a row the base commits after the seed, and the turns re-filter the 30 rows the
    // first turn fed at the tie group's timestamp once. The turns skip by count, the ones after the fault included,
    // and no skip reads a row of the base scan.
    private void assertFilteredSeedFaultResumes(int turns) throws Exception {
        try {
            assertMemoryLeak(() -> {
                final LiveViewSeedSweepModel.FilterCallback filter = createTieView();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    final LiveViewSeedSkipCost seedSkipCost = LiveViewSeedSkipCost.install(job);
                    for (int turn = 0; turn < turns; turn++) {
                        runTurn(job);
                    }
                    final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                    Assert.assertNotNull(instance);
                    final int faultAt = TestLatchedCounterFunctionFactory.getCount() + 5;
                    filter.onEvaluation = count -> {
                        if (count == faultAt) {
                            throw CairoException.nonCritical().put("filter fault");
                        }
                    };
                    runTurn(job);
                    Assert.assertTrue(TestLatchedCounterFunctionFactory.getCount() >= faultAt);
                    Assert.assertEquals(1, instance.getRefreshFaultCount());
                    Assert.assertEquals(LiveViewState.SEED_STATE_SEEDING, instance.getStateReader().getSeedState());
                    final long countedSkipsBeforeRecovery = seedSkipCost.getSkipCount();
                    driveSeedToCompletion(job, "lv");
                    driveRefreshToQuiescence(job);
                    Assert.assertEquals(1, instance.getRefreshFaultCount());
                    Assert.assertFalse(instance.isInvalid());
                    Assert.assertEquals(100, instance.getLvRowsTotal());
                    Assert.assertEquals(30, job.getStatsForTest().get(LiveViewRefreshStats.SEED_TURN_REFILTERED_ROWS));
                    Assert.assertTrue("the turns after the fault skipped by count", seedSkipCost.getSkipCount() > countedSkipsBeforeRecovery);
                    seedSkipCost.assertSkipsReadNoRow();
                    execute("INSERT INTO base VALUES ('2026-01-02T00:00:00.000000Z', 'a', 3_000)");
                    drainWalQueue();
                    driveRefreshToQuiescence(job);
                    Assert.assertEquals(101, instance.getLvRowsTotal());
                }
                TestUtils.assertSqlCursors(
                        engine,
                        sqlExecutionContext,
                        "(" + TIE_SELECT + " WHERE x % 3 = 0) ORDER BY 1, 3",
                        "(lv) ORDER BY 1, 3",
                        LOG,
                        true
                );
            });
        } finally {
            TestLatchedCounterFunctionFactory.reset(null);
            setCurrentMicros(-1);
        }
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

    // 300 rows at one timestamp under a test_latched_counter() filter that passes x % 3 = 0, ten rows a turn on a
    // pinned clock. Returns the filter.
    private LiveViewSeedSweepModel.FilterCallback createTieView() throws Exception {
        setCurrentMicros(0);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 10);
        final LiveViewSeedSweepModel.FilterCallback filter = installSeedFilter("lv", x -> x % 3 == 0);
        execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("INSERT INTO base SELECT '2026-01-01T12:00:00.000000Z'::TIMESTAMP, "
                + "CASE x % 3 WHEN 0 THEN 'a' WHEN 1 THEN 'b' ELSE 'c' END, x FROM long_sequence(300)");
        drainWalQueue();
        execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + TIE_SELECT + " WHERE test_latched_counter()");
        return filter;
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
