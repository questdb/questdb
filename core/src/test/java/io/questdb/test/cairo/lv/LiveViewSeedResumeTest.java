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

package io.questdb.test.cairo.lv;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ErrorTag;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.lv.LiveViewCheckpointLayout;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.lv.LiveViewRefreshStats;
import io.questdb.cairo.lv.LiveViewSeedResumePlan;
import io.questdb.cairo.lv.LiveViewState;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cairo.wal.seq.TransactionLogCursor;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.std.Files;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.std.Os;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongPredicate;

/**
 * A seeding live view that restarts resumes its sweep on a fresh pin of the base table, which may have
 * dropped, TTL-evicted, truncated, back-filled or converted rows since the snapshot the view's rows came
 * from. The resume finds its place on the new snapshot by content - the checkpoint root's newest timestamp
 * and its rows there - rather than by the row offset the root counted, checks that the snapshot still holds
 * the rows it re-reads past the root, and that no base commit since changed rows at or below the view's
 * newest row. A resume the snapshot cannot carry rebuilds the view from the base, or stops it when the base
 * lost rows the view holds. A read of the resume that fails is charged and retried, and one the retry budget
 * runs out on is answered the safe way instead of invalidating the view.
 * <p>
 * The fixtures sweep one row a turn on a pinned clock, sealing a root every four base rows: at offsets 1, 5
 * and 9. A sweep stopped at offset 7 holds seven rows on disk past a root at the fifth.
 * <p>
 * The tie-group cases sweep many base rows that share one timestamp. Each turn re-opens the pinned snapshot at
 * the last row the sweep fed and skips the base rows it read there by their count, without the view's filter;
 * {@link LiveViewSeedSweepModel} says which turns cannot count them and run the filter over them again.
 */
public class LiveViewSeedResumeTest extends AbstractLiveViewTest {
    private static final int EMFILE = 24;
    private static final int ENOENT = Os.isWindows() ? CairoException.ERRNO_FILE_DOES_NOT_EXIST_WIN : CairoException.ERRNO_FILE_DOES_NOT_EXIST;
    // Three rows on 2026-01-01, two on 2026-01-02, four on 2026-01-03.
    private static final String KEPT_PIN_ROWS = """
            ('2026-01-01T00:00:10.000000Z', 'a', 1),
            ('2026-01-01T00:00:20.000000Z', 'b', 2),
            ('2026-01-01T00:00:30.000000Z', 'a', 3),
            ('2026-01-02T00:00:10.000000Z', 'b', 4),
            ('2026-01-02T00:00:20.000000Z', 'a', 5),
            ('2026-01-03T00:00:10.000000Z', 'b', 6),
            ('2026-01-03T00:00:20.000000Z', 'a', 7),
            ('2026-01-03T00:00:30.000000Z', 'b', 8),
            ('2026-01-03T00:00:40.000000Z', 'a', 9)""";
    private static final String PROJECTION = "ts, sym, x, sum(x) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS v";
    // Three rows on each of 2026-01-01 and 2026-01-02, six on 2026-01-03.
    private static final String THREE_DAYS = """
            ('2026-01-01T00:00:10.000000Z', 'a', 1),
            ('2026-01-01T00:00:20.000000Z', 'b', 2),
            ('2026-01-01T00:00:30.000000Z', 'a', 3),
            ('2026-01-02T00:00:10.000000Z', 'b', 4),
            ('2026-01-02T00:00:20.000000Z', 'a', 5),
            ('2026-01-02T00:00:30.000000Z', 'b', 6),
            ('2026-01-03T00:00:10.000000Z', 'a', 7),
            ('2026-01-03T00:00:20.000000Z', 'b', 8),
            ('2026-01-03T00:00:30.000000Z', 'a', 9),
            ('2026-01-03T00:00:40.000000Z', 'b', 10),
            ('2026-01-03T00:00:50.000000Z', 'a', 11),
            ('2026-01-03T00:01:00.000000Z', 'b', 12)""";
    // The view of the tie-group cases, over the base createTieBase makes.
    private static final String TIE_SELECT = "SELECT " + PROJECTION + " FROM base";
    // The timestamp most tie-group cases put their rows at.
    private static final String TIE_TS = "2026-01-01T12:00:00.000000Z";
    private final SeedResumeFault fault = new SeedResumeFault();
    // The designated timestamp's type of the base createTieBase made, which insertTieRows casts to.
    private String tieTimestampType = "TIMESTAMP";

    @After
    public void clearFilterCallback() {
        TestLatchedCounterFunctionFactory.reset(null);
    }

    @Before
    public void pinClock() {
        setCurrentMicros(0L);
    }

    @Test
    public void testAttachedImageWithFewerRowsAtTheRootTimestampStopsTheView() throws Exception {
        // Two passing rows a turn under WHERE x > 3; a root at 2026-01-02T00:00:00 holds two of the rows there.
        // An operator swaps 2026-01-02 for an image of the day from another table whose rows at that timestamp
        // pass the filter once. The resume cannot find the root's two rows there, and the rebuild that would
        // follow the base drops a row the view holds, so the view stops with its rows.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 2);
        assertMemoryLeak(() -> {
            final String dayTwo = """
                    ('2026-01-02T00:00:00.000000Z', 'a', NULL),
                    ('2026-01-02T00:00:00.000000Z', 'b', 5),
                    ('2026-01-02T00:00:00.000000Z', 'a', 2),
                    ('2026-01-02T00:00:00.000000Z', 'a', 6),
                    ('2026-01-02T00:00:00.000000Z', 'c', 7)""";
            createView("""
                    ('2026-01-01T00:00:10.000000Z', 'a', 10),
                    ('2026-01-01T00:00:20.000000Z', 'b', 11),
                    """ + dayTwo + """
                    ,
                    ('2026-01-03T00:00:10.000000Z', 'a', 8)""", " WHERE x > 3");
            execute("CREATE TABLE donor (ts TIMESTAMP, sym SYMBOL, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO donor VALUES
                    ('2026-01-02T00:00:00.000000Z', 'a', NULL),
                    ('2026-01-02T00:00:00.000000Z', 'b', 5),
                    ('2026-01-02T00:00:00.000000Z', 'a', 2),
                    ('2026-01-03T00:00:00.000000Z', 'a', 1)""");
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 6);
                final String rowsBefore = viewRows();
                Assert.assertEquals(6, viewInstance().getSeedCheckpointDataOffset());
                execute("ALTER TABLE donor DETACH PARTITION LIST '2026-01-02'");
                execute("ALTER TABLE base DETACH PARTITION LIST '2026-01-02'");
                drainWalQueue();
                moveDetachedDayIntoBase(engine.verifyTableName("donor"), "2026-01-02");
                execute("ALTER TABLE base ATTACH PARTITION LIST '2026-01-02'");
                drainWalQueue();
                restart();
                driveRefreshToQuiescence(job);
                Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.SEED_RESUME_FALLBACK_COUNT));
                final LiveViewInstance instance = viewInstance();
                Assert.assertTrue(instance.isCheckpointRecoveryBlocked());
                final String reason = instance.getCheckpointRecoveryReason();
                Assert.assertTrue(reason, reason.contains("[cause=seed resume over a base that lost part of the rows at the root's newest timestamp]"));
                Assert.assertEquals(rowsBefore, viewRows());
            }
        });
    }

    @Test
    public void testCommitBelowTheStartFromBoundIsNotAChange() throws Exception {
        // A row lands below the view's START FROM bound, which the view never reads: the resume does not rebuild.
        oneRowTurns();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE shadow (ts TIMESTAMP, sym SYMBOL, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            executeOnBaseAndShadow("INSERT INTO %s VALUES " + THREE_DAYS);
            drainWalQueue();
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM '2026-01-02T00:00:00.000000Z' AS SELECT " + PROJECTION + " FROM base");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 4);
                executeOnBaseAndShadow("INSERT INTO %s VALUES ('2026-01-01T00:00:15.000000Z', 'a', 100)");
                drainWalQueue();
                restart();
                finish(job);
                Assert.assertEquals(0, job.getStatsForTest().get(LiveViewRefreshStats.SEED_RESUME_FALLBACK_COUNT));
                assertNoRefreshFaults("lv");
            }
            assertViewEquals("base", " WHERE ts >= '2026-01-02T00:00:00.000000Z'");
        });
    }

    @Test
    public void testDropOfTheNewestDayTheViewReadStopsTheView() throws Exception {
        // Seven rows on disk past a root at the fifth: the resume re-reads the sixth, on 2026-01-02, and the
        // seventh, on 2026-01-03, which the base dropped. The rows below the seventh are all there, the seventh
        // is not, and the view stops with its rows.
        oneRowTurns();
        assertMemoryLeak(() -> {
            createViewOverThreeDays("");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 7);
                final String rowsBefore = viewRows();
                execute("ALTER TABLE base DROP PARTITION LIST '2026-01-03'");
                drainWalQueue();
                restart();
                driveRefreshToQuiescence(job);
                final LiveViewInstance instance = viewInstance();
                Assert.assertTrue(instance.isCheckpointRecoveryBlocked());
                final String reason = instance.getCheckpointRecoveryReason();
                Assert.assertTrue(reason, reason.contains("[cause=seed resume over a base that lost rows the sweep re-reads]"));
                Assert.assertEquals(rowsBefore, viewRows());
            }
        });
    }

    @Test
    public void testLastingViewBlockFaultChecksTheBaseFromTheRoot() throws Exception {
        // The view's newest block cannot be read on any retry. Once the flush-retry budget runs out, the resume
        // walks the base from the snapshot the root was sealed on instead: nothing changed since, so nothing
        // rebuilds, and the view is not invalidated.
        oneRowTurns();
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_FLUSH_RETRY_MAX, 2);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_FLUSH_RETRY_MAX_DURATION_MICROS, Micros.HOUR_MICROS);
        assertMemoryLeak(fault, () -> {
            createViewOverThreeDays("");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 7);
                restart();
                final LiveViewInstance instance = viewInstance();
                fault.failWalEventOpens(instance.getLiveViewToken().getDirName(), EMFILE, Integer.MAX_VALUE);
                for (int turn = 1; turn <= 2; turn++) {
                    runTurn(job);
                    Assert.assertEquals(turn, instance.getRefreshFaultCount());
                    Assert.assertFalse(instance.isInvalid());
                }
                runTurn(job);
                fault.disarm();
                Assert.assertTrue(instance.isSeedResumeAttempted());
                Assert.assertEquals(6, instance.getSeedDataOffset());
                finish(job);
                Assert.assertFalse(instance.isInvalid());
                Assert.assertEquals(0, instance.getCheckpointRebuildAttempts());
            }
            assertViewEquals("base", "");
        });
    }

    @Test
    public void testMidSeedFaultWithoutTheRootReReadsEveryRow() throws Exception {
        // As testMidSeedFaultAfterADropRepositionsOnTheKeptPin, but the re-armed resume finds the timeline's
        // file gone. Without a root it must re-read every row of the view's table, including the rows of
        // 2026-01-01 the snapshot it keeps no longer holds, and the view stops with its rows.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 2);
        assertMemoryLeak(fault, () -> {
            createView(KEPT_PIN_ROWS, "");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 4);
                final String rowsBefore = viewRows();
                execute("ALTER TABLE base DROP PARTITION LIST '2026-01-01'");
                drainWalQueue();
                restart();
                engine.releaseInactive();
                final LiveViewInstance instance = viewInstance();
                fault.failOpens(engine.verifyTableName("base").getDirName(), "2026-01-03", "x.d", EMFILE, 1);
                runTurn(job);
                Assert.assertFalse(instance.isSeedResumeAttempted());
                Assert.assertNotNull(instance.getSeedBaseReader());
                fault.failOpens(instance.getLiveViewToken().getDirName(), null, "_timeline", ENOENT, 1);
                driveRefreshToQuiescence(job);
                Assert.assertTrue(instance.isCheckpointRecoveryBlocked());
                Assert.assertEquals(rowsBefore, viewRows());
            }
        });
    }

    @Test
    public void testMissingTimelineFileRetiresTheRoot() throws Exception {
        // The checkpoint timeline's file is gone when the resume restores the root: no retry brings it back, so
        // the resume retires the timeline at once and sweeps again behind the rows on disk, uncharged.
        oneRowTurns();
        assertMemoryLeak(fault, () -> {
            createViewOverThreeDays("");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 7);
                restart();
                final LiveViewInstance instance = viewInstance();
                fault.failOpens(instance.getLiveViewToken().getDirName(), null, "_timeline", ENOENT, 1);
                runTurn(job);
                Assert.assertEquals(1, fault.getHits());
                Assert.assertEquals(0, instance.getRefreshFaultCount());
                Assert.assertEquals("the resume swept again from the first row", 1, instance.getSeedDataOffset());
                finish(job);
                assertNoRefreshFaults("lv");
            }
            assertViewEquals("base", "");
        });
    }

    @Test
    public void testReplaceRangeBelowTheFrontierRebuildsTheView() throws Exception {
        // A REPLACE_RANGE commit with no row removes the fifth row, below the view's newest one.
        oneRowTurns();
        assertMemoryLeak(() -> {
            createViewOverThreeDays("");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 7);
                try (WalWriter walWriter = engine.getWalWriter(engine.verifyTableName("base"))) {
                    walWriter.commitWithParams(
                            ts("2026-01-02T00:00:15.000000Z"),
                            ts("2026-01-02T00:00:25.000000Z"),
                            WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE
                    );
                }
                drainWalQueue();
                restart();
                finish(job);
                Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.SEED_RESUME_FALLBACK_COUNT));
                Assert.assertFalse(viewInstance().isCheckpointRecoveryBlocked());
            }
            assertViewEquals("base", "");
        });
    }

    @Test
    public void testRootAheadOfTheTableIsDiscarded() throws Exception {
        // The view's checkpoint timeline comes from a later image of the view than its table, as a backup that
        // copied them apart leaves them: its root counts five rows where the table holds three. The resume
        // discards it and sweeps again from the first row behind the three rows on disk.
        oneRowTurns();
        assertMemoryLeak(() -> {
            createViewOverThreeDays("");
            final TableToken lvToken = engine.verifyTableName("lv");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 3);
            }
            stopEngine();
            copyViewDir(lvToken, "", "lv_table_image");
            reloadEngine();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 7);
                Assert.assertEquals(5, viewInstance().getSeedCheckpointDataOffset());
            }
            stopEngine();
            copyViewDir(lvToken, LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME, "lv_timeline_image");
            restoreViewDir(lvToken, "", "lv_table_image");
            restoreViewDir(lvToken, LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME, "lv_timeline_image");
            reloadEngine();
            engine.notifyWalTxnRepublisher(lvToken);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = viewInstance();
                runTurn(job);
                Assert.assertEquals("the resume swept again from the first row", 1, instance.getSeedDataOffset());
                finish(job);
                assertNoRefreshFaults("lv");
            }
            assertViewEquals("base", "");
        });
    }

    @Test
    public void testRootOverARowTheTableLostIsDiscarded() throws Exception {
        // As testRootWhoseRowMovedIsDiscarded, but the rebuild removed the root's newest row from the table: the
        // base replaced its range with nothing.
        assertRootThatDoesNotDescribeTheTableIsDiscarded(() -> {
            try (WalWriter walWriter = engine.getWalWriter(engine.verifyTableName("base"))) {
                walWriter.commitWithParams(
                        ts("2026-01-02T00:00:15.000000Z"),
                        ts("2026-01-02T00:00:25.000000Z"),
                        WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE
                );
            }
            try (WalWriter walWriter = engine.getWalWriter(engine.verifyTableName("shadow"))) {
                walWriter.commitWithParams(
                        ts("2026-01-02T00:00:15.000000Z"),
                        ts("2026-01-02T00:00:25.000000Z"),
                        WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE
                );
            }
        });
    }

    @Test
    public void testRootWhoseRowMovedIsDiscarded() throws Exception {
        // The view's state and checkpoint timeline come from an image of the view taken before a rebuild
        // rewrote its table with a back-dated row below the root: the table's fifth row is no longer the
        // root's newest.
        assertRootThatDoesNotDescribeTheTableIsDiscarded(
                () -> executeOnBaseAndShadow("INSERT INTO %s VALUES ('2026-01-02T00:00:15.000000Z', 'a', 100)")
        );
    }

    @Test
    public void testWalkFaultNamingNoCauseIsChargedAndRetried() throws Exception {
        // The walk fails once on a base WAL event file with no operating system error, as a torn record reads.
        oneRowTurns();
        assertMemoryLeak(fault, () -> {
            createViewOverThreeDays("");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 7);
                appendTwoRowsAboveTheBase();
                restart();
                final LiveViewInstance instance = viewInstance();
                fault.failBaseEventOpens(engine.verifyTableName("base").getDirName(), 0, 1);
                runTurn(job);
                Assert.assertEquals(1, fault.getHits());
                Assert.assertEquals(1, instance.getRefreshFaultCount());
                Assert.assertTrue(instance.getSeedResumePlan().isOwed(LiveViewSeedResumePlan.CHECK_WALK));
                finish(job);
                Assert.assertEquals(0, job.getStatsForTest().get(LiveViewRefreshStats.SEED_RESUME_FALLBACK_COUNT));
            }
            assertViewEquals("base", "");
        });
    }

    @Test
    public void testWalkStopsAtThePinnedSnapshot() throws Exception {
        // A row lands below the rows the sweep read after the base applied what the resume pins: the walk
        // reads the commits up to the pinned snapshot only, so the resume goes on, and the drain after the
        // seed takes the row as an out-of-order one.
        oneRowTurns();
        assertMemoryLeak(() -> {
            createViewOverThreeDays("");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 7);
                appendTwoRowsAboveTheBase();
                restart();
                executeOnBaseAndShadow("INSERT INTO %s VALUES ('2026-01-02T00:00:25.000000Z', 'a', 100)");
                job.run();
                Assert.assertEquals(0, viewInstance().getSeedResumePlan().getChecksOwed());
                drainWalQueue();
                finish(job);
                Assert.assertEquals(0, job.getStatsForTest().get(LiveViewRefreshStats.SEED_RESUME_FALLBACK_COUNT));
                assertNoRefreshFaults("lv");
            }
            assertViewEquals("base", "");
        });
    }

    @Test
    public void testBackdatedRowAndDropStopTheViewWithItsRows() throws Exception {
        // Seven rows on disk, a root at the fifth. The base drops 2026-01-01 and takes a row on 2026-01-02 below
        // the view's newest one. The resume finds that commit and rebuilds the view from the base, which no
        // longer holds the three rows of 2026-01-01 the view does: the restatement guard refuses, and the view
        // stops with the seven rows it had, across a second restart too.
        oneRowTurns();
        assertMemoryLeak(() -> {
            createViewOverThreeDays("");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 7);
                final String rowsBefore = viewRows();
                executeOnBaseAndShadow("INSERT INTO %s VALUES ('2026-01-02T00:00:25.000000Z', 'a', 100)");
                execute("ALTER TABLE base DROP PARTITION LIST '2026-01-01'");
                drainWalQueue();
                for (int restart = 0; restart < 2; restart++) {
                    restart();
                    driveRefreshToQuiescence(job);
                    final LiveViewInstance instance = viewInstance();
                    Assert.assertTrue(instance.isCheckpointRecoveryBlocked());
                    Assert.assertFalse(instance.isInvalid());
                    Assert.assertEquals(rowsBefore, viewRows());
                    final String reason = instance.getCheckpointRecoveryReason();
                    Assert.assertTrue(reason, reason.contains("[cause=seed resume over a base commit that changed rows at or below the view's newest row]"));
                }
                Assert.assertEquals(2, job.getStatsForTest().get(LiveViewRefreshStats.SEED_RESUME_FALLBACK_COUNT));
            }
        });
    }

    @Test
    public void testBackdatedRowBelowTheFrontierRebuildsTheView() throws Exception {
        // A row lands on 2026-01-02 between rows the sweep read before the restart. The snapshot the resume
        // pins holds it below the view's newest row, where the sweep would never read it, and the drain after
        // the seed starts above that snapshot. So the resume rebuilds the view from the base instead.
        oneRowTurns();
        assertMemoryLeak(() -> {
            createViewOverThreeDays("");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 7);
                executeOnBaseAndShadow("INSERT INTO %s VALUES ('2026-01-02T00:00:25.000000Z', 'a', 100)");
                drainWalQueue();
                restart();
                finish(job);
                final LiveViewInstance instance = viewInstance();
                Assert.assertEquals(LiveViewState.SEED_STATE_ACTIVE, instance.getStateReader().getSeedState());
                Assert.assertEquals(1, instance.getCheckpointRebuildAttempts());
                Assert.assertFalse(instance.isCheckpointRecoveryBlocked());
                Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.SEED_RESUME_FALLBACK_COUNT));
                assertNoRefreshFaults("lv");
            }
            assertViewEquals("base", "");
        });
    }

    @Test
    public void testBackdatedRowInsideTheRereadRowsRebuildsTheView() throws Exception {
        // The row lands between the rows past the root the resume re-reads (2026-01-02T00:00:30 and
        // 2026-01-03T00:00:10), above the root itself.
        oneRowTurns();
        assertMemoryLeak(() -> {
            createViewOverThreeDays("");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 7);
                executeOnBaseAndShadow("INSERT INTO %s VALUES ('2026-01-02T00:00:35.000000Z', 'a', 100)");
                drainWalQueue();
                restart();
                finish(job);
                Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.SEED_RESUME_FALLBACK_COUNT));
                assertNoRefreshFaults("lv");
            }
            assertViewEquals("base", "");
        });
    }

    @Test
    public void testCancelledWalkIsNotCharged() throws Exception {
        // DROP LIVE VIEW lands while the resume walks the base commits since the root: the walk ends on the
        // cancellation, which is not a refresh failure, and nothing leaks.
        oneRowTurns();
        assertMemoryLeak(fault, () -> {
            createViewOverThreeDays("");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 7);
                appendTwoRowsAboveTheBase();
                restart();
                final LiveViewInstance instance = viewInstance();
                fault.runAtBaseEventOpen(engine.verifyTableName("base").getDirName(), instance::cancelRefresh);
                job.run();
                Assert.assertEquals(1, fault.getHits());
                Assert.assertTrue("the walk ended unfinished", instance.getSeedResumePlan().isOwed(LiveViewSeedResumePlan.CHECK_WALK));
                Assert.assertEquals(0, instance.getFlushRetryCount());
                Assert.assertFalse(instance.isInvalid());
                execute("DROP LIVE VIEW lv");
                driveRefreshToQuiescence(job);
            }
        });
    }

    @Test
    public void testCrashAfterTheFallbackCommitsResumesOverItsOutput() throws Exception {
        // A back-dated row below the rows the sweep read sends the resume to the rebuild, which commits and
        // applies the view's new output. Every write of the view's state after that fails, as a crash right
        // after the commit leaves it: the view is seeding on disk again after a restart, its timeline retired,
        // over the rebuilt output. The resume re-reads that output from the base without writing it again,
        // finds nothing to rebuild, and completes the seed with every row once.
        oneRowTurns();
        assertMemoryLeak(fault, () -> {
            createViewOverThreeDays("");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 7);
                executeOnBaseAndShadow("INSERT INTO %s VALUES ('2026-01-02T00:00:25.000000Z', 'a', 100)");
                drainWalQueue();
                restart();
                final TableToken lvToken = viewInstance().getLiveViewToken();
                fault.failOpens(lvToken.getDirName(), null, LiveViewState.LIVE_VIEW_STATE_FILE_NAME, EMFILE, Integer.MAX_VALUE);
                runTurn(job);
                Assert.assertTrue("the state writes after the rebuild's commit must fail", fault.getHits() > 0);
                fault.disarm();
                Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.SEED_RESUME_FALLBACK_COUNT));
                // The rebuilt output, the back-dated row included, is on disk.
                assertViewEquals("base", "");
                restart();
                final LiveViewInstance instance = viewInstance();
                Assert.assertEquals(LiveViewState.SEED_STATE_SEEDING, instance.getStateReader().getSeedState());
                finish(job);
                Assert.assertEquals(LiveViewState.SEED_STATE_ACTIVE, instance.getStateReader().getSeedState());
                Assert.assertEquals("the resume over the rebuilt output rebuilds nothing", 1, job.getStatsForTest().get(LiveViewRefreshStats.SEED_RESUME_FALLBACK_COUNT));
                Assert.assertEquals(13, instance.getLvRowsTotal());
                assertNoRefreshFaults("lv");
            }
            assertViewEquals("base", "");
        });
    }

    @Test
    public void testCrashBeforeTheFallbackCommitsRebuildsAgain() throws Exception {
        // The rebuild the resume falls back on fails reading the base, before it commits anything, and the
        // server stops: the view is seeding on disk, with the seven rows its sweep wrote and its timeline
        // retired. The next resume has no root, meets the back-dated row again and rebuilds the view.
        oneRowTurns();
        assertMemoryLeak(fault, () -> {
            createViewOverThreeDays("");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 7);
                final String rowsBefore = viewRows();
                executeOnBaseAndShadow("INSERT INTO %s VALUES ('2026-01-02T00:00:25.000000Z', 'a', 100)");
                drainWalQueue();
                restart();
                engine.releaseInactive();
                fault.failOpens(engine.verifyTableName("base").getDirName(), "2026-01-01", "x.d", EMFILE, 1);
                runTurn(job);
                Assert.assertEquals(1, fault.getHits());
                LiveViewInstance instance = viewInstance();
                Assert.assertEquals(1, instance.getRefreshFaultCount());
                Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.SEED_RESUME_FALLBACK_COUNT));
                Assert.assertEquals(rowsBefore, viewRows());
                restart();
                instance = viewInstance();
                Assert.assertEquals(LiveViewState.SEED_STATE_SEEDING, instance.getStateReader().getSeedState());
                finish(job);
                Assert.assertEquals(LiveViewState.SEED_STATE_ACTIVE, instance.getStateReader().getSeedState());
                Assert.assertEquals(2, job.getStatsForTest().get(LiveViewRefreshStats.SEED_RESUME_FALLBACK_COUNT));
                assertNoRefreshFaults("lv");
            }
            assertViewEquals("base", "");
        });
    }

    @Test
    public void testDropBelowTheRootResumesAfterTheRoot() throws Exception {
        // Seven rows on disk, a root at the fifth (2026-01-02T00:00:20). The base drops 2026-01-01, three rows
        // the root counts. The resume places the sweep after the root's row on the new snapshot - one row of
        // 2026-01-02 below it, then the root's own - so the turn after the restart re-reads the sixth row and
        // ends at offset 3, not at 6 as the root's offset counted on the older snapshot would put it. The view
        // keeps the dropped rows it read, so it equals its SELECT over a table that kept them.
        oneRowTurns();
        assertMemoryLeak(() -> {
            createViewOverThreeDays("");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 7);
                execute("ALTER TABLE base DROP PARTITION LIST '2026-01-01'");
                drainWalQueue();
                restart();
                final LiveViewInstance instance = viewInstance();
                runTurn(job);
                Assert.assertEquals(3, instance.getSeedDataOffset());
                Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.SEED_RESUME_SHIFTED_COUNT));
                finish(job);
                Assert.assertEquals(0, instance.getCheckpointRebuildAttempts());
                Assert.assertEquals(0, job.getStatsForTest().get(LiveViewRefreshStats.SEED_RESUME_FALLBACK_COUNT));
                assertNoRefreshFaults("lv");
            }
            assertViewEquals("shadow", "");
        });
    }

    @Test
    public void testDropOfTheRereadRowsStopsTheView() throws Exception {
        // Three rows on disk past a root at the first: the resume must re-read the second and third, on
        // 2026-01-01, which the base dropped. No resume rebuilds the state those rows came from, and the rebuild
        // would drop the rows the view holds, so the view stops with them.
        oneRowTurns();
        assertMemoryLeak(() -> {
            createViewOverThreeDays("");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 3);
                final String rowsBefore = viewRows();
                execute("ALTER TABLE base DROP PARTITION LIST '2026-01-01'");
                drainWalQueue();
                restart();
                driveRefreshToQuiescence(job);
                final LiveViewInstance instance = viewInstance();
                Assert.assertTrue(instance.isCheckpointRecoveryBlocked());
                Assert.assertFalse(instance.isInvalid());
                final String reason = instance.getCheckpointRecoveryReason();
                Assert.assertTrue(reason, reason.contains("[cause=seed resume over a base that lost rows the sweep re-reads]"));
                Assert.assertEquals(rowsBefore, viewRows());
            }
        });
    }

    @Test
    public void testDropOfTheRereadRowsWithTheGuardOffRebuildsTheView() throws Exception {
        // The same, with the restatement guard switched off: the rebuild follows the base.
        oneRowTurns();
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_REBUILD_RESTATEMENT_GUARD_ENABLED, "false");
        assertMemoryLeak(() -> {
            createViewOverThreeDays("");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 3);
                execute("ALTER TABLE base DROP PARTITION LIST '2026-01-01'");
                drainWalQueue();
                restart();
                finish(job);
                Assert.assertFalse(viewInstance().isCheckpointRecoveryBlocked());
                Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.SEED_RESUME_FALLBACK_COUNT));
            }
            assertViewEquals("base", "");
        });
    }

    @Test
    public void testDropWithRereadRowsPastTheRoot() throws Exception {
        // Seven rows on disk past a root at the fifth; the base drops 2026-01-01, below the root. The rows the
        // resume re-reads, the sixth and seventh, are still there.
        oneRowTurns();
        assertMemoryLeak(() -> {
            createViewOverThreeDays("");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 7);
                Assert.assertEquals(5, viewInstance().getSeedCheckpointDataOffset());
                execute("ALTER TABLE base DROP PARTITION LIST '2026-01-01'");
                drainWalQueue();
                restart();
                finish(job);
                Assert.assertEquals(0, job.getStatsForTest().get(LiveViewRefreshStats.SEED_RESUME_FALLBACK_COUNT));
                assertNoRefreshFaults("lv");
            }
            assertViewEquals("shadow", "");
        });
    }

    @Test
    public void testFallbackRebuildRefusedByAWalSuspensionPauses() throws Exception {
        // The resume finds a back-dated row below the rows it read and rebuilds the view, and the write gate
        // refuses that rebuild's commit: SUSPEND WAL landed right before it. A pause, uncharged, with the view
        // ACTIVE and its window-state debt standing; after RESUME WAL the gate rebuilds the view.
        oneRowTurns();
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            createViewOverThreeDays("");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 7);
                executeOnBaseAndShadow("INSERT INTO %s VALUES ('2026-01-02T00:00:25.000000Z', 'a', 100)");
                drainWalQueue();
                restart();
                final LiveViewInstance instance = viewInstance();
                final TableToken lvToken = instance.getLiveViewToken();
                final AtomicBoolean isArmed = new AtomicBoolean(true);
                CairoEngine.setRoleSwitchMintObserver(() -> {
                    if (isArmed.compareAndSet(true, false)) {
                        engine.addWalApplySuspended(lvToken);
                        engine.getTableSequencerAPI().suspendTable(lvToken, ErrorTag.DISK_FULL, "manual halt");
                    }
                });
                try {
                    runTurn(job);
                } finally {
                    CairoEngine.setRoleSwitchMintObserver(null);
                }
                Assert.assertFalse("the rebuild's commit must meet the suspension", isArmed.get());
                Assert.assertEquals(LiveViewState.SEED_STATE_ACTIVE, instance.getStateReader().getSeedState());
                Assert.assertTrue(instance.isWindowStateDirty());
                Assert.assertEquals(0, instance.getFlushRetryCount());
                Assert.assertFalse(instance.isInvalid());
                Assert.assertFalse(instance.isCheckpointRecoveryBlocked());
                execute("ALTER LIVE VIEW lv RESUME WAL");
                finish(job);
                Assert.assertFalse(instance.isWindowStateDirty());
                Assert.assertFalse(instance.isInvalid());
            }
            assertViewEquals("base", "");
        });
    }

    @Test
    public void testFilteredResumeCountsTheRowsItsFilterRejects() throws Exception {
        // WHERE x > 3, two passing rows a turn. The second turn reads the first four rows at
        // 2026-01-02T00:00:00 - NULL, 5, 2 and 6 - and seals a root there holding two of its rows. After the
        // base drops 2026-01-01 and the view restarts, the sweep's cursor sits past those four base rows,
        // rejected ones included: the next turn reads NULL, 7 and 8 and ends at base offset 4 + 3. Counting
        // only the passing rows would put it at 2 and feed 6 a second time.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 2);
        assertMemoryLeak(() -> {
            final String rows = """
                    ('2026-01-01T00:00:10.000000Z', 'a', 10),
                    ('2026-01-01T00:00:20.000000Z', 'b', 11),
                    ('2026-01-02T00:00:00.000000Z', 'a', NULL),
                    ('2026-01-02T00:00:00.000000Z', 'b', 5),
                    ('2026-01-02T00:00:00.000000Z', 'a', 2),
                    ('2026-01-02T00:00:00.000000Z', 'a', 6),
                    ('2026-01-02T00:00:00.000000Z', 'b', NULL),
                    ('2026-01-02T00:00:00.000000Z', 'c', 7),
                    ('2026-01-03T00:00:10.000000Z', 'a', 8),
                    ('2026-01-03T00:00:20.000000Z', 'b', 9)""";
            createView(rows, " WHERE x > 3");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance before = driveSeedToOffset(job, 6);
                Assert.assertEquals(6, before.getSeedCheckpointDataOffset());
                execute("ALTER TABLE base DROP PARTITION LIST '2026-01-01'");
                drainWalQueue();
                restart();
                runTurn(job);
                Assert.assertEquals(7, viewInstance().getSeedDataOffset());
                finish(job);
                assertNoRefreshFaults("lv");
            }
            assertViewEquals("shadow", " WHERE x > 3");
        });
    }

    @Test
    public void testFilteredSeedAtServerDefaults() throws Exception {
        // The server's defaults, a turn of up to 1_000_000 rows or 50 ms, over 2_000_000 rows at one timestamp,
        // under a filter that passes every row and takes 1 us a row. Each turn skips the rows the turns before it
        // fed there by their count, so each feeds 50_000 rows in its 50 ms. Running the filter over those rows
        // again would spend the second turn's budget on its skip and leave every turn after it a single row. The
        // filter passes the first row, so each of the 40 turns after the first skips by count, past 50_000 to
        // 2_000_000 rows, without reading one.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1_000_000);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_REFRESH_TURN_MAX_DURATION_MICROS, 50_000);
        assertMemoryLeak(() -> {
            installSeedFilter("lv", x -> true).onEvaluation = count -> currentMicros++;
            createTieBase("TIMESTAMP", "SYMBOL");
            insertTieRows("base", TIE_TS, 1, 2_000_000, "{n}");
            drainWalQueue();
            createLiveView(TIE_SELECT + " WHERE test_latched_counter()");
            final int evaluationsBefore = TestLatchedCounterFunctionFactory.getCount();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewSeedSkipCost seedSkipCost = LiveViewSeedSkipCost.install(job);
                final LongList fedRowsPerTurn = driveSeedTurns(job, "lv", new LongList());
                Assert.assertEquals(sameRowsPerTurn(40, 50_000).toString(), fedRowsPerTurn.toString());
                Assert.assertEquals(2_000_000, TestLatchedCounterFunctionFactory.getCount() - evaluationsBefore);
                Assert.assertEquals(0, job.getStatsForTest().get(LiveViewRefreshStats.SEED_TURN_REFILTERED_ROWS));
                seedSkipCost.assertSkipsReadNoRow(40);
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv");
            }
            assertTieViewEquals(TIE_SELECT);
        });
    }

    @Test
    public void testFilteredSeedDataOffsetCountsTheRowsEachTurnRead() throws Exception {
        // x = 1 to 300 at one timestamp under WHERE x % 3 = 0, ten rows a turn: each turn reads 30 base rows to feed
        // its ten. The second turn runs the filter again over the 30 rows the first one read, and the third and
        // fourth skip the 60 and 90 rows the turns before them read by their count. Every turn moves the data
        // offset by the 30 rows it read past its skip, so it ends at 30, 60, 90 and 120.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 10);
        assertMemoryLeak(() -> {
            createTieBase("TIMESTAMP", "SYMBOL");
            insertTieRows("base", TIE_TS, 1, 300, "{n}");
            drainWalQueue();
            createLiveView(TIE_SELECT + " WHERE x % 3 = 0");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = viewInstance();
                final LiveViewRefreshStats stats = job.getStatsForTest();
                final LongList fedRowsPerTurn = new LongList();
                final LongList dataOffsetPerTurn = new LongList();
                final LongList skippedRowsPerTurn = new LongList();
                final LongList refilteredRowsPerTurn = new LongList();
                for (int turn = 0; turn < 4; turn++) {
                    final long skippedBefore = stats.get(LiveViewRefreshStats.SEED_TURN_SKIPPED_ROWS);
                    final long refilteredBefore = stats.get(LiveViewRefreshStats.SEED_TURN_REFILTERED_ROWS);
                    runSeedTurn(job, "lv", fedRowsPerTurn);
                    dataOffsetPerTurn.add(instance.getSeedDataOffset());
                    skippedRowsPerTurn.add(stats.get(LiveViewRefreshStats.SEED_TURN_SKIPPED_ROWS) - skippedBefore);
                    refilteredRowsPerTurn.add(stats.get(LiveViewRefreshStats.SEED_TURN_REFILTERED_ROWS) - refilteredBefore);
                }
                Assert.assertEquals("[10,10,10,10]", fedRowsPerTurn.toString());
                Assert.assertEquals("[0,30,60,90]", skippedRowsPerTurn.toString());
                Assert.assertEquals("[0,30,0,0]", refilteredRowsPerTurn.toString());
                Assert.assertEquals("[30,60,90,120]", dataOffsetPerTurn.toString());
                finish(job);
                Assert.assertEquals(100, instance.getLvRowsTotal());
                assertNoRefreshFaults("lv");
            }
            assertTieViewEquals(TIE_SELECT + " WHERE x % 3 = 0");
        });
    }

    @Test
    public void testFilteredSeedEvaluatesFilterOncePerTieRow() throws Exception {
        // 1_000 rows at one timestamp, ten rows a turn, under a filter that passes every row. Each turn skips the
        // rows the turns before it fed there by their count, so the filter runs once a row; running it over them
        // again would run it 10 * (1 + ... + 100) = 50_500 more times. The 101st turn finds no row left.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 10);
        assertMemoryLeak(() -> {
            installSeedFilter("lv", x -> true);
            createTieBase("TIMESTAMP", "SYMBOL");
            insertTieRows("base", TIE_TS, 1, 1_000, "{n}");
            drainWalQueue();
            createLiveView(TIE_SELECT + " WHERE test_latched_counter()");
            final int evaluationsBefore = TestLatchedCounterFunctionFactory.getCount();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LongList fedRowsPerTurn = driveSeedTurns(job, "lv", new LongList());
                Assert.assertEquals(sameRowsPerTurn(100, 10).toString(), fedRowsPerTurn.toString());
                Assert.assertEquals(1_000, TestLatchedCounterFunctionFactory.getCount() - evaluationsBefore);
                final LiveViewRefreshStats stats = job.getStatsForTest();
                Assert.assertEquals(100, stats.get(LiveViewRefreshStats.SEED_TURN_RESUME_COUNT));
                Assert.assertEquals(50_500, stats.get(LiveViewRefreshStats.SEED_TURN_SKIPPED_ROWS));
                Assert.assertEquals(0, stats.get(LiveViewRefreshStats.SEED_TURN_REFILTERED_ROWS));
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv");
            }
            assertTieViewEquals(TIE_SELECT);
        });
    }

    @Test
    public void testFilteredSeedFilesFaultInTieSkipResumes() throws Exception {
        // Ten passing rows a turn over 300 rows at one timestamp. Before the third turn the reader copy the turns
        // read is released, and the third turn's open of the tie group's x column fails once: the turn feeds
        // nothing and faults. The next turn resumes, and the view ends with every row once, then takes a row
        // the base commits after the seed.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 10);
        assertMemoryLeak(fault, () -> {
            createTieBase("TIMESTAMP", "SYMBOL");
            insertTieRows("base", TIE_TS, 1, 300, "{n}");
            drainWalQueue();
            createLiveView(TIE_SELECT + " WHERE x % 3 = 0");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LongList fedRowsPerTurn = new LongList();
                runSeedTurn(job, "lv", fedRowsPerTurn);
                runSeedTurn(job, "lv", fedRowsPerTurn);
                final LiveViewInstance instance = viewInstance();
                Assert.assertEquals(20, instance.getLvRowsTotal());
                engine.releaseInactive();
                fault.failOpens(engine.verifyTableName("base").getDirName(), "2026-01-01", "x.d", EMFILE, 1);
                runTurn(job);
                Assert.assertEquals(1, fault.getHits());
                Assert.assertEquals("the faulted turn fed no row", 20, instance.getLvRowsTotal());
                Assert.assertEquals(1, instance.getRefreshFaultCount());
                // The faulted turn left the position the second turn counted: 60 base rows through its 20 rows.
                Assert.assertEquals(20, instance.getSeedLastFedTsRows());
                Assert.assertEquals(60, instance.getSeedLastFedTsBaseRows());
                finish(job);
                Assert.assertEquals(1, instance.getRefreshFaultCount());
                Assert.assertFalse(instance.isInvalid());
                Assert.assertEquals(30, job.getStatsForTest().get(LiveViewRefreshStats.SEED_TURN_REFILTERED_ROWS));
                execute("INSERT INTO base VALUES ('2026-01-02T00:00:00.000000Z', 'a', 3_000, 'tag_0')");
                drainWalQueue();
                driveRefreshToQuiescence(job);
                Assert.assertEquals(101, instance.getLvRowsTotal());
            }
            assertTieViewEquals(TIE_SELECT + " WHERE x % 3 = 0");
        });
    }

    @Test
    public void testFilteredSeedOverEmptyBase() throws Exception {
        // The base's rows were truncated before CREATE: the first turn reads no row and ends the seed.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 10);
        assertMemoryLeak(() -> {
            createTieBase("TIMESTAMP", "SYMBOL");
            insertTieRows("base", TIE_TS, 1, 10, "{n}");
            execute("TRUNCATE TABLE base");
            drainWalQueue();
            assertSeedMatchesModel(x -> true, "", 10);
        });
    }

    @Test
    public void testFilteredSeedOverSeveralTieGroups() throws Exception {
        // Ten timestamps holding 1, 7, 1, 23, 50, 2, 1, 40, 3 and 12 rows, of which WHERE x % 4 = 1 passes one in
        // four, five rows a turn: turns end inside and at the end of tie groups, and start timestamps after rows
        // the filter rejected at the timestamp before them and at their own.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 5);
        assertMemoryLeak(() -> {
            createTieBase("TIMESTAMP", "SYMBOL");
            final int[] groupSizes = {1, 7, 1, 23, 50, 2, 1, 40, 3, 12};
            long firstN = 1;
            for (int group = 0; group < groupSizes.length; group++) {
                insertTieRows("base", "2026-01-01T12:00:0" + group + ".000000Z", firstN, groupSizes[group], "{n}");
                firstN += groupSizes[group];
            }
            drainWalQueue();
            final LiveViewSeedSweepModel model = assertSeedMatchesModel(x -> x % 4 == 1, " WHERE x % 4 = 1", 5);
            Assert.assertTrue("some turn re-filters", model.refilteredRows > 0);
        });
    }

    @Test
    public void testFilteredSeedOverSingleRow() throws Exception {
        // One row, one row a turn: the second turn skips it and finds nothing more.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> {
            createTieBase("TIMESTAMP", "SYMBOL");
            insertTieRows("base", TIE_TS, 1, 1, "{n}");
            drainWalQueue();
            final LiveViewSeedSweepModel model = assertSeedMatchesModel(x -> x > 0, " WHERE x > 0", 1);
            Assert.assertEquals(1, model.skippedRows);
        });
    }

    @Test
    public void testFilteredSeedRefiltersOnlyTheFirstTurnOfATieGroup() throws Exception {
        // x = 1 to 999 at one timestamp, under a filter that passes x % 3 = 0, ten rows a turn. The first turn reads
        // x = 1 and 2 ahead of the first row it feeds, x = 3, and cannot tell whether they sit at that row's
        // timestamp or at one before it. So the second turn runs the filter again over the rows there through the
        // last row the first one fed, x = 30, and counts them; the 32 turns after it skip by that count, 60, 90, ...
        // and 990 rows, without the filter.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 10);
        assertMemoryLeak(() -> {
            installSeedFilter("lv", x -> x % 3 == 0);
            createTieBase("TIMESTAMP", "SYMBOL");
            insertTieRows("base", TIE_TS, 1, 999, "{n}");
            drainWalQueue();
            createLiveView(TIE_SELECT + " WHERE test_latched_counter()");
            final int evaluationsBefore = TestLatchedCounterFunctionFactory.getCount();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LongList fedRowsPerTurn = driveSeedTurns(job, "lv", new LongList());
                final LongList expectedRowsPerTurn = sameRowsPerTurn(33, 10);
                expectedRowsPerTurn.setQuick(33, 3);
                Assert.assertEquals(expectedRowsPerTurn.toString(), fedRowsPerTurn.toString());
                Assert.assertEquals(999 + 30, TestLatchedCounterFunctionFactory.getCount() - evaluationsBefore);
                final LiveViewRefreshStats stats = job.getStatsForTest();
                Assert.assertEquals(33, stats.get(LiveViewRefreshStats.SEED_TURN_RESUME_COUNT));
                Assert.assertEquals(30, stats.get(LiveViewRefreshStats.SEED_TURN_REFILTERED_ROWS));
                Assert.assertEquals(16_830, stats.get(LiveViewRefreshStats.SEED_TURN_SKIPPED_ROWS));
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv");
            }
            assertTieViewEquals(TIE_SELECT + " WHERE x % 3 = 0");
        });
    }

    @Test
    public void testFilteredSeedRestartAfterTheKeyPartitionDropped() throws Exception {
        // Under WHERE x % 3 = 0 the first turn reads 2026-01-01's 20 rows, ten of which pass: five at 11:00 and
        // five at 12:00 after rows the filter rejected there.
        assertSeedRestartAfterTheKeyPartitionDropped(" WHERE x % 3 = 0", "{n}");
    }

    @Test
    public void testFilteredSeedRestartMidTieGroupSkipsWithoutRefilter() throws Exception {
        // Five passing rows at 11:59:59, then x = 16 to 315 at 12:00:00, of which WHERE x % 3 = 0 passes one in
        // three, ten rows a turn. The first turn feeds the five and x = 18 to 30 after reading x = 16 and 17, and
        // seals the root there, the only one the tie group lets the sweep seal. The second turn runs the filter
        // again over the 15 rows at 12:00:00 through x = 30 to count them. After a restart at the tenth turn, the
        // resume finds the root's five rows on the new snapshot through those same 15 rows, so the turns skip by
        // that count from the first one on, and none runs the filter again.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 10);
        assertMemoryLeak(() -> {
            createTieBase("TIMESTAMP", "SYMBOL");
            insertTieRows("base", "2026-01-01T11:59:59.000000Z", 1, 5, "{n} * 3");
            insertTieRows("base", TIE_TS, 16, 300, "{n}");
            drainWalQueue();
            createLiveView(TIE_SELECT + " WHERE x % 3 = 0");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LongList fedRowsPerTurn = new LongList();
                for (int turn = 0; turn < 10; turn++) {
                    runSeedTurn(job, "lv", fedRowsPerTurn);
                }
                Assert.assertEquals(20, viewInstance().getSeedCheckpointDataOffset());
                final LiveViewRefreshStats stats = job.getStatsForTest();
                Assert.assertEquals(15, stats.get(LiveViewRefreshStats.SEED_TURN_REFILTERED_ROWS));
                restart();
                final long skippedBefore = stats.get(LiveViewRefreshStats.SEED_TURN_SKIPPED_ROWS);
                runTurn(job);
                Assert.assertEquals(15, stats.get(LiveViewRefreshStats.SEED_TURN_SKIPPED_ROWS) - skippedBefore);
                finish(job);
                Assert.assertEquals(15, stats.get(LiveViewRefreshStats.SEED_TURN_REFILTERED_ROWS));
                Assert.assertEquals(105, viewInstance().getLvRowsTotal());
                Assert.assertEquals(0, stats.get(LiveViewRefreshStats.SEED_RESUME_FALLBACK_COUNT));
                assertNoRefreshFaults("lv");
            }
            assertTieViewEquals(TIE_SELECT + " WHERE x % 3 = 0");
        });
    }

    @Test
    public void testFilteredSeedSkipLandsAroundAColumnTop() throws Exception {
        // y is added after the first 30 rows at one timestamp, and the view reads it: five rows a turn under
        // WHERE x % 2 = 0 put the turns' skips ahead of the column top, on it and past it.
        assertFilteredSeedOverAColumnTop(" WHERE x % 2 = 0", x -> x % 2 == 0, 5);
    }

    @Test
    public void testFilteredSeedSkipsTieGroupWithoutRefilterByIndexedSymbol() throws Exception {
        assertFilteredSeedSkipsTieGroupWithoutRefilter("SYMBOL INDEX", " WHERE sym = 'a'", x -> x % 3 == 0);
    }

    @Test
    public void testFilteredSeedSkipsTieGroupWithoutRefilterByNumber() throws Exception {
        assertFilteredSeedSkipsTieGroupWithoutRefilter("SYMBOL", " WHERE x % 10 = 0", x -> x % 10 == 0);
    }

    @Test
    public void testFilteredSeedSkipsTieGroupWithoutRefilterByRegex() throws Exception {
        assertFilteredSeedSkipsTieGroupWithoutRefilter("SYMBOL", " WHERE tag ~ 'g_[5-9]$'", x -> x % 10 >= 5);
    }

    @Test
    public void testFilteredSeedSkipsTieGroupWithoutRefilterBySymbol() throws Exception {
        assertFilteredSeedSkipsTieGroupWithoutRefilter("SYMBOL", " WHERE sym = 'a'", x -> x % 3 == 0);
    }

    @Test
    public void testFilteredSeedSkipsTieGroupWithoutRefilterByVarchar() throws Exception {
        assertFilteredSeedSkipsTieGroupWithoutRefilter("SYMBOL", " WHERE tag = 'tag_3'", x -> x % 10 == 3);
    }

    @Test
    public void testFilteredSeedStartFromTieTimestampAfterARejectedRow() throws Exception {
        // START FROM the tie group's timestamp, whose first row WHERE x % 4 = 0 rejects: the first turn cannot
        // tell where the rows it read ahead of its first fed row sit, and the second runs the filter over them again.
        assertFilteredSeedStartsFromTieTimestamp("x % 4 = 0", x -> x % 4 == 0, true);
    }

    @Test
    public void testFilteredSeedStartFromTieTimestampAtAPassingRow() throws Exception {
        // START FROM the tie group's timestamp, whose first row WHERE x % 4 = 2 passes: the cursor opens at it, so
        // the sweep counts the rows there from the first one, and no turn runs the filter again.
        assertFilteredSeedStartsFromTieTimestamp("x % 4 = 2", x -> x % 4 == 2, false);
    }

    @Test
    public void testFilteredSeedSurvivesO3BetweenTurns() throws Exception {
        // Ten passing rows a turn over 300 rows at one timestamp. Between the second turn and the third, the base
        // commits rows at that timestamp and below it, into the partition the sweep reads. The sweep reads its
        // pinned snapshot alone, so its turns match the model over the rows it pinned, and skip by count where the
        // model does, without reading a row of the scan; the drain after it takes the new rows. The commit's
        // notification has a refresh pass run more than one turn, so the passes do not tell the turns apart.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 10);
        assertMemoryLeak(() -> {
            installSeedFilter("lv", x -> x % 3 == 0);
            createTieBase("TIMESTAMP", "SYMBOL");
            insertTieRows("base", TIE_TS, 1, 300, "{n}");
            drainWalQueue();
            final LiveViewSeedSweepModel model = seedSweepModel("SELECT ts, x FROM base", x -> true, x -> x % 3 == 0, 10);
            createLiveView(TIE_SELECT + " WHERE test_latched_counter()");
            final int evaluationsBefore = TestLatchedCounterFunctionFactory.getCount();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewSeedSkipCost seedSkipCost = LiveViewSeedSkipCost.install(job);
                final LongList fedRowsPerTurn = new LongList();
                runSeedTurn(job, "lv", fedRowsPerTurn);
                runSeedTurn(job, "lv", fedRowsPerTurn);
                insertTieRows("base", TIE_TS, 1_001, 10, "{n}");
                insertTieRows("base", "2026-01-01T06:00:00.000000Z", 2_001, 5, "{n}");
                drainWalQueue();
                driveSeedTurns(job, "lv", fedRowsPerTurn);
                Assert.assertEquals(model.evaluations, TestLatchedCounterFunctionFactory.getCount() - evaluationsBefore);
                model.assertResumes(job.getStatsForTest());
                seedSkipCost.assertSkipsReadNoRow(model.countedSkipCount);
                Assert.assertEquals(100, viewInstance().getLvRowsTotal());
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv");
            }
            assertTieViewEquals(TIE_SELECT + " WHERE x % 3 = 0");
        });
    }

    @Test
    public void testFilteredSeedTieGroupAcrossPageFrames() throws Exception {
        // Page frames of 64 rows: the turns' skips over 1_000 rows at one timestamp land inside frames.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 64);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 10);
        assertMemoryLeak(() -> {
            createTieBase("TIMESTAMP", "SYMBOL");
            insertTieRows("base", TIE_TS, 1, 1_000, "{n}");
            drainWalQueue();
            assertSeedMatchesModel(x -> x % 3 == 0, " WHERE x % 3 = 0", 10);
        });
    }

    @Test
    public void testFilteredSeedTieGroupAfterAddColumnMidSeed() throws Exception {
        // A column added to the base between two turns: the sweep keeps reading the snapshot it pinned, and its
        // turns match the model over it.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 10);
        assertMemoryLeak(() -> {
            installSeedFilter("lv", x -> x % 3 == 0);
            createTieBase("TIMESTAMP", "SYMBOL");
            insertTieRows("base", TIE_TS, 1, 300, "{n}");
            drainWalQueue();
            final LiveViewSeedSweepModel model = seedSweepModel("SELECT ts, x FROM base", x -> true, x -> x % 3 == 0, 10);
            createLiveView(TIE_SELECT + " WHERE test_latched_counter()");
            final int evaluationsBefore = TestLatchedCounterFunctionFactory.getCount();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LongList fedRowsPerTurn = new LongList();
                runSeedTurn(job, "lv", fedRowsPerTurn);
                runSeedTurn(job, "lv", fedRowsPerTurn);
                execute("ALTER TABLE base ADD COLUMN z INT");
                drainWalQueue();
                driveSeedTurns(job, "lv", fedRowsPerTurn);
                Assert.assertEquals(model.evaluations, TestLatchedCounterFunctionFactory.getCount() - evaluationsBefore);
                model.assertTurns(job.getStatsForTest(), fedRowsPerTurn);
                Assert.assertEquals(0, viewInstance().getRefreshFaultCount());
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv");
            }
            assertTieViewEquals(TIE_SELECT + " WHERE x % 3 = 0");
        });
    }

    @Test
    public void testFilteredSeedTieGroupAtTheBaseEnd() throws Exception {
        // Twenty rows at timestamps of their own, then 200 rows at the newest timestamp, seven rows a turn.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 7);
        assertMemoryLeak(() -> {
            createTieBase("TIMESTAMP", "SYMBOL");
            execute("""
                    INSERT INTO base SELECT '2026-01-01T11:00:00.000000Z'::TIMESTAMP + x * 1_000_000,
                    CASE x % 3 WHEN 0 THEN 'a' WHEN 1 THEN 'b' ELSE 'c' END, x, 'tag_' || (x % 10)
                    FROM long_sequence(20)""");
            insertTieRows("base", TIE_TS, 21, 200, "{n}");
            drainWalQueue();
            assertSeedMatchesModel(x -> x % 5 == 1, " WHERE x % 5 = 1", 7);
        });
    }

    @Test
    public void testFilteredSeedTieGroupNanosBase() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 10);
        assertMemoryLeak(() -> {
            createTieBase("TIMESTAMP_NS", "SYMBOL");
            insertTieRows("base", "2026-01-01T12:00:00.000000123Z", 1, 300, "{n}");
            insertTieRows("base", "2026-01-01T12:00:00.000000124Z", 301, 30, "{n}");
            drainWalQueue();
            assertSeedMatchesModel(x -> x % 3 == 0, " WHERE x % 3 = 0", 10);
        });
    }

    @Test
    public void testFilteredSeedTieGroupPassingOnlyItsLastRow() throws Exception {
        // Fifty rows at one timestamp, of which the filter passes only the last, one row a turn: the second turn
        // runs the filter over all fifty again to skip the one the first fed, and finds nothing more.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> {
            createTieBase("TIMESTAMP", "SYMBOL");
            insertTieRows("base", TIE_TS, 1, 50, "{n}");
            drainWalQueue();
            final LiveViewSeedSweepModel model = assertSeedMatchesModel(x -> x == 50, " WHERE x = 50", 1);
            Assert.assertEquals(50, model.refilteredRows);
            Assert.assertEquals(100, model.evaluations);
        });
    }

    @Test
    public void testFilteredSeedTieGroupStraddlesAColumnTop() throws Exception {
        // y is added after the first 30 rows at one timestamp, and the view filters on it: the rows below the
        // column top read y as NULL, and the filter rejects them.
        assertFilteredSeedOverAColumnTop(" WHERE y > 0", x -> x > 30 && x % 3 != 0, 4);
    }

    @Test
    public void testFilteredSeedTieGroupUnderAnAnchoredWindow() throws Exception {
        // Two days of 150 rows at one timestamp each, under a window the anchor resets each day: the turns' skips
        // run below the anchor dispatch. The oracle numbers each day's rows apart.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 10);
        assertMemoryLeak(() -> {
            createTieBase("TIMESTAMP", "SYMBOL");
            insertTieRows("base", TIE_TS, 1, 150, "{n}");
            insertTieRows("base", "2026-01-02T12:00:00.000000Z", 151, 150, "{n}");
            drainWalQueue();
            final LiveViewSeedSweepModel model = seedSweepModel("SELECT ts, x FROM base", x -> true, x -> x % 2 == 0, 10);
            createLiveView("SELECT ts, sym, x, row_number() OVER w AS rn FROM base WHERE x % 2 = 0 "
                    + "WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                model.assertTurns(job.getStatsForTest(), driveSeedTurns(job, "lv", new LongList()));
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv");
            }
            final String dayRows = "SELECT ts, sym, x, row_number() OVER (PARTITION BY sym ORDER BY ts) AS rn FROM base WHERE ts IN ";
            assertTieViewEquals(dayRows + "'2026-01-01' AND x % 2 = 0 UNION ALL " + dayRows + "'2026-01-02' AND x % 2 = 0");
        });
    }

    @Test
    public void testFilteredSeedTieGroupUnderProjections() throws Exception {
        // A renamed key, a computed column and an expression over the window's value: the turns' skips run below
        // the projections the view maps its window's input and output through.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 10);
        assertMemoryLeak(() -> {
            createTieBase("TIMESTAMP", "SYMBOL");
            insertTieRows("base", TIE_TS, 1, 300, "{n}");
            drainWalQueue();
            final LiveViewSeedSweepModel model = seedSweepModel("SELECT ts, x FROM base", x -> true, x -> x % 2 == 0, 10);
            final String select = "SELECT ts, sym AS s, x, x * 2 AS x2, "
                    + "x - avg(x) OVER (PARTITION BY s ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS dev "
                    + "FROM base WHERE x % 2 = 0";
            createLiveView(select);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                model.assertTurns(job.getStatsForTest(), driveSeedTurns(job, "lv", new LongList()));
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv");
            }
            assertTieViewEquals(select);
        });
    }

    @Test
    public void testFilteredSeedTieGroupWithNullFilterInputs() throws Exception {
        // NULL, negative and positive x interleave at one timestamp under WHERE x > 0, which rejects NULL.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 7);
        assertMemoryLeak(() -> {
            createTieBase("TIMESTAMP", "SYMBOL");
            insertTieRows("base", TIE_TS, 1, 200, "CASE WHEN {n} % 4 = 0 THEN NULL WHEN {n} % 4 = 1 THEN -{n} ELSE {n} END");
            drainWalQueue();
            assertSeedMatchesModel(x -> x != Numbers.LONG_NULL && x > 0, " WHERE x > 0", 7);
        });
    }

    @Test
    public void testFilteredSeedTurnsKeepTheirRowBudgetOverATieGroup() throws Exception {
        // 3_000 rows at one timestamp, 100 rows or 1_000 us a turn, under a filter that passes every row and takes
        // 1 us a row. Every turn feeds its 100 rows in 100 us. Running the filter again over the rows fed before it
        // would cost the eleventh turn its whole budget, and every turn after it would feed a single row.
        assertFilteredSeedTurnsKeepTheirRowBudget(x -> true, "", sameRowsPerTurn(30, 100), 3_000);
    }

    @Test
    public void testFilteredSeedTurnsKeepTheirRowBudgetOverATieGroupWithRejectedRows() throws Exception {
        // The same under a filter that passes x % 3 = 0: a turn reads 300 rows in 300 us for its 100, and the second
        // turn runs the filter again over the 300 the first read, 600 us in all.
        assertFilteredSeedTurnsKeepTheirRowBudget(x -> x % 3 == 0, " WHERE x % 3 = 0", sameRowsPerTurn(10, 100), 3_000 + 300);
    }

    @Test
    public void testLastingTimelineFaultResumesWithoutTheRoot() throws Exception {
        // The checkpoint timeline cannot be opened on any retry. Once the flush-retry budget runs out, the
        // resume goes on without the root, sweeping again behind the rows on disk, rather than invalidating
        // the view. The budget starts over for it, so one more fault does not invalidate the view either: the
        // resume's count of the rows it re-reads fails once, opening 2026-01-03.
        oneRowTurns();
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_FLUSH_RETRY_MAX, 2);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_FLUSH_RETRY_MAX_DURATION_MICROS, Micros.HOUR_MICROS);
        assertMemoryLeak(fault, () -> {
            createViewOverThreeDays("");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 7);
                restart();
                engine.releaseInactive();
                final LiveViewInstance instance = viewInstance();
                fault.failOpens(instance.getLiveViewToken().getDirName(), null, "_timeline", EMFILE, Integer.MAX_VALUE);
                for (int turn = 1; turn <= 2; turn++) {
                    runTurn(job);
                    Assert.assertEquals(turn, instance.getRefreshFaultCount());
                    Assert.assertFalse(instance.isSeedResumeAttempted());
                    Assert.assertFalse(instance.isInvalid());
                }
                Assert.assertEquals("the budget starts over", 0, instance.getFlushRetryCount());
                fault.alsoFail(engine.verifyTableName("base").getDirName(), "2026-01-03", "x.d", EMFILE);
                runTurn(job);
                Assert.assertTrue("the resume ran without the root", instance.isSeedResumeAttempted());
                Assert.assertEquals(0, instance.getSeedDataOffset());
                Assert.assertEquals(3, instance.getRefreshFaultCount());
                Assert.assertEquals(1, instance.getFlushRetryCount());
                Assert.assertFalse(instance.isInvalid());
                fault.disarm();
                finish(job);
                Assert.assertFalse(instance.isInvalid());
                Assert.assertEquals(0, instance.getFlushRetryCount());
            }
            assertViewEquals("base", "");
        });
    }

    @Test
    public void testLastingWalkFaultRebuildsTheView() throws Exception {
        // The base WAL event file of a commit since the root cannot be read on any retry. Once the
        // flush-retry budget runs out, the resume takes the commit for a change and rebuilds the view from the
        // base, which needs no base WAL, rather than invalidating it.
        oneRowTurns();
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_FLUSH_RETRY_MAX, 2);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_FLUSH_RETRY_MAX_DURATION_MICROS, Micros.HOUR_MICROS);
        assertMemoryLeak(fault, () -> {
            createViewOverThreeDays("");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 7);
                appendTwoRowsAboveTheBase();
                restart();
                final LiveViewInstance instance = viewInstance();
                fault.failBaseEventOpens(engine.verifyTableName("base").getDirName(), EMFILE, Integer.MAX_VALUE);
                for (int turn = 1; turn <= 3 && instance.getStateReader().getSeedState() == LiveViewState.SEED_STATE_SEEDING; turn++) {
                    runTurn(job);
                    Assert.assertFalse(instance.isInvalid());
                }
                fault.disarm();
                finish(job);
                Assert.assertFalse(instance.isInvalid());
                Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.SEED_RESUME_FALLBACK_COUNT));
            }
            assertViewEquals("base", "");
        });
    }

    @Test
    public void testMidSeedFaultAfterADropRepositionsOnTheKeptPin() throws Exception {
        // Two rows a turn, roots at the second and fourth base rows. The base drops 2026-01-01 and the view
        // restarts: the resume places the sweep after the root at the fourth row, at offset 1 of the new
        // snapshot. The next turn reads the fifth row and fails opening 2026-01-03, so the recovery re-arms the
        // resume on the snapshot it keeps, from the same root. Its offset of 4 counts rows of the snapshot
        // before the drop; the resume must place the sweep at 1 again, not skip four rows of this one.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 2);
        assertMemoryLeak(fault, () -> {
            createView(KEPT_PIN_ROWS, "");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 4);
                Assert.assertEquals(4, viewInstance().getSeedCheckpointDataOffset());
                execute("ALTER TABLE base DROP PARTITION LIST '2026-01-01'");
                drainWalQueue();
                restart();
                engine.releaseInactive();
                final LiveViewInstance instance = viewInstance();
                fault.failOpens(engine.verifyTableName("base").getDirName(), "2026-01-03", "x.d", EMFILE, 1);
                runTurn(job);
                Assert.assertEquals(1, fault.getHits());
                Assert.assertEquals(1, instance.getRefreshFaultCount());
                Assert.assertFalse(instance.isSeedResumeAttempted());
                Assert.assertNotNull("the recovery keeps the pinned snapshot", instance.getSeedBaseReader());
                finish(job);
                Assert.assertFalse(instance.isInvalid());
                Assert.assertEquals(0, job.getStatsForTest().get(LiveViewRefreshStats.SEED_RESUME_FALLBACK_COUNT));
            }
            assertViewEquals("shadow", "");
        });
    }

    @Test
    public void testMissingBaseWalRebuildsTheView() throws Exception {
        // The base WAL of the commits since the root is gone, as a backup restore leaves it: the resume cannot
        // tell what those commits changed, and rebuilds the view from the base table.
        oneRowTurns();
        assertMemoryLeak(() -> {
            createViewOverThreeDays("");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 7);
                appendTwoRowsAboveTheBase();
                restart();
                engine.releaseAllReaders();
                engine.releaseAllWriters();
                engine.releaseInactive();
                removeBaseWal("base");
                finish(job);
                Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.SEED_RESUME_FALLBACK_COUNT));
                assertNoRefreshFaults("lv");
            }
            assertViewEquals("base", "");
        });
    }

    @Test
    public void testOneShotCountFaultIsChargedAndRetried() throws Exception {
        // The count of the rows the resume re-reads fails once, on the first open of 2026-01-03. It is charged,
        // and the next turn counts again on the same snapshot.
        oneRowTurns();
        assertMemoryLeak(fault, () -> {
            createViewOverThreeDays(" WHERE x > 0");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 7);
                restart();
                engine.releaseInactive();
                final LiveViewInstance instance = viewInstance();
                fault.failOpens(engine.verifyTableName("base").getDirName(), "2026-01-03", "x.d", EMFILE, 1);
                runTurn(job);
                Assert.assertEquals(1, fault.getHits());
                Assert.assertEquals(1, instance.getRefreshFaultCount());
                Assert.assertEquals(Numbers.LONG_NULL, instance.getSeedDataOffset());
                finish(job);
                Assert.assertFalse(instance.isInvalid());
                Assert.assertEquals(0, instance.getFlushRetryCount());
            }
            assertViewEquals("base", " WHERE x > 0");
        });
    }

    @Test
    public void testOneShotTimelineFaultKeepsTheRoot() throws Exception {
        // The checkpoint timeline cannot be opened once when the resume restores the root. The fault is
        // charged and the resume runs again with the root: the first turn that sweeps continues after it,
        // at offset 6, rather than from offset 0.
        oneRowTurns();
        assertMemoryLeak(fault, () -> {
            createViewOverThreeDays("");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 7);
                restart();
                final LiveViewInstance instance = viewInstance();
                fault.failOpens(instance.getLiveViewToken().getDirName(), null, "_timeline", EMFILE, 1);
                runTurn(job);
                Assert.assertEquals(1, fault.getHits());
                Assert.assertEquals(1, instance.getRefreshFaultCount());
                Assert.assertFalse(instance.isSeedResumeAttempted());
                for (int turn = 0; turn < 10 && instance.getSeedDataOffset() <= 0; turn++) {
                    runTurn(job);
                }
                Assert.assertEquals(6, instance.getSeedDataOffset());
                finish(job);
                Assert.assertEquals(0, instance.getFlushRetryCount());
            }
            assertViewEquals("base", "");
        });
    }

    @Test
    public void testOneShotViewBlockFaultIsChargedAndRetried() throws Exception {
        // The resume reads the base seqTxn the view's newest block carries, and that read fails once.
        oneRowTurns();
        assertMemoryLeak(fault, () -> {
            createViewOverThreeDays("");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 7);
                restart();
                final LiveViewInstance instance = viewInstance();
                fault.failWalEventOpens(instance.getLiveViewToken().getDirName(), EMFILE, 1);
                runTurn(job);
                Assert.assertEquals(1, fault.getHits());
                Assert.assertEquals(1, instance.getRefreshFaultCount());
                Assert.assertFalse(instance.isSeedResumeAttempted());
                finish(job);
                Assert.assertEquals(0, instance.getFlushRetryCount());
                Assert.assertEquals(0, instance.getCheckpointRebuildAttempts());
            }
            assertViewEquals("base", "");
        });
    }

    @Test
    public void testOneShotViewBlockFaultNamingNoCauseIsChargedAndRetried() throws Exception {
        // The read of the view's newest block fails once with no operating system error, as a torn record reads.
        oneRowTurns();
        assertMemoryLeak(fault, () -> {
            createViewOverThreeDays("");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 7);
                restart();
                final LiveViewInstance instance = viewInstance();
                fault.failWalEventOpens(instance.getLiveViewToken().getDirName(), 0, 1);
                runTurn(job);
                Assert.assertEquals(1, fault.getHits());
                Assert.assertEquals(1, instance.getRefreshFaultCount());
                Assert.assertFalse(instance.isSeedResumeAttempted());
                finish(job);
                Assert.assertEquals(0, instance.getFlushRetryCount());
                Assert.assertEquals(0, instance.getCheckpointRebuildAttempts());
            }
            assertViewEquals("base", "");
        });
    }

    @Test
    public void testOneShotWalkFaultIsChargedAndRetried() throws Exception {
        // The walk of the base commits since the root fails once on a WAL event file.
        oneRowTurns();
        assertMemoryLeak(fault, () -> {
            createViewOverThreeDays("");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 7);
                appendTwoRowsAboveTheBase();
                restart();
                final LiveViewInstance instance = viewInstance();
                fault.failBaseEventOpens(engine.verifyTableName("base").getDirName(), EMFILE, 1);
                runTurn(job);
                Assert.assertEquals(1, fault.getHits());
                Assert.assertEquals(1, instance.getRefreshFaultCount());
                finish(job);
                Assert.assertEquals(0, instance.getFlushRetryCount());
                Assert.assertEquals(0, job.getStatsForTest().get(LiveViewRefreshStats.SEED_RESUME_FALLBACK_COUNT));
            }
            assertViewEquals("base", "");
        });
    }

    @Test
    public void testParquetConversionOfASweptDayUnderAFilter() throws Exception {
        // WHERE x > 3 rejects every row of 2026-01-01, and converting that day to parquet lets the scan skip
        // it. The resume counts the snapshot's rows the way the sweep's cursor yields them.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 2);
        assertMemoryLeak(() -> {
            createViewOverThreeDays(" WHERE x > 3");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 5);
                execute("ALTER TABLE base CONVERT PARTITION TO PARQUET LIST '2026-01-01'");
                drainWalQueue();
                restart();
                finish(job);
                Assert.assertEquals(0, job.getStatsForTest().get(LiveViewRefreshStats.SEED_RESUME_FALLBACK_COUNT));
                assertNoRefreshFaults("lv");
            }
            assertViewEquals("base", " WHERE x > 3");
        });
    }

    @Test
    public void testReplaceRangeAboveTheFrontierIsNotAChange() throws Exception {
        // A REPLACE_RANGE commit with no row removes the tenth row, above the view's newest one: the resume does
        // not rebuild, and the sweep never reads the row.
        oneRowTurns();
        assertMemoryLeak(() -> {
            createViewOverThreeDays("");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 7);
                try (WalWriter walWriter = engine.getWalWriter(engine.verifyTableName("base"))) {
                    walWriter.commitWithParams(
                            ts("2026-01-03T00:00:35.000000Z"),
                            ts("2026-01-03T00:00:45.000000Z"),
                            WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE
                    );
                }
                drainWalQueue();
                restart();
                finish(job);
                Assert.assertEquals(0, job.getStatsForTest().get(LiveViewRefreshStats.SEED_RESUME_FALLBACK_COUNT));
                assertNoRefreshFaults("lv");
            }
            assertViewEquals("base", "");
        });
    }

    @Test
    public void testRestartWithoutABaseChangeResumesAtTheRoot() throws Exception {
        // Nothing changed: the resume finds the root's row where the root counted it, re-reads the sixth and
        // seventh rows without writing them, and rebuilds nothing.
        oneRowTurns();
        assertMemoryLeak(() -> {
            createViewOverThreeDays("");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 7);
                restart();
                final LiveViewInstance instance = viewInstance();
                runTurn(job);
                Assert.assertEquals(6, instance.getSeedDataOffset());
                finish(job);
                Assert.assertEquals(0, instance.getCheckpointRebuildAttempts());
                Assert.assertEquals(0, job.getStatsForTest().get(LiveViewRefreshStats.SEED_RESUME_SHIFTED_COUNT));
                Assert.assertEquals(0, job.getStatsForTest().get(LiveViewRefreshStats.SEED_RESUME_FALLBACK_COUNT));
                assertNoRefreshFaults("lv");
            }
            assertViewEquals("base", "");
        });
    }

    @Test
    public void testRestartWithoutABaseChangeSkipsOnlyTheRowsAtEachTurnsLastFedTimestamp() throws Exception {
        // Every turn re-opens the snapshot at the last row the sweep fed and skips that row, so the turns
        // read one row each to get back to where the turn before them stopped, across the restart too.
        // The first turn after it re-opens at the root's newest timestamp and skips the root's one row
        // there; the seven turns that follow skip the sixth to the twelfth row. A skip of every row the
        // sweep consumed would read 5 + 6 + ... + 12 = 68 rows after the restart.
        oneRowTurns();
        assertMemoryLeak(() -> {
            createViewOverThreeDays("");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 7);
                // Turns two to seven each skipped the row the turn before them fed.
                Assert.assertEquals(6, job.getStatsForTest().get(LiveViewRefreshStats.SEED_TURN_RESUME_COUNT));
                Assert.assertEquals(6, job.getStatsForTest().get(LiveViewRefreshStats.SEED_TURN_SKIPPED_ROWS));
                restart();
                finish(job);
                Assert.assertEquals(6 + 8, job.getStatsForTest().get(LiveViewRefreshStats.SEED_TURN_RESUME_COUNT));
                Assert.assertEquals(6 + 8, job.getStatsForTest().get(LiveViewRefreshStats.SEED_TURN_SKIPPED_ROWS));
                Assert.assertEquals(12, viewInstance().getLvRowsTotal());
                assertNoRefreshFaults("lv");
            }
            assertViewEquals("base", "");
        });
    }

    @Test
    public void testRestartWithoutRootAfterDropStopsTheView() throws Exception {
        // No root survives the restart, so the resume sweeps again from the first row and must re-read every
        // row on disk, three of which the base dropped. The view stops with its rows.
        oneRowTurns();
        assertMemoryLeak(() -> {
            createViewOverThreeDays("");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance before = driveSeedToOffset(job, 7);
                final String rowsBefore = viewRows();
                execute("ALTER TABLE base DROP PARTITION LIST '2026-01-01'");
                drainWalQueue();
                retireSeedCheckpointTimeline(before);
                restart();
                driveRefreshToQuiescence(job);
                Assert.assertTrue(viewInstance().isCheckpointRecoveryBlocked());
                Assert.assertEquals(rowsBefore, viewRows());
            }
        });
    }

    @Test
    public void testRestartWithoutRootResweepsBehindTheRowsOnDisk() throws Exception {
        // No root survives and the base did not change: the resume sweeps again from the first row, writing
        // nothing below the seven rows on disk.
        oneRowTurns();
        assertMemoryLeak(() -> {
            createViewOverThreeDays("");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                retireSeedCheckpointTimeline(driveSeedToOffset(job, 7));
                restart();
                finish(job);
                Assert.assertEquals(0, job.getStatsForTest().get(LiveViewRefreshStats.SEED_RESUME_FALLBACK_COUNT));
                assertNoRefreshFaults("lv");
            }
            assertViewEquals("base", "");
        });
    }

    @Test
    public void testRowAtTheFrontierRebuildsTheView() throws Exception {
        // A row lands at the timestamp of the view's newest row. The walk counts a commit that ties that row as a
        // change, because the row may sit anywhere among the rows at that timestamp, so the resume rebuilds the
        // view from the base.
        assertRestartAfterARowAt("2026-01-03T00:00:10.000000Z", 1);
    }

    @Test
    public void testRowJustAboveTheFrontierIsNotAChange() throws Exception {
        // A row lands one microsecond above the view's newest row: the resume does not rebuild, and the sweep reads
        // the row after the rows the view holds.
        assertRestartAfterARowAt("2026-01-03T00:00:10.000001Z", 0);
    }

    @Test
    public void testTruncateAndRefillAboveTheSweptRows() throws Exception {
        // Two-row turns over one day of twelve rows: a root at the eighth row, and eight rows on disk. The base
        // is truncated and refilled with ten rows on the next day. The view keeps the rows it read, and sweeps
        // the refill on top of the state they left.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 2);
        assertMemoryLeak(() -> {
            final String rows = """
                    ('2026-01-01T00:00:10.000000Z', 'a', 1),
                    ('2026-01-01T00:00:20.000000Z', 'b', 2),
                    ('2026-01-01T00:00:30.000000Z', 'a', 3),
                    ('2026-01-01T00:00:40.000000Z', 'b', 4),
                    ('2026-01-01T00:00:50.000000Z', 'a', 5),
                    ('2026-01-01T00:01:00.000000Z', 'b', 6),
                    ('2026-01-01T00:01:10.000000Z', 'a', 7),
                    ('2026-01-01T00:01:20.000000Z', 'b', 8),
                    ('2026-01-01T00:01:30.000000Z', 'a', 9),
                    ('2026-01-01T00:01:40.000000Z', 'b', 10)""";
            createView(rows, "");
            final String refill = """
                    ('2026-01-02T00:00:10.000000Z', 'a', 21),
                    ('2026-01-02T00:00:20.000000Z', 'b', 22),
                    ('2026-01-02T00:00:30.000000Z', 'a', 23)""";
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 8);
                Assert.assertEquals(8, viewInstance().getSeedCheckpointDataOffset());
                // Turns two to four each skipped the row the turn before them fed last.
                Assert.assertEquals(3, job.getStatsForTest().get(LiveViewRefreshStats.SEED_TURN_RESUME_COUNT));
                Assert.assertEquals(3, job.getStatsForTest().get(LiveViewRefreshStats.SEED_TURN_SKIPPED_ROWS));
                execute("TRUNCATE TABLE base");
                execute("INSERT INTO base VALUES " + refill);
                drainWalQueue();
                restart();
                finish(job);
                // The first turn after the restart re-opens the base at the root's newest timestamp, where the
                // refilled base holds no row to skip, and feeds the first two rows of the refill. The second
                // re-opens at the second of them, skips it and feeds the third.
                Assert.assertEquals(3 + 2, job.getStatsForTest().get(LiveViewRefreshStats.SEED_TURN_RESUME_COUNT));
                Assert.assertEquals(3 + 1, job.getStatsForTest().get(LiveViewRefreshStats.SEED_TURN_SKIPPED_ROWS));
                assertNoRefreshFaults("lv");
            }
            execute("CREATE TABLE expected (ts TIMESTAMP, sym SYMBOL, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO expected SELECT * FROM shadow WHERE x <= 8");
            execute("INSERT INTO expected VALUES " + refill);
            drainWalQueue();
            assertViewEquals("expected", "");
        });
    }

    @Test
    public void testTtlEvictionBelowTheRoot() throws Exception {
        // TTL takes 2026-01-01 the way DROP PARTITION does: a row on 2026-01-04 moves the horizon past it.
        oneRowTurns();
        assertMemoryLeak(() -> {
            createViewOverThreeDays("");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 7);
                execute("ALTER TABLE base SET TTL 2 DAYS");
                drainWalQueue();
                setCurrentMicros(ts("2026-01-05T00:00:00.000000Z"));
                executeOnBaseAndShadow("INSERT INTO %s VALUES ('2026-01-04T00:00:10.000000Z', 'a', 13)");
                drainWalQueue();
                final StringSink count = new StringSink();
                printSql("SELECT count() FROM base", count);
                TestUtils.assertEquals("count\n10\n", count);
                restart();
                finish(job);
                Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.SEED_RESUME_SHIFTED_COUNT));
                assertNoRefreshFaults("lv");
            }
            assertViewEquals("shadow", "");
        });
    }

    @Test
    public void testTwoRestartsUseTheSnapshotTheNewestRowsCameFrom() throws Exception {
        assertTwoRestartsWithoutRootBetween(false);
    }

    @Test
    public void testTwoRestartsWithoutTheViewWalRebuildTheView() throws Exception {
        assertTwoRestartsWithoutRootBetween(true);
    }

    @Test
    public void testUnfilteredSeedRestartAfterTheKeyPartitionDropped() throws Exception {
        assertSeedRestartAfterTheKeyPartitionDropped("", "{n} * 3");
    }

    @Test
    public void testUnfilteredSeedTieGroupKeepsHeadsSkip() throws Exception {
        // An unfiltered view skips the rows it fed at the timestamp by their count, as it did before filtered views
        // counted theirs: 1_000 rows at one timestamp, ten a turn, a restart at the 50th turn. The first turn's root
        // is the only one the tie group lets the sweep seal, so the turns after the restart skip 10, 20, ... 1_000.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 10);
        assertMemoryLeak(() -> {
            createTieBase("TIMESTAMP", "SYMBOL");
            insertTieRows("base", TIE_TS, 1, 1_000, "{n}");
            drainWalQueue();
            createLiveView(TIE_SELECT);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LongList fedRowsPerTurn = new LongList();
                for (int turn = 0; turn < 50; turn++) {
                    runSeedTurn(job, "lv", fedRowsPerTurn);
                }
                Assert.assertEquals(10, viewInstance().getSeedCheckpointDataOffset());
                final LiveViewRefreshStats stats = job.getStatsForTest();
                Assert.assertEquals(49, stats.get(LiveViewRefreshStats.SEED_TURN_RESUME_COUNT));
                Assert.assertEquals(12_250, stats.get(LiveViewRefreshStats.SEED_TURN_SKIPPED_ROWS));
                restart();
                driveSeedTurns(job, "lv", fedRowsPerTurn);
                Assert.assertEquals(49 + 100, stats.get(LiveViewRefreshStats.SEED_TURN_RESUME_COUNT));
                Assert.assertEquals(12_250 + 50_500, stats.get(LiveViewRefreshStats.SEED_TURN_SKIPPED_ROWS));
                Assert.assertEquals(0, stats.get(LiveViewRefreshStats.SEED_TURN_REFILTERED_ROWS));
                Assert.assertEquals(1_000, viewInstance().getLvRowsTotal());
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv");
            }
            assertTieViewEquals(TIE_SELECT);
        });
    }

    @Test
    public void testWalkAcrossTwoWalsAndRolledSegmentsFindsABackdatedRow() throws Exception {
        assertWalkAcrossTwoWalsAndRolledSegments(true);
    }

    @Test
    public void testWalkAcrossTwoWalsAndRolledSegmentsFindsNoChange() throws Exception {
        assertWalkAcrossTwoWalsAndRolledSegments(false);
    }

    @After
    public void unpinClock() {
        setCurrentMicros(-1);
    }

    // Seven rows on disk past a root at the fifth. Two WAL writers of the base commit one row each time, and
    // every WAL segment rolls after two rows, the view's own included, so the commits the resume walks come
    // from two WALs and from more than one segment of each. All but the last land above the view's newest
    // row. The last, from the second writer's rolled segment, lands below it when isBackdated: the walk must
    // read it there and rebuild the view, which the drain after the seed would never correct. Otherwise it
    // lands above too, and the resume rebuilds nothing.
    private void assertWalkAcrossTwoWalsAndRolledSegments(boolean isBackdated) throws Exception {
        oneRowTurns();
        setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 2);
        assertMemoryLeak(() -> {
            createViewOverThreeDays("");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 7);
                final TableToken baseToken = engine.verifyTableName("base");
                final long seedSeqTxn = engine.getTableSequencerAPI().lastTxn(baseToken);
                try (
                        WalWriter first = engine.getWalWriter(baseToken);
                        WalWriter second = engine.getWalWriter(baseToken)
                ) {
                    commitRow(first, "2026-01-04T00:00:10.000000Z", "a", 13);
                    commitRow(second, "2026-01-04T00:00:20.000000Z", "b", 14);
                    commitRow(second, "2026-01-04T00:00:30.000000Z", "a", 15);
                    commitRow(second, "2026-01-04T00:00:40.000000Z", "b", 16);
                    commitRow(first, "2026-01-04T00:00:50.000000Z", "a", 17);
                    commitRow(second, isBackdated ? "2026-01-02T00:00:25.000000Z" : "2026-01-04T00:01:00.000000Z", "b", 18);
                }
                drainWalQueue();
                // The setup's INSERT filled the first WAL's segment 0, so its commits here roll to segment 1.
                Assert.assertEquals("1/1 2/0 2/0 2/1 1/1 2/1", baseCommitSegments(baseToken, seedSeqTxn));
                restart();
                finish(job);
                Assert.assertEquals(isBackdated ? 1 : 0, job.getStatsForTest().get(LiveViewRefreshStats.SEED_RESUME_FALLBACK_COUNT));
                Assert.assertEquals(18, viewInstance().getLvRowsTotal());
                assertNoRefreshFaults("lv");
            }
            assertViewEquals("base", "");
        });
    }

    // Three rows on disk past a root at the first. A row lands on 2026-01-01 above them, in the rows the
    // sweep has not read, and the first restart resumes over it, appending it. No root seals before the
    // second restart, so its resume checks the base from the snapshot the view's newest block was written
    // on, which already holds the row: nothing to rebuild. Without the view's WAL it cannot read that
    // snapshot, checks the base from the root instead, finds the row below the view's newest one, and
    // rebuilds the view from the base, which is right if needless.
    private void assertTwoRestartsWithoutRootBetween(boolean isViewWalRemoved) throws Exception {
        oneRowTurns();
        assertMemoryLeak(() -> {
            createViewOverThreeDays("");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 3);
                Assert.assertEquals(1, viewInstance().getSeedCheckpointDataOffset());
                executeOnBaseAndShadow("INSERT INTO %s VALUES ('2026-01-01T00:00:35.000000Z', 'a', 100)");
                drainWalQueue();
                restart();
                LiveViewInstance instance = viewInstance();
                for (int turn = 0; turn < 10 && instance.getSeedDataOffset() < 4; turn++) {
                    runTurn(job);
                }
                Assert.assertEquals(4, instance.getSeedDataOffset());
                Assert.assertEquals("no root sealed since the restart", 1, instance.getSeedCheckpointDataOffset());
                restart();
                if (isViewWalRemoved) {
                    engine.releaseAllWriters();
                    engine.releaseInactive();
                    removeViewWal(instance.getLiveViewToken());
                }
                finish(job);
                instance = viewInstance();
                Assert.assertEquals(isViewWalRemoved ? 1 : 0, instance.getCheckpointRebuildAttempts());
                Assert.assertEquals(isViewWalRemoved ? 1 : 0, job.getStatsForTest().get(LiveViewRefreshStats.SEED_RESUME_FALLBACK_COUNT));
                assertNoRefreshFaults("lv");
            }
            assertViewEquals("base", "");
        });
    }

    // Seven rows on disk past a root at the fifth row. An image of the view's state and timeline is taken, the
    // base changes below the view's newest row, and a restart rebuilds the view from the base. The image is put
    // back beside the rebuilt table, as a backup that copied them apart leaves them: the view is seeding again,
    // and its root no longer describes its table. The resume discards the root and sweeps again from the first
    // row behind the rows on disk.
    private void assertRootThatDoesNotDescribeTheTableIsDiscarded(TestUtils.LeakProneCode baseChange) throws Exception {
        oneRowTurns();
        assertMemoryLeak(() -> {
            createViewOverThreeDays("");
            final TableToken lvToken = engine.verifyTableName("lv");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToOffset(job, 7);
            }
            stopEngine();
            copyViewDir(lvToken, LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME, "lv_timeline_image");
            copyViewFile(lvToken, LiveViewState.LIVE_VIEW_STATE_FILE_NAME, "lv_state_image");
            reloadEngine();
            baseChange.run();
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                finish(job);
                Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.SEED_RESUME_FALLBACK_COUNT));
            }
            stopEngine();
            restoreViewDir(lvToken, LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME, "lv_timeline_image");
            restoreViewFile(lvToken, LiveViewState.LIVE_VIEW_STATE_FILE_NAME, "lv_state_image");
            reloadEngine();
            engine.notifyWalTxnRepublisher(lvToken);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = viewInstance();
                Assert.assertEquals(LiveViewState.SEED_STATE_SEEDING, instance.getStateReader().getSeedState());
                runTurn(job);
                Assert.assertEquals("the resume swept again from the first row", 1, instance.getSeedDataOffset());
                finish(job);
                Assert.assertEquals(0, job.getStatsForTest().get(LiveViewRefreshStats.SEED_RESUME_FALLBACK_COUNT));
                assertNoRefreshFaults("lv");
            }
            assertViewEquals("base", "");
        });
    }

    // Seven rows on disk past a root at the fifth, the newest at 2026-01-03T00:00:10. A row lands at timestamp and
    // the view restarts: the resume rebuilds the view from the base expectedRebuilds times, and the view equals its
    // SELECT over the base.
    private void assertRestartAfterARowAt(String timestamp, long expectedRebuilds) throws Exception {
        oneRowTurns();
        assertMemoryLeak(() -> {
            createViewOverThreeDays("");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = driveSeedToOffset(job, 7);
                try (TableReader lvReader = engine.getReader(instance.getLiveViewToken())) {
                    Assert.assertEquals(ts("2026-01-03T00:00:10.000000Z"), lvReader.getMaxTimestamp());
                }
                executeOnBaseAndShadow("INSERT INTO %s VALUES ('" + timestamp + "', 'b', 100)");
                drainWalQueue();
                restart();
                finish(job);
                Assert.assertEquals(expectedRebuilds, job.getStatsForTest().get(LiveViewRefreshStats.SEED_RESUME_FALLBACK_COUNT));
                assertNoRefreshFaults("lv");
            }
            assertViewEquals("base", "");
        });
    }

    // The WAL and segment of each base commit above fromSeqTxn, as "walId/segmentId" in commit order.
    private static String baseCommitSegments(TableToken baseToken, long fromSeqTxn) {
        final StringSink sink = new StringSink();
        try (TransactionLogCursor cursor = engine.getTableSequencerAPI().getCursor(baseToken, fromSeqTxn)) {
            while (cursor.hasNext()) {
                if (sink.length() > 0) {
                    sink.put(' ');
                }
                sink.put(cursor.getWalId()).put('/').put(cursor.getSegmentId());
            }
        }
        return sink.toString();
    }

    private static void commitRow(WalWriter walWriter, String timestamp, String sym, long x) {
        final TableWriter.Row row = walWriter.newRow(ts(timestamp));
        row.putSym(1, sym);
        row.putLong(2, x);
        row.append();
        walWriter.commit();
    }

    // turns turns of rows rows each, then the turn that finds no row left and ends the seed.
    private static LongList sameRowsPerTurn(int turns, long rows) {
        final LongList rowsPerTurn = new LongList();
        for (int turn = 0; turn < turns; turn++) {
            rowsPerTurn.add(rows);
        }
        rowsPerTurn.add(0);
        return rowsPerTurn;
    }

    // Two in-order rows on 2026-01-04, above every row of the base, in two commits.
    private void appendTwoRowsAboveTheBase() throws Exception {
        executeOnBaseAndShadow("INSERT INTO %s VALUES ('2026-01-04T00:00:10.000000Z', 'a', 13)");
        executeOnBaseAndShadow("INSERT INTO %s VALUES ('2026-01-04T00:00:20.000000Z', 'b', 14)");
        drainWalQueue();
    }

    // A copy that worked returns zero on Linux and macOS and one on Windows; a failed copy returns a negative.
    private void assertCopied(Path src, Path dst) {
        Assert.assertTrue(
                "could not copy " + src + " to " + dst,
                engine.getConfiguration().getFilesFacade().copy(src.$(), dst.$()) >= 0
        );
    }

    private void assertViewEquals(String source, String where) throws Exception {
        TestUtils.assertSqlCursors(
                engine,
                sqlExecutionContext,
                "(SELECT " + PROJECTION + " FROM " + source + where + ") ORDER BY 1, 2",
                "(lv) ORDER BY 1, 2",
                LOG,
                true
        );
    }

    // Copies the view's directory, or the entry under it named by entry, to an image beside the database root.
    private void copyViewDir(TableToken lvToken, String entry, String imageName) {
        try (Path src = new Path(); Path dst = new Path()) {
            src.of(engine.getConfiguration().getDbRoot()).concat(lvToken);
            if (!entry.isEmpty()) {
                src.concat(entry);
            }
            imagePath(dst, imageName);
            engine.getConfiguration().getFilesFacade().rmdir(dst);
            TestUtils.copyDirectory(src, dst, engine.getConfiguration().getMkDirMode());
        }
    }

    private void copyViewFile(TableToken lvToken, String fileName, String imageName) {
        try (Path src = new Path(); Path dst = new Path()) {
            src.of(engine.getConfiguration().getDbRoot()).concat(lvToken).concat(fileName);
            imagePath(dst, imageName);
            // The images outlive a test, and Windows does not copy over a file that exists.
            engine.getConfiguration().getFilesFacade().removeQuiet(dst.$());
            assertCopied(src, dst);
        }
    }

    private void imagePath(Path path, String imageName) {
        path.of(new File(engine.getConfiguration().getDbRoot()).getParent()).concat(imageName);
    }

    // Moves the day a donor table detached into the base, as the image ATTACH PARTITION takes there. The image
    // goes without the donor's metadata, as a backup's does, which the attach would refuse as another table's.
    private void moveDetachedDayIntoBase(TableToken donorToken, String day) {
        try (Path detached = new Path(); Path attachable = new Path()) {
            detached.of(engine.getConfiguration().getDbRoot()).concat(donorToken).concat(day).put(TableUtils.DETACHED_DIR_MARKER);
            attachable.of(engine.getConfiguration().getDbRoot()).concat(engine.verifyTableName("base")).concat(day)
                    .put(engine.getConfiguration().getAttachPartitionSuffix());
            Assert.assertTrue(Files.rename(detached.$(), attachable.$()) > -1);
            final int len = attachable.size();
            engine.getConfiguration().getFilesFacade().removeQuiet(attachable.concat(TableUtils.META_FILE_NAME).$());
            engine.getConfiguration().getFilesFacade().removeQuiet(attachable.trimTo(len).concat(TableUtils.COLUMN_VERSION_FILE_NAME).$());
        }
    }

    // Reopens what stopEngine closed, as a restart does.
    private void reloadEngine() {
        engine.reloadTableNames();
        engine.getMetadataCache().onStartupAsyncHydrator();
        engine.buildViewGraphs();
    }

    // Puts an image copyViewDir took back in place of the view's directory, or of the entry under it.
    private void restoreViewDir(TableToken lvToken, String entry, String imageName) {
        try (Path src = new Path(); Path dst = new Path()) {
            imagePath(src, imageName);
            dst.of(engine.getConfiguration().getDbRoot()).concat(lvToken);
            if (!entry.isEmpty()) {
                dst.concat(entry);
            }
            Assert.assertTrue(engine.getConfiguration().getFilesFacade().rmdir(dst));
            TestUtils.copyDirectory(src, dst, engine.getConfiguration().getMkDirMode());
        }
    }

    private void restoreViewFile(TableToken lvToken, String fileName, String imageName) {
        try (Path src = new Path(); Path dst = new Path()) {
            imagePath(src, imageName);
            dst.of(engine.getConfiguration().getDbRoot()).concat(lvToken).concat(fileName);
            engine.getConfiguration().getFilesFacade().remove(dst.$());
            assertCopied(src, dst);
        }
    }

    // Closes every table, sequencer and live view the engine holds, as a stop of the server does.
    private void stopEngine() {
        engine.clear();
        engine.closeNameRegistry();
    }

    // 30 rows at one timestamp, then y, then 60 more rows there with y set: -1 where x % 3 = 0, x otherwise. The turns
    // that skip by count are the model's, and each of their skips reads no row of the base scan.
    private void assertFilteredSeedOverAColumnTop(String where, LongPredicate isPassing, int turnRows) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, turnRows);
        assertMemoryLeak(() -> {
            createTieBase("TIMESTAMP", "SYMBOL");
            insertTieRows("base", TIE_TS, 1, 30, "{n}");
            drainWalQueue();
            execute("ALTER TABLE base ADD COLUMN y INT");
            execute("INSERT INTO base (ts, sym, x, tag, y) SELECT '" + TIE_TS + "'::TIMESTAMP, 'a', x + 30, 'tag', "
                    + "CASE WHEN (x + 30) % 3 = 0 THEN -1 ELSE (x + 30)::INT END FROM long_sequence(60)");
            drainWalQueue();
            final LiveViewSeedSweepModel model = seedSweepModel("SELECT ts, x FROM base", x -> true, isPassing, turnRows);
            final String select = "SELECT ts, sym, x, y, sum(x) OVER (PARTITION BY sym ORDER BY ts "
                    + "ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS v FROM base" + where;
            createLiveView(select);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewSeedSkipCost seedSkipCost = LiveViewSeedSkipCost.install(job);
                model.assertTurns(job.getStatsForTest(), driveSeedTurns(job, "lv", new LongList()));
                seedSkipCost.assertSkipsReadNoRow(model.countedSkipCount);
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv");
            }
            assertTieViewEquals(select);
        });
    }

    // 500 rows at one timestamp and 200 at the next, ten rows a turn: only a turn after one that started a
    // timestamp past rows the filter rejected runs the filter again; every other turn skips by count.
    private void assertFilteredSeedSkipsTieGroupWithoutRefilter(String symbolType, String where, LongPredicate isPassing) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 10);
        assertMemoryLeak(() -> {
            createTieBase("TIMESTAMP", symbolType);
            insertTieRows("base", TIE_TS, 1, 500, "{n}");
            insertTieRows("base", "2026-01-01T12:00:01.000000Z", 501, 200, "{n}");
            drainWalQueue();
            final LiveViewSeedSweepModel model = seedSweepModel("SELECT ts, x FROM base", x -> true, isPassing, 10);
            createLiveView(TIE_SELECT + where);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                model.assertTurns(job.getStatsForTest(), driveSeedTurns(job, "lv", new LongList()));
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv");
            }
            assertTieViewEquals(TIE_SELECT + where);
        });
    }

    // Five rows an hour below the tie group's timestamp, which START FROM excludes, then 40 rows at it, three rows a
    // turn, under a test_latched_counter() filter that passes the rows predicate does.
    private void assertFilteredSeedStartsFromTieTimestamp(String predicate, LongPredicate isPassing, boolean isRefiltered) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 3);
        assertMemoryLeak(() -> {
            installSeedFilter("lv", isPassing);
            createTieBase("TIMESTAMP", "SYMBOL");
            insertTieRows("base", "2026-01-01T11:00:00.000000Z", 1, 5, "{n}");
            insertTieRows("base", TIE_TS, 6, 40, "{n}");
            drainWalQueue();
            final LiveViewSeedSweepModel model = seedSweepModel("SELECT ts, x FROM base WHERE ts >= '" + TIE_TS + "'", x -> true, isPassing, 3);
            Assert.assertEquals(isRefiltered, model.refilteredRows > 0);
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM '" + TIE_TS + "' AS " + TIE_SELECT + " WHERE test_latched_counter()");
            final int evaluationsBefore = TestLatchedCounterFunctionFactory.getCount();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LongList fedRowsPerTurn = driveSeedTurns(job, "lv", new LongList());
                Assert.assertEquals("filter runs", model.evaluations, TestLatchedCounterFunctionFactory.getCount() - evaluationsBefore);
                model.assertTurns(job.getStatsForTest(), fedRowsPerTurn);
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv");
            }
            assertTieViewEquals(TIE_SELECT + " WHERE ts >= '" + TIE_TS + "' AND " + predicate);
        });
    }

    // Ten rows a turn. The first turn feeds every row of 2026-01-01 the view passes, five at 11:00 and five at 12:00,
    // and its root holds the five at 12:00. The base drops 2026-01-01 and the view restarts: the resume finds no row
    // at the root's newest timestamp, so the next turn skips none there and reads on from 2026-01-02. The view
    // keeps the dropped rows it read. tieXOfN numbers the rows at 12:00 from 16, of which the view passes five.
    private void assertSeedRestartAfterTheKeyPartitionDropped(String where, String tieXOfN) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 10);
        assertMemoryLeak(() -> {
            createTieBase("TIMESTAMP", "SYMBOL");
            execute("CREATE TABLE shadow (ts TIMESTAMP, sym SYMBOL, x LONG, tag VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final long tieRows = where.isEmpty() ? 5 : 15;
            for (String table : new String[]{"base", "shadow"}) {
                insertTieRows(table, "2026-01-01T11:00:00.000000Z", 1, 5, "{n} * 3");
                insertTieRows(table, TIE_TS, 16, tieRows, tieXOfN);
                insertTieRows(table, "2026-01-02T12:00:00.000000Z", 31, 30, "{n}");
            }
            drainWalQueue();
            createLiveView(TIE_SELECT + where);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                runSeedTurn(job, "lv", new LongList());
                Assert.assertEquals(5 + tieRows, viewInstance().getSeedCheckpointDataOffset());
                execute("ALTER TABLE base DROP PARTITION LIST '2026-01-01'");
                drainWalQueue();
                restart();
                final LiveViewInstance instance = viewInstance();
                final LiveViewRefreshStats stats = job.getStatsForTest();
                runTurn(job);
                Assert.assertEquals(1, stats.get(LiveViewRefreshStats.SEED_RESUME_SHIFTED_COUNT));
                Assert.assertEquals(1, stats.get(LiveViewRefreshStats.SEED_TURN_RESUME_COUNT));
                Assert.assertEquals("the turn found no row to skip", 0, stats.get(LiveViewRefreshStats.SEED_TURN_SKIPPED_ROWS));
                Assert.assertEquals(20, instance.getLvRowsTotal());
                finish(job);
                Assert.assertEquals(0, stats.get(LiveViewRefreshStats.SEED_RESUME_FALLBACK_COUNT));
                assertNoRefreshFaults("lv");
            }
            assertTieViewEquals("SELECT " + PROJECTION + " FROM shadow" + where);
        });
    }

    // 3_000 rows at one timestamp, 100 rows or 1_000 us a turn, under a filter that takes 1 us a row.
    private void assertFilteredSeedTurnsKeepTheirRowBudget(
            LongPredicate isPassing,
            String oracleWhere,
            LongList expectedRowsPerTurn,
            long expectedEvaluations
    ) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 100);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_REFRESH_TURN_MAX_DURATION_MICROS, 1_000);
        assertMemoryLeak(() -> {
            installSeedFilter("lv", isPassing).onEvaluation = count -> currentMicros++;
            createTieBase("TIMESTAMP", "SYMBOL");
            insertTieRows("base", TIE_TS, 1, 3_000, "{n}");
            drainWalQueue();
            createLiveView(TIE_SELECT + " WHERE test_latched_counter()");
            final int evaluationsBefore = TestLatchedCounterFunctionFactory.getCount();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LongList fedRowsPerTurn = driveSeedTurns(job, "lv", new LongList());
                Assert.assertEquals(expectedRowsPerTurn.toString(), fedRowsPerTurn.toString());
                Assert.assertEquals(expectedEvaluations, TestLatchedCounterFunctionFactory.getCount() - evaluationsBefore);
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv");
            }
            assertTieViewEquals(TIE_SELECT + oracleWhere);
        });
    }

    // Seeds the view over the base as it stands under a test_latched_counter() filter that passes the rows whose x
    // isPassing accepts, turnRows rows a turn, and checks every turn's rows, the filter's runs and the sweep's
    // counters against the model, and the view against its SELECT with oracleWhere. The turns that skip by count
    // are the model's, and each of their skips reads no row of the base scan.
    private LiveViewSeedSweepModel assertSeedMatchesModel(LongPredicate isPassing, String oracleWhere, int turnRows) throws Exception {
        installSeedFilter("lv", isPassing);
        final LiveViewSeedSweepModel model = seedSweepModel("SELECT ts, x FROM base", x -> true, isPassing, turnRows);
        createLiveView(TIE_SELECT + " WHERE test_latched_counter()");
        final int evaluationsBefore = TestLatchedCounterFunctionFactory.getCount();
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            final LiveViewSeedSkipCost seedSkipCost = LiveViewSeedSkipCost.install(job);
            final LongList fedRowsPerTurn = driveSeedTurns(job, "lv", new LongList());
            Assert.assertEquals("filter runs", model.evaluations, TestLatchedCounterFunctionFactory.getCount() - evaluationsBefore);
            model.assertTurns(job.getStatsForTest(), fedRowsPerTurn);
            seedSkipCost.assertSkipsReadNoRow(model.countedSkipCount);
            driveRefreshToQuiescence(job);
            assertNoRefreshFaults("lv");
        }
        assertTieViewEquals(TIE_SELECT + oracleWhere);
        return model;
    }

    // The view's rows against oracleSelect's, both sorted by timestamp and x, which the tie-group cases keep unique.
    private void assertTieViewEquals(String oracleSelect) throws Exception {
        TestUtils.assertSqlCursors(
                engine,
                sqlExecutionContext,
                "(" + oracleSelect + ") ORDER BY 1, 3",
                "(lv) ORDER BY 1, 3",
                LOG,
                true
        );
    }

    private void createLiveView(String select) throws Exception {
        execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + select);
    }

    // A base for the tie-group cases, which insertTieRows fills.
    private void createTieBase(String timestampType, String symbolType) throws Exception {
        tieTimestampType = timestampType;
        execute("CREATE TABLE base (ts " + timestampType + ", sym " + symbolType + ", x LONG, tag VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
    }

    // Inserts count rows at ts into table, numbered on from firstN: x is xOfN with {n} standing for the row's number,
    // sym is 'a' where the number divides by three and 'b' or 'c' otherwise, and tag is 'tag_' and its last digit.
    private void insertTieRows(String table, String ts, long firstN, long count, String xOfN) throws Exception {
        final String n = "(x + " + (firstN - 1) + ")";
        execute("INSERT INTO " + table + " SELECT '" + ts + "'::" + tieTimestampType
                + ", CASE " + n + " % 3 WHEN 0 THEN 'a' WHEN 1 THEN 'b' ELSE 'c' END, "
                + xOfN.replace("{n}", n) + ", 'tag_' || (" + n + " % 10) FROM long_sequence(" + count + ")");
    }

    private void createView(String rows, String where) throws Exception {
        execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE TABLE shadow (ts TIMESTAMP, sym SYMBOL, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
        executeOnBaseAndShadow("INSERT INTO %s VALUES " + rows);
        drainWalQueue();
        execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS SELECT " + PROJECTION + " FROM base" + where);
    }

    private void createViewOverThreeDays(String where) throws Exception {
        createView(THREE_DAYS, where);
    }

    private LiveViewInstance driveSeedToOffset(LiveViewRefreshJob job, long offset) {
        final LiveViewInstance instance = viewInstance();
        for (int i = 0; i < 100 && instance.getSeedDataOffset() < offset; i++) {
            Assert.assertEquals(LiveViewState.SEED_STATE_SEEDING, instance.getStateReader().getSeedState());
            runTurn(job);
        }
        Assert.assertEquals(LiveViewState.SEED_STATE_SEEDING, instance.getStateReader().getSeedState());
        Assert.assertEquals(offset, instance.getSeedDataOffset());
        return instance;
    }

    private void executeOnBaseAndShadow(String sqlTemplate) throws Exception {
        execute(String.format(sqlTemplate, "base"));
        execute(String.format(sqlTemplate, "shadow"));
    }

    private void finish(LiveViewRefreshJob job) {
        driveSeedToCompletion(job, "lv");
        driveRefreshToQuiescence(job);
        drainWalQueue();
    }

    private void oneRowTurns() {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 4);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_REFRESH_TURN_MAX_DURATION_MICROS, 0);
    }

    // Removes the WAL directories of the view's own table, as a WAL purge of its applied segments does once
    // no writer holds them.
    private void removeViewWal(TableToken lvToken) {
        final File[] walDirs = new File(engine.getConfiguration().getDbRoot(), lvToken.getDirName())
                .listFiles(f -> f.isDirectory() && f.getName().startsWith(WalUtils.WAL_NAME_BASE));
        Assert.assertNotNull(walDirs);
        Assert.assertTrue(walDirs.length > 0);
        for (File walDir : walDirs) {
            try (Path p = new Path()) {
                Assert.assertTrue(engine.getConfiguration().getFilesFacade().rmdir(p.of(walDir.getAbsolutePath())));
            }
        }
    }

    private void restart() {
        engine.getLiveViewRegistry().clear();
        engine.buildViewGraphs();
    }

    private void runTurn(LiveViewRefreshJob job) {
        advanceClockToNextRefreshPass();
        job.run();
        drainWalQueue();
    }

    private LiveViewInstance viewInstance() {
        final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
        Assert.assertNotNull(instance);
        return instance;
    }

    private String viewRows() throws Exception {
        final StringSink sink = new StringSink();
        printSql("SELECT * FROM lv ORDER BY ts, sym", sink);
        return sink.toString();
    }

    /**
     * Fails, once armed, the next {@code count} opens of a file whose path runs through a table's directory
     * and ends in a file name, reporting the errno armed with it; or runs an action at the next open of a
     * base WAL event file.
     */
    private static final class SeedResumeFault extends TestFilesFacadeImpl {
        private final AtomicInteger hits = new AtomicInteger();
        private final AtomicInteger remaining = new AtomicInteger();
        private volatile Runnable action;
        private volatile String alsoDirName;
        private volatile int alsoErrno;
        private volatile String alsoFileName;
        private volatile String alsoFragment;
        private volatile String dirName;
        private volatile int errno;
        private volatile String fileName;
        private volatile boolean isErrnoPending;
        // A path fragment the failed open's path holds too: a partition name, or the WAL directory prefix.
        private volatile String fragment;
        // Whether a file under the table's WAL may match; a column of a partition must not be one of a WAL segment.
        private volatile boolean isWalAllowed;

        @Override
        public int errno() {
            if (isErrnoPending) {
                isErrnoPending = false;
                return errno;
            }
            return super.errno();
        }

        @Override
        public long openRO(LPSZ name) {
            return isFailed(name) ? -1 : super.openRO(name);
        }

        @Override
        public long openRW(LPSZ name, int opts) {
            return isFailed(name) ? -1 : super.openRW(name, opts);
        }

        // Fails the next open of one more file, once, besides the ones armed already.
        void alsoFail(String dirName, String fragment, String fileName, int errno) {
            this.alsoDirName = dirName;
            this.alsoFragment = fragment;
            this.alsoFileName = fileName;
            this.alsoErrno = errno;
        }

        void disarm() {
            remaining.set(0);
            action = null;
            alsoDirName = null;
        }

        void failBaseEventOpens(String baseDirName, int errno, int count) {
            arm(baseDirName, Files.SEPARATOR + WalUtils.WAL_NAME_BASE, WalUtils.EVENT_FILE_NAME, true, errno, count);
        }

        void failOpens(String dirName, String fragment, String fileName, int errno, int count) {
            arm(dirName, fragment, fileName, fragment == null || !fragment.startsWith("20"), errno, count);
        }

        void failWalEventOpens(String dirName, int errno, int count) {
            failBaseEventOpens(dirName, errno, count);
        }

        int getHits() {
            return hits.get();
        }

        void runAtBaseEventOpen(String baseDirName, Runnable action) {
            this.action = action;
            arm(baseDirName, Files.SEPARATOR + WalUtils.WAL_NAME_BASE, WalUtils.EVENT_FILE_NAME, true, 0, 0);
        }

        private void arm(String dirName, String fragment, String fileName, boolean isWalAllowed, int errno, int count) {
            this.dirName = dirName;
            this.fragment = fragment;
            this.fileName = fileName;
            this.isWalAllowed = isWalAllowed;
            this.errno = errno;
            remaining.set(count);
        }

        private boolean isFailed(LPSZ name) {
            final String alsoDir = alsoDirName;
            if (alsoDir != null
                    && Utf8s.containsAscii(name, Files.SEPARATOR + alsoDir + Files.SEPARATOR)
                    && Utf8s.endsWithAscii(name, Files.SEPARATOR + alsoFileName)
                    && Utf8s.containsAscii(name, alsoFragment)
                    && !Utf8s.containsAscii(name, Files.SEPARATOR + WalUtils.WAL_NAME_BASE)) {
                alsoDirName = null;
                hits.incrementAndGet();
                errno = alsoErrno;
                isErrnoPending = true;
                return true;
            }
            final String dir = dirName;
            if (dir == null
                    || !Utf8s.containsAscii(name, Files.SEPARATOR + dir + Files.SEPARATOR)
                    || !Utf8s.endsWithAscii(name, Files.SEPARATOR + fileName)
                    || (fragment != null && !Utf8s.containsAscii(name, fragment))
                    || (!isWalAllowed && Utf8s.containsAscii(name, Files.SEPARATOR + WalUtils.WAL_NAME_BASE))) {
                return false;
            }
            final Runnable run = action;
            if (run != null) {
                action = null;
                hits.incrementAndGet();
                run.run();
                return false;
            }
            if (remaining.get() <= 0) {
                return false;
            }
            remaining.decrementAndGet();
            hits.incrementAndGet();
            isErrnoPending = true;
            return true;
        }
    }
}
