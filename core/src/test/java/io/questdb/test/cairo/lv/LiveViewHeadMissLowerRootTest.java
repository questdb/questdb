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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.lv.LiveViewCheckpointCaptureLedger;
import io.questdb.cairo.lv.LiveViewCheckpointCompaction;
import io.questdb.cairo.lv.LiveViewCheckpointGenerationPin;
import io.questdb.cairo.lv.LiveViewCheckpointLayout;
import io.questdb.cairo.lv.LiveViewCheckpointMetaStore;
import io.questdb.cairo.lv.LiveViewCheckpointRepairRoute;
import io.questdb.cairo.lv.LiveViewCheckpointRoot;
import io.questdb.cairo.lv.LiveViewCheckpointTimelineReader;
import io.questdb.cairo.lv.LiveViewCheckpointTimelineStoreWriter;
import io.questdb.cairo.lv.LiveViewEvent;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.lv.LiveViewRefreshStats;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.std.Files;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import com.sun.management.ThreadMXBean;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.lang.management.ManagementFactory;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * A late row below every checkpoint of a view whose repair cannot be localized rebuilds the view from its START FROM
 * boundary and retires its timeline. The rebuild keeps two checkpoints: one at the view's newest row, as every repair
 * does, and one just below the late row - the lower root - so that the next commit overlapping this one resumes from
 * there instead of rebuilding the whole history once more.
 * <p>
 * The fixture: ten rows of key 'a', one a minute from 00:00 to 00:09 with {@code x} = 1.0 to 10.0, and a view of
 * {@code stddev} over a three-minute RANGE frame, which no repair can localize. CREATE seeds it and leaves one
 * root at 00:09 with id 0. A late row at 00:05:30 is below it. The six rows below the late row make the lower root
 * stand at 00:05, position 6, and the head at 00:09, position 11. The rebuild's head opens the fresh history with
 * id 0, so the lower root, published after it, has id 1. Every root, position and row count below is counted by hand
 * from the rows of its test, and every view is compared bit for bit with the plain window query over its base.
 */
public class LiveViewHeadMissLowerRootTest extends AbstractLiveViewTest {
    private static final String ANCHORED_DAILY = " WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')";
    private static final long CLOCK_START = 1_767_312_000_000_000L; // 2026-01-02T00:00:00Z
    private static final String DAILY_ORACLE = " OVER (PARTITION BY sym, timestamp_floor('d', ts) ORDER BY ts)";
    private static final String DAY = "2026-01-01T";
    private static final long DAY1_MICROS = 1_767_225_600_000_000L; // 2026-01-01T00:00:00Z
    private static final long DAY_MICROS = 86_400_000_000L;
    // The roots a rebuild of the fixture for the late row 00:05:30 leaves.
    private static final String FIXTURE_ROOTS = """
            2026-01-01T00:05:00.000000Z id=1 position=6
            2026-01-01T00:09:00.000000Z id=0 position=11
            """;
    private static final String HEAD_ONLY_ROOT = "2026-01-01T00:09:00.000000Z id=0 position=11\n";
    private static final String LATE_ROW = row("00:05:30", "a", "0.5");
    // Fits everything the views here do; the tests that breach it fill it.
    private static final long MEMORY_LIMIT = 67_108_864;
    private static final long MINUTE = 60_000_000;
    private static final String NULL_LATE_ROW = row("00:05:30", "a", "NULL");
    private static final int OVERLAP_COMMIT_ROWS = 300;
    private static final int OVERLAP_LATE_ROWS = 150;
    private static final String OVERLAP_RANGE = " OVER (PARTITION BY sym ORDER BY ts RANGE BETWEEN '10' SECOND PRECEDING AND CURRENT ROW)";
    private static final String OVERLAP_ROWS = " OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 20 PRECEDING AND CURRENT ROW)";
    private static final String RANGE_3M = " OVER (PARTITION BY sym ORDER BY ts RANGE BETWEEN '3' MINUTE PRECEDING AND CURRENT ROW)";
    // Where a page of stddev over a ROWS frame holds the index of its ring, in 8-byte words.
    private static final int RING_INDEX_WORD = 3;
    private static final String ROWS_2 = " OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)";
    private static final String STDDEV_QUERY = "SELECT ts, sym, x, stddev(x)" + RANGE_3M + " v FROM base";
    // The shapes testEveryViewKindKeepsTheLowerRoot drives. A localized kind repairs a late row below its roots from
    // the base's rows around it when the view has durable rows and no un-flushed lead; only the RANGE one does so over
    // a lead as well. A bounded kind may read less for a late row above the lower root than a resume from it would.
    private static final ViewKind[] VIEW_KINDS = {
            new ViewKind("anchor daily", "sum(x) OVER w", ANCHORED_DAILY, true, false, false),
            new ViewKind("anchor daily zoned", "sum(x) OVER w", " WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00' 'Europe/Berlin')", true, false, false),
            new ViewKind("anchor daily stddev", "stddev(x) OVER w", ANCHORED_DAILY, true, false, false),
            new ViewKind("range avg", "avg(x) OVER (PARTITION BY sym ORDER BY ts RANGE BETWEEN '1' MINUTE PRECEDING AND CURRENT ROW)", "", true, true, true),
            new ViewKind("range stddev", "stddev(x) OVER (PARTITION BY sym ORDER BY ts RANGE BETWEEN '1' MINUTE PRECEDING AND CURRENT ROW)", "", false, false, false),
            new ViewKind("rows avg", "avg(x) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)", "", false, false, true),
            new ViewKind("rows stddev", "stddev(x) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)", "", false, false, false),
            new ViewKind("anchor expression", "sum(x) OVER w", " WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR EXPRESSION date_trunc('day', ts))", false, false, false),
            new ViewKind("anchor daily + range stddev", "sum(x) OVER w a, stddev(x) OVER (PARTITION BY sym ORDER BY ts RANGE BETWEEN '1' MINUTE PRECEDING AND CURRENT ROW)", ANCHORED_DAILY, false, false, false),
            new ViewKind("anchor daily + range avg", "sum(x) OVER w a, avg(x) OVER (PARTITION BY sym ORDER BY ts RANGE BETWEEN '1' MINUTE PRECEDING AND CURRENT ROW)", ANCHORED_DAILY, true, false, false),
    };

    @After
    public void resetClock() {
        setCurrentMicros(-1);
    }

    @Before
    public void setUpClock() {
        setCurrentMicros(CLOCK_START);
    }

    @Test
    public void testAFixedLateTimestampConverges() throws Exception {
        // Five commits, each with a row of a new key at 00:02:30. The first rebuilds and roots below it, at 00:02, and
        // that root is below the late row of each commit after it.
        withFixture(job -> {
            for (int i = 0; i < 5; i++) {
                commit(job, row("00:02:30", "k" + i, "0." + (i + 1)));
                Assert.assertEquals(1, countHeadMissRepairs(job));
                Assert.assertEquals(i, countResumes(job));
                assertLowerRoots(job, 1, 0);
                assertCheckpointRoots(view(), "2026-01-01T00:02:00.000000Z id=1 position=3\n"
                        + "2026-01-01T00:09:00.000000Z id=0 position=" + (11 + i) + "\n");
                assertView(STDDEV_QUERY);
            }
            assertNoRefreshFaults("v");
        });
    }

    @Test
    public void testAllNullColumn() throws Exception {
        withView(STDDEV_QUERY, tenNullRows(), job -> {
            commit(job, NULL_LATE_ROW);
            assertLowerRoots(job, 1, 0);
            assertCheckpointRoots(view(), FIXTURE_ROOTS);
            assertView(STDDEV_QUERY);
            // 00:05:30, 06, 07, 07:30, 08 and 09 are above the lower root.
            assertResumesFrom(job, 1, 6, row("00:07:30", "a", "NULL"));
            assertView(STDDEV_QUERY);
        });
    }

    @Test
    public void testAnchoredWindowNextToAStatColumn() throws Exception {
        // The late row is the first of its day, so every row below it belongs to the day before: the lower root holds
        // that day's sum and anchor value, which the first row of the next day must reset again after a resume.
        final String columns = "SELECT ts, sym, x, sum(x) OVER w s, stddev(x)" + RANGE_3M + " v FROM base";
        final String oracle = "SELECT ts, sym, x, sum(x)" + DAILY_ORACLE + " s, stddev(x)" + RANGE_3M + " v FROM base";
        final String rows = """
                ('2026-01-01T23:57', 'a', 1.0), ('2026-01-01T23:58', 'a', 2.0), ('2026-01-01T23:59', 'a', 4.0),
                ('2026-01-02T00:01', 'a', 8.0), ('2026-01-02T00:02', 'a', 16.0)""";
        withView(columns + ANCHORED_DAILY, rows, job -> {
            commit(job, "('2026-01-02T00:00:30', 'a', 32.0)");
            assertLowerRoots(job, 1, 0);
            assertCheckpointRoots(view(), """
                    2026-01-01T23:59:00.000000Z id=1 position=3
                    2026-01-02T00:02:00.000000Z id=0 position=6
                    """);
            assertView(oracle);
            // 00:00:15, 00:00:30, 00:01 and 00:02 are above the lower root.
            assertResumesFrom(job, 1, 4, "('2026-01-02T00:00:15', 'a', 64.0)");
            assertView(oracle);
        });
    }

    @Test
    public void testApplyAheadRowLowersTheCut() throws Exception {
        // The base has applied a second late commit, at 00:03:30, when the refresh takes up the first: the rebuild
        // serves both, so the lower root stands below the lower of the two.
        withFixture(job -> {
            execute("INSERT INTO base VALUES " + LATE_ROW);
            execute("INSERT INTO base VALUES " + row("00:03:30", "a", "0.75"));
            driveRefreshToQuiescence(job);
            Assert.assertEquals(1, countHeadMissRepairs(job));
            assertLowerRoots(job, 1, 0);
            assertCheckpointRoots(view(), """
                    2026-01-01T00:03:00.000000Z id=1 position=4
                    2026-01-01T00:09:00.000000Z id=0 position=12
                    """);
            assertView(STDDEV_QUERY);
            assertNoRefreshFaults("v");
        });
    }

    @Test
    public void testCancelledRebuildReleasesTheStagedRoot() throws Exception {
        // The refresh is cancelled on the row a filter callback names: below the cut, above it, and right at it, where
        // the lower root is about to be frozen. The breaker looks every five rows, so each leaves more rows than that.
        final String query = STDDEV_QUERY + " WHERE test_latched_counter()";
        final StringSink rows = new StringSink();
        for (int minute = 0; minute < 40; minute++) {
            rows.put(minute == 0 ? "" : ", ").put(row("00:" + (minute < 10 ? "0" : "") + minute, "a", minute + ".5"));
        }
        final String[] cancelAt = {"2026-01-01T00:02:00.000000Z", null, "2026-01-01T00:25:00.000000Z"};
        for (String at : cancelAt) {
            final FilterCallback filter = new FilterCallback();
            TestLatchedCounterFunctionFactory.reset(filter);
            assertMemoryLeak(() -> {
                createBase("");
                execute("INSERT INTO base VALUES " + rows);
                drainWalQueue();
                createView(query);
                final LiveViewInstance instance = view();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    seed(job);
                    execute("INSERT INTO base VALUES " + row("00:15:30", "a", "0.5"));
                    drainWalQueue();
                    final AtomicInteger freezes = new AtomicInteger();
                    hooks(job).setSimulateHeadMissLowerRootFreezeStart(() -> {
                        freezes.incrementAndGet();
                        if (at == null) {
                            instance.cancelRefresh();
                        }
                    });
                    if (at != null) {
                        filter.on(ts(at), instance::cancelRefresh);
                    }
                    setCurrentMicros(currentMicros + 250_000);
                    // One pass: the cancel flag stands, so each retry would end on the first row it checks it at.
                    job.run();
                    Assert.assertEquals("the breaker must have ended the replay", 1, instance.getRefreshFaultCount());
                    Assert.assertEquals(at != null && ts(at) < ts("2026-01-01T00:15:30.000000Z") ? 0 : 1, freezes.get());
                    assertLowerRoots(job, 0, 0);
                    Assert.assertEquals(0, checkpointTimelineStoreWriter(job).getLeasedRepairScratchCountForTest());
                    // The rebuild had moved nothing durable.
                    assertCheckpointRoots(instance, "2026-01-01T00:39:00.000000Z id=0 position=40\n");
                }
                restartLiveViewsAndRecover();
                assertView(STDDEV_QUERY);
                assertNoRefreshFaults("v");
                dropViewAndBase();
            });
        }
    }

    @Test
    public void testChainLimitCountsTheLowerRoot() throws Exception {
        // A localized repair below the lower root would have to re-version both roots, which is one more than the limit
        // allows. Nothing is below them, so the repair retires the timeline and seals the view's frontier alone.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 1);
        final String query = "SELECT ts, sym, x, avg(x) OVER (PARTITION BY sym ORDER BY ts RANGE BETWEEN '10' MINUTE PRECEDING AND CURRENT ROW) v FROM base";
        withOverlappedLead(query, job -> {
            // Rows 0 to 5 and the late 3:30 and 6.
            commitPinned(job, minuteRows(0, 5));
            commit(job, row("00:03:30", "a", "0.5") + ", " + row("00:06", "a", "7.0"));
            assertLowerRoots(job, 1, 0);
            assertCheckpointRoots(view(), """
                    2026-01-01T00:03:00.000000Z id=1 position=4
                    2026-01-01T00:06:00.000000Z id=0 position=8
                    """);
            commit(job, row("00:02:30", "a", "0.25"));
            Assert.assertEquals(2, countHeadMissRepairs(job));
            Assert.assertEquals(0, countResumes(job));
            assertLowerRoots(job, 1, 0);
            assertCheckpointRoots(view(), "2026-01-01T00:06:00.000000Z id=0 position=9\n");
            assertView(query);
        });
    }

    @Test
    public void testClosedSegmentRepairReversionsTheLowerRoot() throws Exception {
        assertClosedSegmentRepairReversionsTheLowerRoot("sum(x)");
    }

    @Test
    public void testClosedSegmentRepairReversionsTheLowerRootOfRank() throws Exception {
        // rank() keeps a partition map of its own, where sum() folds its state into the window's.
        assertClosedSegmentRepairReversionsTheLowerRoot("rank()");
    }

    @Test
    public void testColdKeyedRepairReversionsTheLowerRoot() throws Exception {
        // A late row below the lower root in the open day, where a keyed repair folds the late key cold from the start of
        // the day and re-versions every root above the row for it.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_KEYED_SCAN_INDEX_OPEN_ROWS, 1);
        final String query = "SELECT ts, sym, x, sum(x) OVER w v FROM base";
        final String oracle = "SELECT ts, sym, x, sum(x)" + DAILY_ORACLE + " v FROM base";
        withOverlappedLead(query + ANCHORED_DAILY, job -> {
            commitPinned(job, minuteRows(0, 2) + ", " + row("00:02", "b", "0.5") + ", " + row("00:04", "a", "5.0"));
            commit(job, row("00:03", "a", "4.0") + ", " + row("00:05", "a", "6.0"));
            assertLowerRoots(job, 1, 0);
            assertCheckpointRoots(view(), """
                    2026-01-01T00:02:00.000000Z id=1 position=4
                    2026-01-01T00:05:00.000000Z id=0 position=7
                    """);

            hooks(job).setForceOpenSegmentKeyedReplay(true);
            final long coldKeyed = job.getStatsForTest().getRouteCount(LiveViewCheckpointRepairRoute.ROUTE_KEYED_COLD_OPEN_SEGMENT);
            commit(job, row("00:01:30", "a", "0.25"));
            Assert.assertEquals(coldKeyed + 1, job.getStatsForTest().getRouteCount(LiveViewCheckpointRepairRoute.ROUTE_KEYED_COLD_OPEN_SEGMENT));
            assertLowerRoots(job, 1, 0);
            assertCheckpointRoots(view(), """
                    2026-01-01T00:02:00.000000Z id=1 position=5
                    2026-01-01T00:05:00.000000Z id=0 position=8
                    """);
            assertView(oracle);

            hooks(job).setForceOpenSegmentKeyedReplay(false);
            // 03, 04, 04:30 and 05 are above the lower root.
            assertResumesFrom(job, 1, 4, row("00:04:30", "a", "0.125"));
            assertView(oracle);
            assertNoRefreshFaults("v");
        });
    }

    @Test
    public void testCompactionKeepsTheKeptRoot() throws Exception {
        // A compaction moves the live pages of the roots it can shrink a segment of into a new one, and leaves the lower
        // root restorable.
        withFixture(job -> {
            commit(job, LATE_ROW);
            assertCheckpointRoots(view(), FIXTURE_ROOTS);
            setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
            for (int i = 0; i < 6; i++) {
                commit(job, row("00:1" + i, "a", i + ".5") + ", " + row("00:1" + i, "b", i + ".75"));
            }
            // Each repair writes the roots above its late row into one segment, whose pages those roots share. The next one,
            // a minute higher, replaces all but the lowest of them and leaves that segment partly dead.
            for (int i = 0; i < 4; i++) {
                commit(job, row("00:1" + i + ":30", "b", "0.25"));
            }
            final String ids = checkpointTimelineIds(view()).toString();
            Assert.assertEquals("[1,0,2,3,4,5,6,7]", ids);
            try (Path dir = checkpointsPath(view())) {
                final LiveViewCheckpointCompaction.Result result = LiveViewCheckpointCompaction.compact(
                        configuration,
                        dir,
                        checkpointTimelineStoreWriter(job),
                        view().getLiveViewToken().getTableId(),
                        0,
                        view().getLifecycleIdentity(),
                        true,
                        null,
                        100,
                        1,
                        64
                );
                Assert.assertTrue(result.isPublished());
            }
            Assert.assertEquals(ids, checkpointTimelineIds(view()).toString());
            // Above the lower root: 05:30, 06 to 09, the twelve rows of 00:10 to 00:15, their four late rows and this one.
            assertResumesFrom(job, 1, 22, row("00:05:45", "a", "0.125"));
            assertView(STDDEV_QUERY);
            assertNoRefreshFaults("v");
        });
    }

    @Test
    public void testCompositePartitionBase() throws Exception {
        // 5,000 rows, one a second. The late rows split the base's only partition into pieces, which the rebuild and
        // the resume read in timestamp order.
        setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 1_024);
        assertMemoryLeak(() -> {
            createBase("");
            execute("INSERT INTO base SELECT ('2026-01-01'::TIMESTAMP::LONG + (x - 1) * 1_000_000)::TIMESTAMP, 'k' || (x % 3), x::DOUBLE / 8 FROM long_sequence(5_000)");
            drainWalQueue();
            createView(STDDEV_QUERY);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                seed(job);
                // 4,001 rows stand from 00:00:00 to 01:06:40.
                commit(job, row("01:06:40.5", "k1", "0.5"));
                assertBaseIsComposite();
                assertLowerRoots(job, 1, 0);
                assertCheckpointRoots(view(), """
                        2026-01-01T01:06:40.000000Z id=1 position=4001
                        2026-01-01T01:23:19.000000Z id=0 position=5001
                        """);
                assertView(STDDEV_QUERY);
                // The first late row, the second and 999 rows from 01:06:41 to 01:23:19 are above the lower root.
                assertResumesFrom(job, 1, 1_001, row("01:10:00.5", "k2", "0.25"));
                assertBaseIsComposite();
                assertView(STDDEV_QUERY);
            }
        });
    }

    @Test
    public void testCorruptHeadFallsBackToTheLowerRoot() throws Exception {
        // The head's state is damaged on disk. The restart makes the head's root anew from the lower root and the base rows
        // above it - over a base that has lost a day as well, where a rebuild would have to give up the view's rows of that
        // day.
        final String query = "SELECT ts, sym, x, stddev(x)" + ROWS_2 + " v FROM base";
        for (boolean isDayLost : new boolean[]{false, true}) {
            assertMemoryLeak(() -> {
                createBase("");
                execute("INSERT INTO base VALUES ('2025-12-31T23:00', 'a', 0.75), " + tenRows());
                drainWalQueue();
                createView(query);
                String rows;
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    seed(job);
                    commit(job, LATE_ROW);
                    assertLowerRoots(job, 1, 0);
                    assertCheckpointRoots(view(), """
                            2026-01-01T00:05:00.000000Z id=1 position=7
                            2026-01-01T00:09:00.000000Z id=0 position=12
                            """);
                    assertView(query);
                    printSql("SELECT * FROM v");
                    rows = sink.toString();
                    if (isDayLost) {
                        execute("ALTER TABLE base DROP PARTITION LIST '2025-12-31'");
                        driveRefreshToQuiescence(job);
                    }
                }
                // Word RING_INDEX_WORD of the state page of 'a' is the index of its ring of two, at 0 or 1.
                overwriteCheckpointStateWord(view(), Long.MAX_VALUE, 0, "a", RING_INDEX_WORD, 2);
                try (LiveViewEventRecorder events = new LiveViewEventRecorder()) {
                    events.start();
                    restartLiveViewsAndRecover();
                    events.assertLogged(LiveViewEvent.CORRUPT_ROOTS_RESTORE_FALLBACK, "predecessorMaxTs=2026-01-01T00:05:00.000000Z");
                    events.assertLogged(LiveViewEvent.CORRUPT_ROOTS_RECONSTRUCTED, "roots=1");
                    events.assertNotLogged(LiveViewEvent.RESTART_REBUILD, LiveViewEvent.REBUILD_REFUSED);
                }
                assertRestoredFromTimeline("v");
                Assert.assertEquals(0, view().getCheckpointRestoreCheckpointId());
                assertQuery("SELECT * FROM v").noLeakCheck().timestamp("ts").expectSize().returns(rows);
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    commit(job, row("00:10", "a", "11.0"));
                }
                printSql("SELECT * FROM (" + query + ") WHERE ts = '2026-01-01T00:10'");
                final String newest = sink.toString();
                assertQuery("SELECT * FROM v WHERE ts = '2026-01-01T00:10'").noLeakCheck().timestamp("ts").sizeMayVary().returns(newest);
                assertNoRefreshFaults("v");
                dropViewAndBase();
            });
        }
    }

    @Test
    public void testCrashAfterTheLowerRootsDataSegment() throws Exception {
        // The process stops once the lower root's data segment has landed and before any generation names it. The restart
        // restores the head and removes the segment.
        assertRestartRestoresTheHeadAlone(job -> job.setCheckpointTimelineTestFailureStage(LiveViewCheckpointTimelineStoreWriter.TEST_FAIL_AFTER_DATA_PUBLISH));
    }

    @Test
    public void testCrashAfterTheLowerRootsMetadata() throws Exception {
        // As above, with the root, the timeline, the segment directory and the retirement queue of the generation that
        // never came on disk as well.
        final JobCode stop = job -> job.setCheckpointTimelineTestFailureStage(LiveViewCheckpointTimelineStoreWriter.TEST_FAIL_AFTER_METADATA_PUBLISH);
        assertRestartRestoresTheHeadAlone(stop);
        // The late row that follows there retires the timeline that came through. Here a row in stream order follows, which
        // publishes the next generation onto it.
        assertMemoryLeak(() -> {
            restartBetweenTheTwoRoots(stop);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // The next cadence root is due five minutes after the head.
                setCurrentMicros(currentMicros + 5 * MINUTE);
                commit(job, row("00:10", "a", "11.0"));
                assertNoRefreshFaults("v");
            }
            // The lower root that never came has used up no id.
            final String roots = """
                    2026-01-01T00:09:00.000000Z id=0 position=11
                    2026-01-01T00:10:00.000000Z id=1 position=12
                    """;
            assertCheckpointRoots(view(), roots);
            Assert.assertEquals("[]", unknownSegments(view()).toString());
            assertCatalogueMatchesDisk(view());
            assertView(STDDEV_QUERY);
            restartLiveViewsAndRecover();
            assertRestoredFromTimeline("v");
            Assert.assertEquals(1, view().getCheckpointRestoreCheckpointId());
            assertCheckpointRoots(view(), roots);
            assertView(STDDEV_QUERY);
            assertNoRefreshFaults("v");
            dropViewAndBase();
        });
    }

    @Test
    public void testCrashAfterTheLowerRootsSuperblock() throws Exception {
        // The process stops once the superblock names the lower root, before the refresh takes note of it: the restart
        // finds both roots, as after a publication that went through.
        assertRestartKeepsBothRoots(LiveViewCheckpointTimelineStoreWriter.TEST_FAIL_AFTER_SUPERBLOCK_PUBLISH);
    }

    @Test
    public void testCutKeepsAWholeTimestampGroup() throws Exception {
        // Three keys tie at 00:05, right below the late row: the lower root holds all three.
        withView(STDDEV_QUERY, tenRows() + ", " + row("00:05", "b", "20.5") + ", " + row("00:05", "c", "30.5"), job -> {
            commit(job, LATE_ROW);
            assertLowerRoots(job, 1, 0);
            assertCheckpointRoots(view(), """
                    2026-01-01T00:05:00.000000Z id=1 position=8
                    2026-01-01T00:09:00.000000Z id=0 position=13
                    """);
            assertView(STDDEV_QUERY);
            // Above the lower root: 05:30 a, 06 a, 06:30 b, 06:30 c, 07 a, 08 a and 09 a. Keys 'b' and 'c' continue
            // the frames the root holds for them.
            assertResumesFrom(job, 1, 7, row("00:06:30", "b", "21.25") + ", " + row("00:06:30", "c", "31.75"));
            assertView(STDDEV_QUERY);
        });
    }

    @Test
    public void testDatabaseCheckpointBetweenTheTwoRoots() throws Exception {
        // CHECKPOINT CREATE arms its freeze between the two publications and waits for the refresh to end, so what it copies
        // holds both roots.
        withFixture(job -> {
            final LiveViewInstance instance = view();
            final AtomicBoolean isFrozen = new AtomicBoolean();
            final AtomicReference<Throwable> agentError = new AtomicReference<>();
            final Thread agent = newCheckpointAgentThread(instance, isFrozen, agentError);
            final AtomicBoolean isFrozenAtThePublication = new AtomicBoolean(true);
            hooks(job).setSimulateHeadMissLowerRootPublicationStart(() -> {
                agent.start();
                awaitFreezeArmed(instance, agent);
                isFrozenAtThePublication.set(isFrozen.get());
            });
            commit(job, LATE_ROW);
            joinWithoutError(agent, agentError);
            Assert.assertFalse("the freeze must wait for the refresh", isFrozenAtThePublication.get());
            Assert.assertTrue(isFrozen.get());
            assertCheckpointRoots(instance, FIXTURE_ROOTS);
            assertCatalogueMatchesDisk(instance);
            instance.endCheckpoint();
            assertResumesFrom(job, 1, 6, row("00:08:30", "a", "0.25"));
            assertView(STDDEV_QUERY);
        });
    }

    @Test
    public void testDedupBase() throws Exception {
        // The late row replaces the base's row at 00:06, so the base keeps ten rows.
        assertMemoryLeak(() -> {
            createBase(" DEDUP UPSERT KEYS(ts, sym)");
            execute("INSERT INTO base VALUES " + tenRows());
            drainWalQueue();
            createView(STDDEV_QUERY);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                seed(job);
                commit(job, row("00:06", "a", "0.5"));
                assertLowerRoots(job, 1, 0);
                assertCheckpointRoots(view(), """
                        2026-01-01T00:05:00.000000Z id=1 position=6
                        2026-01-01T00:09:00.000000Z id=0 position=10
                        """);
                assertView(STDDEV_QUERY);
                // The four rows above the lower root, one of them replaced.
                assertResumesFrom(job, 1, 4, row("00:08", "a", "0.25"));
                assertView(STDDEV_QUERY);
            }
        });
    }

    @Test
    public void testDefaultCadence() throws Exception {
        // The lower root joins no cadence: the next cadence root is due five minutes after the head, as after any
        // rebuild, and every repair root stands above both.
        withFixture(job -> {
            commit(job, LATE_ROW);
            commit(job, row("00:10", "a", "11.0"));
            assertCheckpointRoots(view(), FIXTURE_ROOTS);
            setCurrentMicros(currentMicros + 300_000_000);
            commit(job, row("00:11", "a", "12.0"));
            final String cadenceRoots = FIXTURE_ROOTS + "2026-01-01T00:11:00.000000Z id=2 position=13\n";
            assertCheckpointRoots(view(), cadenceRoots);
            commit(job, row("00:12", "a", "13.0"));
            assertCheckpointRoots(view(), cadenceRoots);
            // 05:30, 06, 07, 08, 08:30, 09, 10, 11 and 12 are above the lower root.
            assertResumesFrom(job, 1, 9, row("00:08:30", "a", "0.25"));
            assertLowerRoots(job, 1, 0);
            assertView(STDDEV_QUERY);
        });
    }

    @Test
    public void testDropWhileTheLowerRootIsStaged() throws Exception {
        assertMemoryLeak(() -> {
            createBase("");
            execute("INSERT INTO base VALUES " + tenRows());
            drainWalQueue();
            createView(STDDEV_QUERY);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                seed(job);
                final LiveViewInstance instance = view();
                final AtomicReference<Throwable> dropError = new AtomicReference<>();
                final AtomicReference<Thread> dropper = new AtomicReference<>();
                // The refresh swallows what its hook throws, so the hook records and the test asserts after the turn.
                final AtomicInteger leasedScratches = new AtomicInteger(-1);
                final AtomicBoolean isDropMarked = new AtomicBoolean();
                hooks(job).setSimulateHeadMissHeadSealStart(() -> {
                    leasedScratches.set(checkpointTimelineStoreWriter(job).getLeasedRepairScratchCountForTest());
                    dropper.set(startThread("lv-dropper", dropError, () -> engine.dropLiveView("v", AllowAllSecurityContext.INSTANCE)));
                    awaitDropped(instance, THREAD_JOIN_MILLIS);
                    isDropMarked.set(true);
                });
                execute("INSERT INTO base VALUES " + LATE_ROW);
                drainWalQueue();
                setCurrentMicros(currentMicros + 250_000);
                drainJob(job);
                Assert.assertEquals("the root must be staged", 1, leasedScratches.get());
                joinWithoutError(dropper.get(), dropError);
                Assert.assertTrue("the DROP must mark the view while the root is staged", isDropMarked.get());
                Assert.assertFalse(engine.getLiveViewRegistry().hasView("v"));
                Assert.assertEquals(0, checkpointTimelineStoreWriter(job).getLeasedRepairScratchCountForTest());
            }
            execute("DROP TABLE base");
            drainWalQueue();
        });
    }

    @Test
    public void testEveryStateShapeResumesFromTheKeptRoot() throws Exception {
        // One function per way a checkpoint images its state, next to a stddev that keeps the rebuild unlocalized.
        // Left out: an anchored window whose only function is last_value. It carries no state, so the window gets no
        // storage plan and the view seals no root at all.
        final String[] functions = {
                // The fused state of the anchored window.
                "row_number() OVER w", "rank() OVER w", "sum(x) OVER w", "count(x) OVER w", "first_value(x) OVER w", "max(x) OVER w", "lag(x, 1) OVER w",
                "sum(d) OVER w",
                // No state of its own.
                "sum(x) OVER w f2, last_value(x) OVER w",
                // Inline in the root's partition entry.
                "lag(x, 1) IGNORE NULLS" + ROWS_2, "lag(x, 1)" + ROWS_2,
                // Rings, their values on data pages.
                "avg(x)" + RANGE_3M, "sum(x)" + RANGE_3M, "ksum(x)" + RANGE_3M, "covar_samp(x, y)" + RANGE_3M, "corr(x, y)" + RANGE_3M, "count(x)" + RANGE_3M,
                "avg(x)" + ROWS_2, "ksum(x)" + ROWS_2, "stddev(x)" + ROWS_2, "corr(x, y)" + ROWS_2,
                // Deques.
                "min(x)" + RANGE_3M, "max(x)" + RANGE_3M, "min(x)" + ROWS_2, "max(x)" + ROWS_2,
                "first_value(x)" + RANGE_3M, "last_value(x)" + RANGE_3M, "first_value(x) IGNORE NULLS" + RANGE_3M, "last_value(x) IGNORE NULLS" + RANGE_3M,
                "first_value(x)" + ROWS_2, "last_value(x)" + ROWS_2,
                // DECIMAL state.
                "sum(d)" + RANGE_3M, "avg(d)" + RANGE_3M, "max(d)" + RANGE_3M, "sum(d)" + ROWS_2,
        };
        assertMemoryLeak(() -> {
            for (String function : functions) {
                assertStateShape("stddev(x)" + RANGE_3M + " s, " + function + " f", function.contains("OVER w"));
            }
            // The keys a checkpoint can hold.
            for (String key : new String[]{"sym", "str", "ip", "l", "i", "dt", "c", "b", "g", "f", "dbl", "sym, l"}) {
                assertStateShape("stddev(x)" + RANGE_3M.replace("PARTITION BY sym", "PARTITION BY " + key) + " s", false);
            }
        });
    }

    @Test
    public void testEveryViewKindKeepsTheLowerRoot() throws Exception {
        // Every kind of view takes the rebuild in some state: with nothing durable, over an un-flushed lead, with a
        // schema change or a removal in its apply-ahead range, and the kinds no repair can localize always. Rows are
        // minutes of 2026-01-02. After each shape one more late row must resume from the lower root, and a restart
        // must restore the head.
        for (ViewKind kind : VIEW_KINDS) {
            // Commits {0, 2} as an un-flushed lead, then {1, 3}.
            assertViewKindKeepsTheLowerRoot(kind, "nothing durable", job -> {
                commitPinned(job, minute(0, "1.0") + ", " + minute(2, "2.0"));
                commit(job, minute(1, "4.0") + ", " + minute(3, "8.0"));
                assertLowerRoots(job, 1, 0);
                Assert.assertEquals(4, view().getO3ReplayScanRows());
                assertCheckpointRoots(view(), """
                        2026-01-02T00:00:00.000000Z id=1 position=1
                        2026-01-02T00:03:00.000000Z id=0 position=4
                        """);
            });
            // Commits {0, 2}, flushed, {4, 6} as an un-flushed lead, then {1, 7}.
            assertViewKindKeepsTheLowerRoot(kind, "lead over durable rows", job -> {
                commit(job, minute(0, "1.0") + ", " + minute(2, "2.0"));
                commitPinned(job, minute(4, "2.5") + ", " + minute(6, "3.5"));
                commit(job, minute(1, "4.0") + ", " + minute(7, "8.0"));
                // The localized repair starts a frame below the late row, at the first row, so it reads all six as well.
                Assert.assertEquals(6, view().getO3ReplayScanRows());
                if (kind.isLocalizedOverALead) {
                    assertLowerRoots(job, 0, 0);
                } else {
                    assertLowerRoots(job, 1, 0);
                    assertCheckpointRoots(view(), """
                            2026-01-02T00:00:00.000000Z id=1 position=1
                            2026-01-02T00:07:00.000000Z id=0 position=6
                            """);
                }
            });
            // Commits a row of 2026-01-01 and {0, 2}, then 1 with the removal of 2026-01-01 applied ahead of it. The
            // view keeps the row the base lost.
            assertViewKindKeepsTheLowerRoot(kind, "DROP PARTITION ahead", job -> {
                commit(job, "('2026-01-01T00:00', 'a', 1.0), " + minute(0, "1.0") + ", " + minute(2, "2.0"));
                execute("CREATE TABLE kept AS (SELECT * FROM v WHERE ts < '2026-01-02')");
                execute("INSERT INTO base VALUES " + minute(1, "4.0"));
                execute("ALTER TABLE base DROP PARTITION LIST '2026-01-01'");
                driveRefreshToQuiescence(job);
                assertLowerRoots(job, 1, 0);
                Assert.assertEquals(3, view().getO3ReplayScanRows());
                assertCheckpointRoots(view(), """
                        2026-01-02T00:00:00.000000Z id=1 position=2
                        2026-01-02T00:02:00.000000Z id=0 position=4
                        """);
            });
            // Commits {0, 2}, then 1 with the removal of a column the view does not read applied ahead of it.
            assertViewKindKeepsTheLowerRoot(kind, "DROP COLUMN ahead", job -> {
                execute("ALTER TABLE base ADD COLUMN z INT");
                commit(job, "('2026-01-02T00:00', 'a', 1.0, 1), ('2026-01-02T00:02', 'a', 2.0, 1)");
                execute("INSERT INTO base VALUES ('2026-01-02T00:01', 'a', 4.0, 1)");
                execute("ALTER TABLE base DROP COLUMN z");
                driveRefreshToQuiescence(job);
                assertLowerRoots(job, 1, 0);
                Assert.assertEquals(3, view().getO3ReplayScanRows());
                assertCheckpointRoots(view(), """
                        2026-01-02T00:00:00.000000Z id=1 position=1
                        2026-01-02T00:02:00.000000Z id=0 position=3
                        """);
            });
            // Commits {0, 2}, flushed, then {1, 3}.
            assertViewKindKeepsTheLowerRoot(kind, "durable, nothing ahead", job -> {
                commit(job, minute(0, "1.0") + ", " + minute(2, "2.0"));
                commit(job, minute(1, "4.0") + ", " + minute(3, "8.0"));
                if (kind.isLocalized) {
                    assertLowerRoots(job, 0, 0);
                } else {
                    assertLowerRoots(job, 1, 0);
                    // avg over ROWS looks for the frame's bounds first: the late row and the two above it, then one below.
                    Assert.assertEquals(kind.isBounded ? 4 + 4 : 4, view().getO3ReplayScanRows());
                    assertCheckpointRoots(view(), """
                            2026-01-02T00:00:00.000000Z id=1 position=1
                            2026-01-02T00:03:00.000000Z id=0 position=4
                            """);
                }
            });
        }
    }

    @Test
    public void testFailedFreezeKeepsTodaysRebuild() throws Exception {
        withFixture(job -> {
            hooks(job).setSimulateHeadMissLowerRootFreezeStart(() -> {
                throw CairoException.critical(0).put("simulated lower root freeze fault");
            });
            try (LiveViewEventRecorder events = new LiveViewEventRecorder()) {
                events.start();
                commit(job, LATE_ROW);
                events.assertLogged(LiveViewEvent.O3_HEAD_MISS_LOWER_ROOT_DROPPED, "simulated lower root freeze fault");
                events.assertOnlyOnce(LiveViewEvent.O3_HEAD_MISS_LOWER_ROOT_DROPPED);
            }
            assertHeadStandsAlone(job, 1);
            assertNextLateRowGetsItsLowerRoot(job);
        });
    }

    @Test
    public void testFailedHeadSealPublishesNoLowerRoot() throws Exception {
        // Without the head no generation holds the rows between the two roots, so the lower root goes with it. That is
        // the head's failure, not a dropped lower root.
        withFixture(job -> {
            hooks(job).setSimulateHeadMissHeadSealStart(() ->
                    job.setCheckpointTimelineTestFailureStage(LiveViewCheckpointTimelineStoreWriter.TEST_FAIL_AFTER_METADATA_PUBLISH));
            commit(job, LATE_ROW);
            job.setCheckpointTimelineTestFailureStage(0);
            Assert.assertEquals(1, view().getCheckpointSealFailures());
            assertLowerRoots(job, 0, 0);
            Assert.assertEquals(0, checkpointTimelineStoreWriter(job).getLeasedRepairScratchCountForTest());
            assertView(STDDEV_QUERY);
            assertNextLateRowGetsItsLowerRoot(job);
        });
    }

    @Test
    public void testFailedPublicationKeepsTheSealedHead() throws Exception {
        // Before the superblock names the lower root, a failure leaves the head alone, and the next late row rebuilds.
        for (int stage : new int[]{
                LiveViewCheckpointTimelineStoreWriter.TEST_FAIL_AFTER_DATA_PUBLISH,
                LiveViewCheckpointTimelineStoreWriter.TEST_FAIL_AFTER_METADATA_PUBLISH
        }) {
            withFixture(job -> {
                hooks(job).setSimulateHeadMissLowerRootPublicationStart(() -> job.setCheckpointTimelineTestFailureStage(stage));
                commit(job, LATE_ROW);
                job.setCheckpointTimelineTestFailureStage(0);
                assertHeadStandsAlone(job, 1);
                assertNextLateRowGetsItsLowerRoot(job);
            });
        }
        // Once the superblock has committed, both roots stand, whatever fails after it.
        withFixture(job -> {
            hooks(job).setSimulateHeadMissLowerRootPublicationStart(() ->
                    job.setCheckpointTimelineTestFailureStage(LiveViewCheckpointTimelineStoreWriter.TEST_FAIL_AFTER_SUPERBLOCK_PUBLISH));
            commit(job, LATE_ROW);
            job.setCheckpointTimelineTestFailureStage(0);
            assertLowerRoots(job, 0, 1);
            Assert.assertEquals(0, view().getSealFailureStreak());
            assertCheckpointRoots(view(), FIXTURE_ROOTS);
            assertCatalogueMatchesDisk(view());
            assertView(STDDEV_QUERY);
            // 05:30, 06, 07, 08, 08:30 and 09 are above the lower root.
            assertResumesFrom(job, 1, 6, row("00:08:30", "a", "0.25"));
            assertView(STDDEV_QUERY);
            assertNoRefreshFaults("v");
        });
    }

    @Test
    public void testFailedPublicationOfItsFilesKeepsTheSealedHead() throws Exception {
        // The file operations a publication runs, each failing in turn. It creates no directory: the head's own
        // publication, which froze the same functions, has made every one it needs.
        for (String operation : new String[]{"allocate", "openRW", "rename"}) {
            final FaultFacade ff = new FaultFacade();
            assertMemoryLeak(ff, () -> withOpenView(STDDEV_QUERY, tenRows(), job -> {
                hooks(job).setSimulateHeadMissLowerRootPublicationStart(() -> ff.failingOperation = operation);
                commit(job, LATE_ROW);
                Assert.assertNull("the publication must have met the failing " + operation, ff.failingOperation);
                assertHeadStandsAlone(job, 1);
                assertNextLateRowGetsItsLowerRoot(job);
            }));
        }
    }

    @Test
    public void testFilteredView() throws Exception {
        // The filter drops the rows at 00:04 and 00:05, right below the late row: the lower root stands at the last
        // row the view holds, and a late row between the two resumes from it.
        final String query = STDDEV_QUERY + " WHERE x > 0";
        final String rows = tenRows().replace(row("00:04", "a", "5.0"), row("00:04", "a", "-5.0"))
                .replace(row("00:05", "a", "6.0"), row("00:05", "a", "-6.0"));
        withView(query, rows, job -> {
            commit(job, LATE_ROW);
            assertLowerRoots(job, 1, 0);
            assertCheckpointRoots(view(), """
                    2026-01-01T00:03:00.000000Z id=1 position=4
                    2026-01-01T00:09:00.000000Z id=0 position=9
                    """);
            assertView(query);
            // The base rows above the lower root, the two the filter drops included: 04, 04:30, 05, 05:30, 06, 07, 08, 09.
            assertResumesFrom(job, 1, 8, row("00:04:30", "a", "0.25"));
            assertView(query);
        });
    }

    @Test
    public void testGrownHeadGroupReplacesOnlyTheHead() throws Exception {
        // A row tying the head's timestamp arrives in stream order, so the head's group has grown past its root. The
        // next seal replaces the head and leaves the lower root.
        withFixture(job -> {
            commit(job, LATE_ROW);
            assertCheckpointRoots(view(), FIXTURE_ROOTS);
            setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
            commit(job, row("00:09", "b", "0.25") + ", " + row("00:10", "a", "11.0"));
            assertCheckpointRoots(view(), """
                    2026-01-01T00:05:00.000000Z id=1 position=6
                    2026-01-01T00:10:00.000000Z id=2 position=13
                    """);
            assertView(STDDEV_QUERY);
            // 05:30, 06, 07, 08, 08:30, 09 a, 09 b and 10 are above the lower root.
            assertResumesFrom(job, 1, 8, row("00:08:30", "a", "0.125"));
            assertView(STDDEV_QUERY);
        });
    }

    @Test
    public void testKeptRootCarriesNullAndSpecialValues() throws Exception {
        // One key per special value. Its newest rows below the late row are the value at 00:04 and 2.5 at 00:05, so
        // the value sits in the ring the lower root images, and a commit that resumes from the root slides it out.
        final String[] values = {"NULL", "0.0", "-0.0", "1e308", "4.9e-324", "'Infinity'::DOUBLE", "'-Infinity'::DOUBLE"};
        final String query = "SELECT ts, sym, x, stddev(x)" + RANGE_3M + " v, avg(x)" + RANGE_3M + " m, ksum(x)" + RANGE_3M + " k, max(x)" + RANGE_3M + " h FROM base";
        final StringSink rows = new StringSink();
        final StringSink lateRows = new StringSink();
        for (int i = 0; i < values.length; i++) {
            rows.put(i == 0 ? "" : ", ")
                    .put(row("00:01", "k" + i, "1.5")).put(", ")
                    .put(row("00:04", "k" + i, values[i])).put(", ")
                    .put(row("00:05", "k" + i, "2.5")).put(", ")
                    .put(row("00:07:15", "k" + i, "3.5"));
            lateRows.put(i == 0 ? "" : ", ").put(row("00:06:30", "k" + i, "4.5"));
        }
        withView(query, rows.toString(), job -> {
            commit(job, row("00:06", "a", "9.0"));
            assertLowerRoots(job, 1, 0);
            assertCheckpointRoots(view(), """
                    2026-01-01T00:05:00.000000Z id=1 position=21
                    2026-01-01T00:07:15.000000Z id=0 position=29
                    """);
            assertView(query);
            // The row of 'a', seven late rows and the seven rows at 00:07:15 are above the lower root.
            assertResumesFrom(job, 1, 15, lateRows.toString());
            assertView(query);
            assertNoRefreshFaults("v");
        });
    }

    @Test
    public void testKeptTimelineStagesNothing() throws Exception {
        // The first rebuild cannot unlink _timeline, so its retire stays pending and no root is sealed: the view
        // refuses the generation the file still names. The second rebuild starts with that retire pending, when its
        // head could be refused as well, and keeps no lower root even though its own commit ends the wait.
        final FaultFacade ff = new FaultFacade();
        assertMemoryLeak(ff, () -> withOpenView(STDDEV_QUERY, tenRows(), job -> {
            ff.isTimelineLocked = true;
            commit(job, LATE_ROW);
            Assert.assertTrue(view().isCheckpointTimelineRetirePending());
            assertLowerRoots(job, 0, 0);
            assertView(STDDEV_QUERY);

            ff.isTimelineLocked = false;
            final AtomicInteger freezes = new AtomicInteger();
            hooks(job).setSimulateHeadMissLowerRootFreezeStart(freezes::incrementAndGet);
            commit(job, row("00:07:30", "a", "0.75"));
            Assert.assertEquals(0, freezes.get());
            Assert.assertFalse(view().isCheckpointTimelineRetirePending());
            assertLowerRoots(job, 0, 0);
            assertCheckpointRoots(view(), "2026-01-01T00:09:00.000000Z id=0 position=12\n");
            assertView(STDDEV_QUERY);

            commit(job, row("00:06:30", "a", "0.25"));
            assertLowerRoots(job, 1, 0);
            // 00 to 05, 05:30 and 06 are below the late row.
            assertCheckpointRoots(view(), """
                    2026-01-01T00:06:00.000000Z id=1 position=8
                    2026-01-01T00:09:00.000000Z id=0 position=13
                    """);
            assertView(STDDEV_QUERY);
            assertNoRefreshFaults("v");
        }));
    }

    @Test
    public void testKeyedResumeFromTheLowerRoot() throws Exception {
        // A keyed resume restores the late key alone from the lower root. The root holds 'a' and not 'b', whose first
        // row lies above it.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_KEYED_SCAN_INDEX_OPEN_ROWS, 1);
        final String query = "SELECT ts, sym, x, sum(x) OVER w v FROM base";
        final String oracle = "SELECT ts, sym, x, sum(x)" + DAILY_ORACLE + " v FROM base";
        for (String key : new String[]{"a", "b"}) {
            withOverlappedLead(query + ANCHORED_DAILY, job -> {
                commitPinned(job, row("00:00", "a", "1.0") + ", " + row("00:02", "a", "2.0"));
                commit(job, row("00:01", "a", "4.0") + ", " + row("00:03", "a", "8.0") + ", " + row("00:03", "b", "16.0"));
                assertLowerRoots(job, 1, 0);
                assertCheckpointRoots(view(), """
                        2026-01-01T00:00:00.000000Z id=1 position=1
                        2026-01-01T00:03:00.000000Z id=0 position=5
                        """);

                hooks(job).setForceOpenSegmentKeyedReplay(true);
                try (LiveViewEventRecorder events = new LiveViewEventRecorder()) {
                    events.start();
                    commit(job, row("00:02:30", key, "0.5"));
                    events.assertLogged(LiveViewEvent.O3_RESUME_REPLAY_COMPLETED, ", anchorCheckpointId=1, ");
                }
                Assert.assertEquals(1, job.getStatsForTest().getRouteCount(LiveViewCheckpointRepairRoute.ROUTE_KEYED_RESUME_FROM_ANCHOR));
                assertLowerRoots(job, 1, 0);
                assertCheckpointRoots(view(), """
                        2026-01-01T00:00:00.000000Z id=1 position=1
                        2026-01-01T00:03:00.000000Z id=0 position=6
                        """);
                assertView(oracle);
                assertNoRefreshFaults("v");
            });
        }
    }

    @Test
    public void testLateRowAfterAddColumn() throws Exception {
        withFixture(job -> {
            commit(job, LATE_ROW);
            execute("ALTER TABLE base ADD COLUMN y INT");
            driveRefreshToQuiescence(job);
            assertResumesFrom(job, 1, 6, "('2026-01-01T00:08:30', 'a', 0.25, 1)");
            assertLowerRoots(job, 1, 0);
            assertView(STDDEV_QUERY);
        });
    }

    @Test
    public void testLateRowAfterRename() throws Exception {
        // RENAME of the base invalidates the view, which keeps its rows and takes no late row any more.
        withFixture(job -> {
            commit(job, LATE_ROW);
            printSql("SELECT * FROM v");
            final String rows = sink.toString();
            execute("RENAME TABLE base TO base2");
            drainWalQueue();
            Assert.assertTrue(view().isInvalid());
            execute("INSERT INTO base2 VALUES " + row("00:08:30", "a", "0.25"));
            driveRefreshToQuiescence(job);
            assertLowerRoots(job, 1, 0);
            Assert.assertEquals(0, countResumes(job));
            assertQuery("SELECT * FROM v").noLeakCheck().timestamp("ts").expectSize().returns(rows);
            execute("RENAME TABLE base2 TO base");
            drainWalQueue();
        });
    }

    @Test
    public void testLateRowAtTheEpoch() throws Exception {
        // A base table rejects timestamps below 0, so 0 is the lowest a root can stand at.
        final String rows = "(0::TIMESTAMP, 'a', 1.0), (120_000_000::TIMESTAMP, 'a', 2.0)";
        assertMemoryLeak(() -> {
            withOpenView(STDDEV_QUERY, rows, job -> {
                commit(job, "(1::TIMESTAMP, 'a', 4.0)");
                assertLowerRoots(job, 1, 0);
                assertCheckpointRoots(view(), """
                        1970-01-01T00:00:00.000000Z id=1 position=1
                        1970-01-01T00:02:00.000000Z id=0 position=3
                        """);
                assertView(STDDEV_QUERY);
            });
            // Nothing is below a late row at 0.
            withOpenView(STDDEV_QUERY, rows, job -> {
                commit(job, "(0::TIMESTAMP, 'b', 4.0)");
                assertLowerRoots(job, 0, 0);
                assertCheckpointRoots(view(), "1970-01-01T00:02:00.000000Z id=0 position=3\n");
                assertView(STDDEV_QUERY);
            });
        });
    }

    @Test
    public void testLateRowAtTheKeptRootRebuildsOnceMore() throws Exception {
        // The lower root holds no row a late row at its own timestamp could precede or tie, so such a row rebuilds,
        // and the new lower root stands below it.
        withFixture(job -> {
            commit(job, LATE_ROW);
            assertCheckpointRoots(view(), FIXTURE_ROOTS);
            commit(job, row("00:05", "b", "7.5"));
            Assert.assertEquals(2, countHeadMissRepairs(job));
            Assert.assertEquals(0, countResumes(job));
            assertLowerRoots(job, 2, 0);
            assertCheckpointRoots(view(), """
                    2026-01-01T00:04:00.000000Z id=1 position=5
                    2026-01-01T00:09:00.000000Z id=0 position=12
                    """);
            assertView(STDDEV_QUERY);
            // 05 a, 05 b, 05:10, 05:30, 06, 07, 08 and 09 are above 00:04.
            assertResumesFrom(job, 1, 8, row("00:05:10", "b", "7.25"));
            assertView(STDDEV_QUERY);
            assertNoRefreshFaults("v");
        });
    }

    @Test
    public void testLateRowBelowEveryRowKeepsOneRoot() throws Exception {
        withFixture(job -> {
            commit(job, "('2025-12-31T23:59', 'a', 0.5)");
            Assert.assertEquals(1, countHeadMissRepairs(job));
            assertLowerRoots(job, 0, 0);
            Assert.assertEquals(1, publishedCheckpointGeneration(view()));
            assertCheckpointRoots(view(), HEAD_ONLY_ROOT);
            assertView(STDDEV_QUERY);
        });
    }

    @Test
    public void testLateRowOnAKeptTimestampRootsBelowIt() throws Exception {
        // The late row ties a row at 00:05: a root at 00:05 would hold half of that group, so the lower root stands at
        // 00:04.
        withFixture(job -> {
            commit(job, row("00:05", "b", "0.5"));
            assertLowerRoots(job, 1, 0);
            assertCheckpointRoots(view(), """
                    2026-01-01T00:04:00.000000Z id=1 position=5
                    2026-01-01T00:09:00.000000Z id=0 position=11
                    """);
            assertView(STDDEV_QUERY);
        });
    }

    @Test
    public void testLateRowOnTheFirstTimestampKeepsOneRoot() throws Exception {
        withFixture(job -> {
            commit(job, row("00:00", "b", "0.5"));
            Assert.assertEquals(1, countHeadMissRepairs(job));
            assertLowerRoots(job, 0, 0);
            Assert.assertEquals(1, publishedCheckpointGeneration(view()));
            assertCheckpointRoots(view(), HEAD_ONLY_ROOT);
            assertView(STDDEV_QUERY);
        });
    }

    @Test
    public void testLateRowsOverABaseThatLostItsRowsMatchACadenceRoot() throws Exception {
        // After TRUNCATE or DROP PARTITION of the base the view keeps its rows, and a late row above the lower root
        // resumes from a state the base can no longer give. The lower root must serve it as a root sealed in stream
        // order at the same timestamp does: a twin view over a twin base, which gets its root at 00:05 by refreshing
        // the first six rows alone, meets the same statements and must end with the same rows.
        for (String loss : new String[]{"TRUNCATE TABLE %s", "ALTER TABLE %s DROP PARTITION LIST '2026-01-01'"}) {
            assertMemoryLeak(() -> {
                createBase("");
                execute("INSERT INTO base VALUES " + tenRows());
                execute("CREATE TABLE twin (ts TIMESTAMP, sym SYMBOL, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
                drainWalQueue();
                execute("INSERT INTO twin SELECT * FROM base LIMIT 6");
                drainWalQueue();
                createView(STDDEV_QUERY);
                execute("CREATE LIVE VIEW w FLUSH EVERY 100ms START FROM BEGINNING AS " + STDDEV_QUERY.replace("FROM base", "FROM twin"));
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    driveSeedToCompletion(job, "w");
                    seed(job);
                    commit(job, LATE_ROW);
                    assertCheckpointRoots(view(), FIXTURE_ROOTS);
                    execute("INSERT INTO twin SELECT * FROM base WHERE ts > '2026-01-01T00:05:00.000000Z'");
                    driveRefreshToQuiescence(job);
                    final LiveViewInstance twin = engine.getLiveViewRegistry().getViewInstance("w");
                    assertCheckpointRoots(twin, "2026-01-01T00:05:00.000000Z id=0 position=6\n");

                    for (String statement : new String[]{
                            loss,
                            "INSERT INTO %s VALUES " + row("00:08:30", "a", "0.25"),
                            "INSERT INTO %s VALUES " + row("00:10", "a", "11.0") + ", " + row("00:07:30", "a", "0.75"),
                            "INSERT INTO %s VALUES " + row("00:11", "a", "12.0")
                    }) {
                        execute(statement.formatted("base"));
                        execute(statement.formatted("twin"));
                        driveRefreshToQuiescence(job);
                        assertViewPrintsLikePlain("SELECT * FROM v ORDER BY ts, sym", "SELECT * FROM w ORDER BY ts, sym", "ts");
                    }
                    assertNoRefreshFaults("v");
                    assertNoRefreshFaults("w");
                }
                execute("DROP LIVE VIEW w");
                execute("DROP TABLE twin");
                dropViewAndBase();
            });
        }
    }

    @Test
    public void testLeadInMemory() throws Exception {
        // The rows at 00:10 and 00:11 are an un-flushed lead when the late row arrives. The rebuild drops the lead and
        // writes its rows from the base, so the positions count each of them once.
        withFixture(job -> {
            commitPinned(job, row("00:10", "a", "11.0") + ", " + row("00:11", "a", "12.0"));
            commit(job, LATE_ROW);
            assertLowerRoots(job, 1, 0);
            assertCheckpointRoots(view(), """
                    2026-01-01T00:05:00.000000Z id=1 position=6
                    2026-01-01T00:11:00.000000Z id=0 position=13
                    """);
            assertView(STDDEV_QUERY);
            assertNoRefreshFaults("v");
        });
    }

    @Test
    public void testLimitTooSmallForTheLowerRootKeepsTheView() throws Exception {
        // The limit is spent down to less than one page of the staged images, so the freeze itself breaches it.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_REFRESH_MEMORY_LIMIT_BYTES, MEMORY_LIMIT);
        withFixture(job -> {
            final MemoryTracker tracker = view().getMemoryTracker();
            final long[] ballast = new long[2];
            // A ballast over the limit would drop the root with the same message, before any freeze.
            final AtomicBoolean isLimitSpent = new AtomicBoolean();
            hooks(job).setSimulateHeadMissLowerRootFreezeStart(() -> {
                ballast[1] = tracker.getLimit() - tracker.getUsed() - 1_024;
                ballast[0] = Unsafe.malloc(ballast[1], MemoryTag.NATIVE_DEFAULT, tracker);
                isLimitSpent.set(ballast[0] != 0);
            });
            hooks(job).setSimulateHeadMissHeadSealStart(() -> ballast[0] = Unsafe.free(ballast[0], ballast[1], MemoryTag.NATIVE_DEFAULT, tracker));
            try (LiveViewEventRecorder events = new LiveViewEventRecorder()) {
                events.start();
                commit(job, LATE_ROW);
                events.assertLogged(LiveViewEvent.O3_HEAD_MISS_LOWER_ROOT_DROPPED, "query memory limit exceeded [workload=LIVE_VIEW_REFRESH");
            }
            Assert.assertTrue("the ballast must fit, for the freeze to breach the limit", isLimitSpent.get());
            Assert.assertEquals(0, ballast[0]);
            assertHeadStandsAlone(job, 1);
            assertNextLateRowGetsItsLowerRoot(job);
        });
    }

    @Test
    public void testLocalizedRepairAndInOrderCommitStageNothing() throws Exception {
        // The localized repair keeps what it does not reach, with a splice that takes the roots above along and, at a
        // limit of no root to take along, with a truncate.
        final String query = "SELECT ts, sym, x, avg(x)" + RANGE_3M + " v FROM base";
        for (int maxChainedBoundaries : new int[]{configuration.getLiveViewCheckpointRepairMaxChainedBoundaries(), 0}) {
            setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, maxChainedBoundaries);
            withView(query, tenRows(), job -> {
                final AtomicInteger freezes = new AtomicInteger();
                hooks(job).setSimulateHeadMissLowerRootFreezeStart(freezes::incrementAndGet);
                commit(job, LATE_ROW);
                Assert.assertEquals(1, countHeadMissRepairs(job));
                commit(job, row("00:10", "a", "11.0"));
                commit(job, row("00:08:30", "a", "0.25"));
                assertView(query);
                assertLowerRoots(job, 0, 0);
                Assert.assertEquals(0, freezes.get());
                assertNoRefreshFaults("v");
            });
        }
    }

    @Test
    public void testLocalizedRepairBeatsTheLowerRoot() throws Exception {
        // One row a second from 00:00:00 to 00:06:40. The lower root stands at 10 s, 341 rows below a late row at 350.5 s,
        // whose one-minute frame starts at 290.5 s. The localized repair reads the 111 rows from 291 s to 401 s and the late
        // row; a resume would read 393.
        final String query = "SELECT ts, sym, x, avg(x) OVER (PARTITION BY sym ORDER BY ts RANGE BETWEEN '1' MINUTE PRECEDING AND CURRENT ROW) v FROM base";
        withOverlappedLead(query, job -> {
            commitPinned(job, secondRows(400));
            commit(job, row("00:00:10.5", "a", "0.5") + ", " + row("00:06:41", "a", "0.75"));
            assertLowerRoots(job, 1, 0);
            assertCheckpointRoots(view(), """
                    2026-01-01T00:00:10.000000Z id=1 position=11
                    2026-01-01T00:06:41.000000Z id=0 position=403
                    """);
            final long scanned = view().getO3ReplayScanRows();
            commit(job, row("00:05:50.5", "a", "0.25"));
            Assert.assertEquals(2, countHeadMissRepairs(job));
            Assert.assertEquals(0, countResumes(job));
            assertLowerRoots(job, 1, 0);
            Assert.assertEquals(112, view().getO3ReplayScanRows() - scanned);
            assertView(query);
        });
    }

    @Test
    public void testLowerRootAllocatesNothingPerReplayedRow() throws Exception {
        // The staged root costs the rebuild two field writes a row and one freeze: a history ten times as long must
        // not allocate more on the Java heap through the rebuild's replay.
        final long small = measureRebuildAllocation(2_000);
        final long large = measureRebuildAllocation(20_000);
        Assert.assertTrue(
                "a rebuild of 20,000 rows allocated " + large + " bytes, one of 2,000 rows " + small,
                large - small < 18_000 / 4
        );
    }

    @Test
    public void testLowerRootBeatsTheLocalizedRepair() throws Exception {
        // The open day holds 300 rows below the lower root at 299 s. A repair from the day's start would read them all; the
        // resume reads 299.5, 300, 300.5 and 301 s.
        final String query = "SELECT ts, sym, x, sum(x) OVER w v FROM base";
        final String oracle = "SELECT ts, sym, x, sum(x)" + DAILY_ORACLE + " v FROM base";
        withOverlappedLead(query + ANCHORED_DAILY, job -> {
            commitPinned(job, secondRows(300));
            commit(job, row("00:04:59.5", "a", "0.5") + ", " + row("00:05:01", "a", "0.75"));
            assertLowerRoots(job, 1, 0);
            assertCheckpointRoots(view(), """
                    2026-01-01T00:04:59.000000Z id=1 position=300
                    2026-01-01T00:05:01.000000Z id=0 position=303
                    """);
            assertResumesFrom(job, 1, 4, row("00:05:00.5", "a", "0.25"));
            assertView(oracle);
        });
    }

    @Test
    public void testManyKeys() throws Exception {
        // 20,000 keys, one row each in the first 20 seconds and one each a minute later. The images of the lower root
        // outgrow the first page of the staged memory, and its keys those of the scratch.
        final String query = "SELECT ts, sym, x, stddev(x)" + RANGE_3M + " v FROM base";
        assertMemoryLeak(() -> {
            createBase("");
            for (int minute = 0; minute < 2; minute++) {
                execute("INSERT INTO base SELECT ('2026-01-01'::TIMESTAMP::LONG + " + minute * MINUTE + " + x * 1_000)::TIMESTAMP, 'k' || x, x::DOUBLE / (" + (minute + 3) + ") FROM long_sequence(20_000)");
            }
            drainWalQueue();
            createView(query);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                seed(job);
                commit(job, row("00:00:30", "k77", "0.5"));
                assertLowerRoots(job, 1, 0);
                assertCheckpointRoots(view(), """
                        2026-01-01T00:00:20.000000Z id=1 position=20000
                        2026-01-01T00:01:20.000000Z id=0 position=40001
                        """);
                assertView(query);
                assertResumesFrom(job, 1, 20_003, row("00:00:40", "k1", "0.25") + ", " + row("00:00:50", "k20000", "0.125"));
                assertView(query);
                assertNoRefreshFaults("v");
            }
        });
    }

    @Test
    public void testMemoryLimitDropsTheLowerRoot() throws Exception {
        // Once the lower root is staged, an allocation the limit has no room for takes the root's pages rather than
        // failing the rebuild, which would invalidate the view for good. The same holds for an allocation between the
        // head's seal and the lower root's publication, which then publishes nothing.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_REFRESH_MEMORY_LIMIT_BYTES, MEMORY_LIMIT);
        for (boolean isHeadSealed : new boolean[]{false, true}) {
            withFixture(job -> {
                final MemoryTracker tracker = view().getMemoryTracker();
                final AtomicInteger reclaimers = new AtomicInteger(-1);
                final AtomicBoolean isRoomMade = new AtomicBoolean();
                final long[] used = new long[2];
                final Runnable allocation = () -> {
                    reclaimers.set(tracker.getReclaimerCount());
                    used[0] = tracker.getUsed();
                    isRoomMade.set(reclaimRefreshMemory(tracker));
                    used[1] = tracker.getUsed();
                };
                if (isHeadSealed) {
                    hooks(job).setSimulateHeadMissLowerRootPublicationStart(allocation);
                } else {
                    hooks(job).setSimulateHeadMissHeadSealStart(allocation);
                }
                try (LiveViewEventRecorder events = new LiveViewEventRecorder()) {
                    events.start();
                    commit(job, LATE_ROW);
                    events.assertOnlyOnce(LiveViewEvent.O3_HEAD_MISS_LOWER_ROOT_DROPPED);
                    events.assertNotLogged(LiveViewEvent.O3_HEAD_MISS_LOWER_ROOT_KEPT);
                }
                Assert.assertEquals("the staged root must have offered its pages", 1, reclaimers.get());
                Assert.assertTrue("a root with a page must make room", isRoomMade.get());
                Assert.assertTrue("the reclaim must give its page back [before=" + used[0] + ", after=" + used[1] + ']', used[0] - used[1] >= Files.PAGE_SIZE);
                Assert.assertEquals(0, tracker.getReclaimerCount());
                assertHeadStandsAlone(job, 1);
                assertNextLateRowGetsItsLowerRoot(job);
                Assert.assertEquals(0, tracker.getReclaimerCount());
            });
        }
    }

    @Test
    public void testMemoryLimitFindsNoPageInANullRoot() throws Exception {
        // A RANGE frame's state stores only finite values, so a lower root whose rows are all NULL in x holds no page.
        // The rebuild stages it and offers it to the limit like any other, but it gives nothing back: the allocation
        // that asked still fails, and the rebuild, which needs no memory of its own there, loses the root alone.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_REFRESH_MEMORY_LIMIT_BYTES, MEMORY_LIMIT);
        withView(STDDEV_QUERY, tenNullRows(), job -> {
            final MemoryTracker tracker = view().getMemoryTracker();
            final AtomicInteger reclaimers = new AtomicInteger(-1);
            final AtomicBoolean isRoomMade = new AtomicBoolean(true);
            final long[] used = new long[2];
            hooks(job).setSimulateHeadMissHeadSealStart(() -> {
                reclaimers.set(tracker.getReclaimerCount());
                used[0] = tracker.getUsed();
                isRoomMade.set(reclaimRefreshMemory(tracker));
                used[1] = tracker.getUsed();
            });
            try (LiveViewEventRecorder events = new LiveViewEventRecorder()) {
                events.start();
                commit(job, NULL_LATE_ROW);
                events.assertOnlyOnce(LiveViewEvent.O3_HEAD_MISS_LOWER_ROOT_DROPPED);
                events.assertNotLogged(LiveViewEvent.O3_HEAD_MISS_LOWER_ROOT_KEPT);
            }
            Assert.assertEquals("the staged root must have been offered", 1, reclaimers.get());
            Assert.assertFalse("a root without a page must not make room", isRoomMade.get());
            Assert.assertEquals("a root without a page must give nothing back", used[0], used[1]);
            Assert.assertEquals(0, tracker.getReclaimerCount());
            assertHeadStandsAlone(job, 1);
            assertNextLateRowGetsItsLowerRoot(job);
            Assert.assertEquals(0, tracker.getReclaimerCount());
        });
    }

    @Test
    public void testNanosecondBase() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP_NS, sym SYMBOL, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES " + tenRows());
            drainWalQueue();
            createView(STDDEV_QUERY);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                seed(job);
                commit(job, "('2026-01-01T00:05:00.000000001Z', 'a', 0.5)");
                assertLowerRoots(job, 1, 0);
                assertCheckpointRoots(view(), """
                        2026-01-01T00:05:00.000000000Z id=1 position=6
                        2026-01-01T00:09:00.000000000Z id=0 position=11
                        """);
                assertView(STDDEV_QUERY);
                // 1 ns, 2 ns, 06, 07, 08 and 09 are above the lower root.
                assertResumesFrom(job, 1, 6, "('2026-01-01T00:05:00.000000002Z', 'a', 0.25)");
                assertView(STDDEV_QUERY);
            }
        });
    }

    @Test
    public void testNextOverlappingCommitResumesFromTheKeptRoot() throws Exception {
        withFixture(job -> {
            commit(job, LATE_ROW);
            assertCheckpointRoots(view(), FIXTURE_ROOTS);
            // 05:30, 06, 07, 08, 08:30, 09 and 10 are above the lower root.
            assertResumesFrom(job, 1, 7, row("00:08:30", "a", "0.25") + ", " + row("00:10", "a", "11.0"));
            assertLowerRoots(job, 1, 0);
            assertCheckpointRoots(view(), """
                    2026-01-01T00:05:00.000000Z id=1 position=6
                    2026-01-01T00:09:00.000000Z id=0 position=12
                    2026-01-01T00:10:00.000000Z id=2 position=13
                    """);
            assertView(STDDEV_QUERY);
            assertNoRefreshFaults("v");
        });
    }

    @Test
    public void testNextSealAfterTheLowerRootIsIncremental() throws Exception {
        // The runtime's baseline is the head. The lower root's publication moves it to the new generation with its dirty
        // keys, for the window and for first_value, which keeps a root of its own, so the next cadence seal freezes the one
        // key a row touched since, out of three. stddev over a RANGE frame tracks no dirty key: each seal visits its three.
        final String columns = "SELECT ts, sym, x, sum(x) OVER w s, first_value(x) OVER w l, stddev(x)" + RANGE_3M + " v FROM base";
        final String rows = tenRows() + ", " + row("00:09", "b", "1.0") + ", " + row("00:09", "c", "2.0");
        withView(columns + ANCHORED_DAILY, rows, job -> {
            commit(job, LATE_ROW);
            assertLowerRoots(job, 1, 0);
            setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
            final LiveViewCheckpointCaptureLedger ledger = view().getCheckpointCaptureLedgerForTest();
            final long functionCaptures = ledger.getFunctionIncrementalCaptures();
            final long functionKeys = ledger.getFunctionKeysVisited();
            final long windowCaptures = ledger.getWindowIncrementalCaptures();
            final long windowKeys = ledger.getWindowKeysVisited();
            commit(job, row("00:10", "b", "3.0"));
            Assert.assertEquals(functionCaptures + 1, ledger.getFunctionIncrementalCaptures());
            Assert.assertEquals(functionKeys + 1 + 3, ledger.getFunctionKeysVisited());
            Assert.assertEquals(windowCaptures + 1, ledger.getWindowIncrementalCaptures());
            Assert.assertEquals(windowKeys + 1, ledger.getWindowKeysVisited());
            assertCheckpointRoots(view(), """
                    2026-01-01T00:05:00.000000Z id=1 position=6
                    2026-01-01T00:09:00.000000Z id=0 position=13
                    2026-01-01T00:10:00.000000Z id=2 position=14
                    """);
            assertView(columns.replace(" OVER w", DAILY_ORACLE));
        });
    }

    @Test
    public void testNoFreeReclaimerSlotDropsTheLowerRoot() throws Exception {
        // Under a limit the staged pages must be reclaimable. A tracker whose reclaimer slots are all taken cannot
        // offer that, so the root goes.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_REFRESH_MEMORY_LIMIT_BYTES, MEMORY_LIMIT);
        withFixture(job -> {
            final MemoryTracker tracker = view().getMemoryTracker();
            final ObjList<MemoryTracker.Reclaimer> others = new ObjList<>();
            for (int i = 0; i < MemoryTracker.MAX_RECLAIMER_COUNT; i++) {
                others.add(() -> {
                });
            }
            // The freeze swallows what its hook throws and drops the root, so the hook records and the test asserts after
            // the commit.
            final AtomicInteger reclaimers = new AtomicInteger(-1);
            hooks(job).setSimulateHeadMissLowerRootFreezeStart(() -> {
                for (int i = 0, n = others.size(); i < n; i++) {
                    tracker.addReclaimer(others.getQuick(i));
                }
                reclaimers.set(tracker.getReclaimerCount());
            });
            hooks(job).setSimulateHeadMissHeadSealStart(() -> {
                for (int i = 0, n = others.size(); i < n; i++) {
                    tracker.removeReclaimer(others.getQuick(i));
                }
            });
            try (LiveViewEventRecorder events = new LiveViewEventRecorder()) {
                events.start();
                commit(job, LATE_ROW);
                events.assertLogged(LiveViewEvent.O3_HEAD_MISS_LOWER_ROOT_DROPPED, "refresh memory tracker has no free reclaimer slot");
                events.assertOnlyOnce(LiveViewEvent.O3_HEAD_MISS_LOWER_ROOT_DROPPED);
            }
            Assert.assertEquals("the other reclaimers must hold every slot", MemoryTracker.MAX_RECLAIMER_COUNT, reclaimers.get());
            Assert.assertEquals(0, tracker.getReclaimerCount());
            assertHeadStandsAlone(job, 1);
            assertNextLateRowGetsItsLowerRoot(job);
        });
    }

    @Test
    public void testOneFreezePerRebuild() throws Exception {
        withFixture(job -> {
            final AtomicInteger freezes = new AtomicInteger();
            final Runnable countFreezes = new Runnable() {
                @Override
                public void run() {
                    freezes.incrementAndGet();
                    hooks(job).setSimulateHeadMissLowerRootFreezeStart(this);
                }
            };
            hooks(job).setSimulateHeadMissLowerRootFreezeStart(countFreezes);
            commit(job, LATE_ROW);
            Assert.assertEquals(1, freezes.get());
            // Neither a resume nor an in-order commit freezes one, and the next rebuild freezes one again.
            commit(job, row("00:08:30", "a", "0.25"));
            commit(job, row("00:10", "a", "11.0"));
            Assert.assertEquals(1, freezes.get());
            commit(job, row("00:03:30", "a", "0.25"));
            Assert.assertEquals(2, countHeadMissRepairs(job));
            Assert.assertEquals(2, freezes.get());
            assertLowerRoots(job, 2, 0);
        });
    }

    @Test
    public void testOverlapOverALeadReadsDoNotGrowWithHistory() throws Exception {
        // Days of history, 100 rows a day, then cycles of two overlapping commits: the first stays an un-flushed lead,
        // which also sends views that localize to the rebuild, and the second reaches below it. Cycle 1 reads the
        // history and its four rows. Its lower root is the last history row but one, which cycle 2 reads from: nine
        // rows. From cycle 3 on the anchor is the newest root of an earlier cycle, seven rows below the frontier.
        final String daily = "sum(x)" + DAILY_ORACLE;
        final String rangeAvg = "avg(x)" + RANGE_3M;
        final String[][] views = {
                {"sum(x) OVER w v", ANCHORED_DAILY, daily + " v"},
                {"sum(x) OVER w v, " + rangeAvg + " m", ANCHORED_DAILY, daily + " v, " + rangeAvg + " m"},
                {"avg(x)" + ROWS_2 + " v", "", "avg(x)" + ROWS_2 + " v"},
                {"stddev(x)" + RANGE_3M + " v", "", "stddev(x)" + RANGE_3M + " v"},
        };
        for (String[] view : views) {
            for (int days : new int[]{5, 10}) {
                assertMemoryLeak(() -> withOpenView(
                        "SELECT ts, sym, x, " + view[0] + " FROM base" + view[1],
                        hundredRowsADay(days),
                        job -> {
                            final StringSink scans = new StringSink();
                            for (int cycle = 0; cycle < 5; cycle++) {
                                final long t = CLOCK_START + cycle * 10_000_000L;
                                final long scanned = view().getO3ReplayScanRows();
                                commitPinned(job, at(t + 5_000_000, "1.5") + ", " + at(t + 8_000_000, "2.5"));
                                commit(job, at(t - 3_000_000, "3.5") + ", " + at(t + 9_000_000, "4.5"));
                                scans.put(view().getO3ReplayScanRows() - scanned).put(' ');
                            }
                            TestUtils.assertEquals(view[0], (100 * days + 4) + " 9 7 7 7 ", scans);
                            assertLowerRoots(job, 1, 0);
                            assertView("SELECT ts, sym, x, " + view[2] + " FROM base");
                            assertNoRefreshFaults("v");
                        }
                ));
            }
        }
    }

    @Test
    public void testOverlapReadsDoNotGrowWithHistoryAvgRows() throws Exception {
        // avg has a ROWS plan, so each commit also looks for the frame's bounds before it resumes: the 375 rows from its
        // lowest one up, then the 20 rows below it of each of the 50 keys.
        assertOverlapReadsDoNotGrowWithHistory("avg(x)" + OVERLAP_ROWS + " v", 375 + 20 * 50);
    }

    @Test
    public void testOverlapReadsDoNotGrowWithHistoryAvgStddevRange() throws Exception {
        assertOverlapReadsDoNotGrowWithHistory("avg(x)" + OVERLAP_RANGE + " m, stddev(x)" + OVERLAP_RANGE + " v", 0);
    }

    @Test
    public void testOverlapReadsDoNotGrowWithHistoryKsumRows() throws Exception {
        assertOverlapReadsDoNotGrowWithHistory("ksum(x)" + OVERLAP_ROWS + " v", 0);
    }

    @Test
    public void testOverlapReadsDoNotGrowWithHistoryStddevRange() throws Exception {
        assertOverlapReadsDoNotGrowWithHistory("stddev(x)" + OVERLAP_RANGE + " v", 0);
    }

    @Test
    public void testOverlapReadsDoNotGrowWithHistoryStddevRows() throws Exception {
        assertOverlapReadsDoNotGrowWithHistory("stddev(x)" + OVERLAP_ROWS + " v", 0);
    }

    @Test
    public void testOverlappingStreamKeepsTheKeptRoot() throws Exception {
        // Thirty commits, each with a row a minute above the newest and one half a minute below it. The resumes
        // thin out their own roots, never the lower root nor the head the rebuild sealed, which a stream's anchor
        // falls back to.
        withFixture(job -> {
            commit(job, LATE_ROW);
            for (int i = 0; i < 30; i++) {
                final int newest = 10 + i;
                commit(job, row("00:" + newest, "a", (newest + 1) + ".0") + ", "
                        + row("00:" + (newest - 2 < 10 ? "0" : "") + (newest - 2) + ":30", "a", "0.25"));
                final String ids = checkpointTimelineIds(view()).toString();
                Assert.assertTrue(ids, ids.startsWith("[1,0,"));
                Assert.assertTrue(ids, checkpointTimelineIds(view()).size() <= 4);
                Assert.assertFalse(view().getCheckpointRepairRootIds().toString().matches(".*\\b[01]\\b.*"));
                assertRepairRootsAmongTheTwoNewest(view());
                assertCatalogueMatchesDisk(view());
            }
            Assert.assertEquals(1, countHeadMissRepairs(job));
            Assert.assertEquals(30, countResumes(job));
            assertLowerRoots(job, 1, 0);
            assertView(STDDEV_QUERY);
            assertNoRefreshFaults("v");
        });
    }

    @Test
    public void testParkedRepairStagesNothing() throws Exception {
        // A localized repair that stops on its row budget and goes on in a later turn keeps what it does not reach, and
        // stages no lower root on either turn.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_REPLAY_MAX_ROWS, 3);
        final String query = "SELECT ts, sym, x, avg(x)" + RANGE_3M + " v FROM base";
        withView(query, tenRows(), job -> {
            final AtomicInteger freezes = new AtomicInteger();
            hooks(job).setSimulateHeadMissLowerRootFreezeStart(freezes::incrementAndGet);
            try (LiveViewEventRecorder events = new LiveViewEventRecorder()) {
                events.start();
                commit(job, LATE_ROW);
                events.assertLogged(LiveViewEvent.O3_REPAIR_YIELDED);
            }
            Assert.assertEquals(1, countHeadMissRepairs(job));
            assertView(query);
            assertLowerRoots(job, 0, 0);
            Assert.assertEquals(0, freezes.get());
            assertNoRefreshFaults("v");
        });
    }

    @Test
    public void testParquetBasePartitions() throws Exception {
        withView(STDDEV_QUERY, tenRows() + ", ('2026-01-02T00:00', 'a', 11.0)", job -> {
            execute("ALTER TABLE base CONVERT PARTITION TO PARQUET LIST '2026-01-01'");
            driveRefreshToQuiescence(job);
            commit(job, LATE_ROW);
            assertQuery("SELECT name, isParquet FROM table_partitions('base')")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            name\tisParquet
                            2026-01-01\ttrue
                            2026-01-02\tfalse
                            """);
            assertLowerRoots(job, 1, 0);
            assertCheckpointRoots(view(), """
                    2026-01-01T00:05:00.000000Z id=1 position=6
                    2026-01-02T00:00:00.000000Z id=0 position=12
                    """);
            assertView(STDDEV_QUERY);
            // 05:30, 06, 07, 08, 08:30, 09 and the row of the second day are above the lower root.
            assertResumesFrom(job, 1, 7, row("00:08:30", "a", "0.25"));
            assertView(STDDEV_QUERY);
        });
    }

    @Test
    public void testPinnedReaderSurvivesTheLowerRoot() throws Exception {
        // A reader pins the head's own generation, the one the lower root's publication replaces, and reads the head's
        // root after that publication and a sweep.
        withFixture(job -> {
            final LiveViewInstance instance = view();
            try (
                    Path dir = checkpointsPath(instance);
                    LiveViewCheckpointMetaStore store = new LiveViewCheckpointMetaStore(configuration);
                    LiveViewCheckpointTimelineReader timeline = new LiveViewCheckpointTimelineReader(configuration);
                    LiveViewCheckpointRoot root = new LiveViewCheckpointRoot(configuration)
            ) {
                final AtomicReference<LiveViewCheckpointGenerationPin> pin = new AtomicReference<>();
                hooks(job).setSimulateHeadMissLowerRootPublicationStart(() -> {
                    store.of(dir);
                    pin.set(store.pin());
                });
                commit(job, LATE_ROW);
                assertLowerRoots(job, 1, 0);
                Assert.assertEquals(2, publishedCheckpointGeneration(instance));
                try {
                    Assert.assertEquals(1, pin.get().getGeneration());
                    Assert.assertNotEquals("the sweep ran", 0, checkpointTimelineStoreWriter(job)
                            .sweep(dir, instance.getLiveViewToken().getTableId(), 0, instance.getLifecycleIdentity(), true)
                            .getLiveSegmentCount());
                    final ObjList<String> entries = new ObjList<>();
                    timeline.of(dir);
                    timeline.iterateAll(pin.get().getTimelineRootRef(), entry -> {
                        root.of(dir, entry.rootRef);
                        entries.add(root.getMaxTimestamp() + ":" + root.getCheckpointId());
                    });
                    Assert.assertEquals("[" + ts("2026-01-01T00:09:00.000000Z") + ":0]", entries.toString());
                } finally {
                    pin.get().close();
                }
                assertView(STDDEV_QUERY);
            }
        });
    }

    @Test
    public void testRangeRepairSplicesOverTheLowerRoot() throws Exception {
        // A localized repair whose range holds the lower root re-versions it with the state and position the late row
        // gives it; one that converges below the root shifts its position alone. A later resume from the root shows
        // that its state is right.
        final String query = "SELECT ts, sym, x, avg(x) OVER (PARTITION BY sym ORDER BY ts RANGE BETWEEN '4' MINUTE PRECEDING AND CURRENT ROW) v FROM base";
        withOverlappedLead(query, job -> {
            commitPinned(job, minuteRows(0, 20));
            commit(job, row("00:15:30", "a", "0.5") + ", " + row("00:21", "a", "22.0"));
            assertLowerRoots(job, 1, 0);
            assertCheckpointRoots(view(), """
                    2026-01-01T00:15:00.000000Z id=1 position=16
                    2026-01-01T00:21:00.000000Z id=0 position=23
                    """);

            commit(job, row("00:14:30", "a", "0.25"));
            assertCheckpointRoots(view(), """
                    2026-01-01T00:15:00.000000Z id=1 position=17
                    2026-01-01T00:21:00.000000Z id=0 position=24
                    """);
            assertView(query);

            commit(job, row("00:02:30", "a", "0.125"));
            assertCheckpointRoots(view(), """
                    2026-01-01T00:15:00.000000Z id=1 position=18
                    2026-01-01T00:21:00.000000Z id=0 position=25
                    """);
            assertView(query);
            Assert.assertEquals(3, countHeadMissRepairs(job));
            assertLowerRoots(job, 1, 0);

            // Right above the root: 15:15, 15:30 and 16 to 21 are above it, while the late row's frames span the 11 rows
            // from 12 to 19, so the resume reads less.
            assertResumesFrom(job, 1, 8, row("00:15:15", "a", "0.0625"));
            assertView(query);
            assertNoRefreshFaults("v");
        });
    }

    @Test
    public void testRebuildKeepsARootBelowTheLateRow() throws Exception {
        withFixture(job -> {
            assertCheckpointRoots(view(), "2026-01-01T00:09:00.000000Z id=0 position=10\n");
            try (LiveViewEventRecorder events = new LiveViewEventRecorder()) {
                events.start();
                commit(job, LATE_ROW);
                events.assertLogged(LiveViewEvent.O3_HEAD_MISS_LOWER_ROOT_KEPT, "[view=v, timestamp=2026-01-01T00:05:00.000000Z, rowPosition=6");
                events.assertOnlyOnce(LiveViewEvent.O3_HEAD_MISS_LOWER_ROOT_KEPT);
                events.assertNotLogged(LiveViewEvent.O3_HEAD_MISS_LOWER_ROOT_DROPPED);
            }
            Assert.assertEquals(1, countHeadMissRepairs(job));
            Assert.assertEquals(0, countResumes(job));
            assertLowerRoots(job, 1, 0);
            Assert.assertEquals(2, publishedCheckpointGeneration(view()));
            assertCheckpointRoots(view(), FIXTURE_ROOTS);
            // The head stays the newest root, and neither root is a repair root, which the next seals would remove.
            Assert.assertEquals(0, view().getHeadCheckpointRootId());
            Assert.assertEquals(ts("2026-01-01T00:09:00.000000Z"), view().getHeadCheckpointMaxTs());
            Assert.assertEquals("[]", view().getCheckpointRepairRootIds().toString());
            Assert.assertEquals(0, checkpointTimelineStoreWriter(job).getLeasedRepairScratchCountForTest());
            assertCatalogueMatchesDisk(view());
            assertQuery("SELECT view_name, checkpoint_timeline_entries, o3_replay_scan_rows FROM live_views()")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            view_name\tcheckpoint_timeline_entries\to3_replay_scan_rows
                            v\t2\t11
                            """);
            assertView(STDDEV_QUERY);
            assertNoRefreshFaults("v");
        });
    }

    @Test
    public void testRebuildWithoutALateRowKeepsOneRoot() throws Exception {
        // A restart that finds no timeline rebuilds the view whole. No late row asked for that rebuild, so it keeps its
        // head alone.
        assertMemoryLeak(() -> {
            createBase("");
            execute("INSERT INTO base VALUES " + tenRows());
            drainWalQueue();
            createView(STDDEV_QUERY);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                seed(job);
                commit(job, LATE_ROW);
                assertCheckpointRoots(view(), FIXTURE_ROOTS);
            }
            retireSeedCheckpointTimeline(view());
            try (LiveViewEventRecorder events = new LiveViewEventRecorder()) {
                events.start();
                restartLiveViewsAndRecover();
                events.assertNotLogged(LiveViewEvent.O3_HEAD_MISS_LOWER_ROOT_KEPT, LiveViewEvent.O3_HEAD_MISS_LOWER_ROOT_DROPPED);
            }
            assertRebuiltFromAppliedBase("v");
            assertCheckpointRoots(view(), HEAD_ONLY_ROOT);
            assertView(STDDEV_QUERY);

            // TRUNCATE of the base rebuilds nothing: the view keeps its rows and goes on from its state.
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("TRUNCATE TABLE base");
                driveRefreshToQuiescence(job);
                commit(job, row("00:20", "a", "1.0"));
                assertLowerRoots(job, 0, 0);
                assertQuery("SELECT count() FROM v").noLeakCheck().noRandomAccess().expectSize().returns("count\n12\n");
            }
        });
    }

    @Test
    public void testRestartAfterBothRootsResumesTheNextLateRow() throws Exception {
        assertRestartKeepsBothRoots(0);
    }

    @Test
    public void testRestartBetweenTheTwoRoots() throws Exception {
        // The process stops between the two publications: nothing of the lower root is on disk yet.
        assertRestartRestoresTheHeadAlone(job -> {
            throw CairoException.critical(0).put("simulated stop");
        });
    }

    @Test
    public void testResumeFromTheLowerRootAcrossAnAnchorBoundary() throws Exception {
        // The lower root is the last row of one anchor period and the late row the first of the next. The root holds the
        // older period's value and sum, which that row must reset. It stands a second below the boundary, so the plan
        // prices a resume from it no higher than a repair from the boundary.
        final String[][] anchors = {
                {"ANCHOR DAILY '00:00'", "2026-01-02T00:00:00.000000Z", "timestamp_floor('d', ts)"},
                // Midnight in Berlin is 23:00 UTC in January.
                {"ANCHOR DAILY '00:00' 'Europe/Berlin'", "2026-01-01T23:00:00.000000Z", "timestamp_floor('d', dateadd('h', 1, ts))"},
                {"ANCHOR EXPRESSION date_trunc('day', ts)", "2026-01-02T00:00:00.000000Z", "timestamp_floor('d', ts)"},
        };
        for (String[] anchor : anchors) {
            final long boundary = ts(anchor[1]);
            final String query = "SELECT ts, sym, x, sum(x) OVER w v FROM base WINDOW w AS (PARTITION BY sym ORDER BY ts " + anchor[0] + ")";
            final String oracle = "SELECT ts, sym, x, sum(x) OVER (PARTITION BY sym, " + anchor[2] + " ORDER BY ts) v FROM base";
            withOverlappedLead(query, job -> {
                commitPinned(job, at(boundary - 60 * MINUTE, "1.0") + ", " + at(boundary - 1_000_000, "2.0") + ", " + at(boundary + 2 * MINUTE, "4.0"));
                commit(job, at(boundary + MINUTE, "8.0") + ", " + at(boundary + 3 * MINUTE, "16.0"));
                assertLowerRoots(job, 1, 0);
                final LiveViewInstance instance = view();
                Assert.assertEquals("[1,0]", checkpointTimelineIds(instance).toString());
                Assert.assertEquals("[" + (boundary - 1_000_000) + ",2," + (boundary + 3 * MINUTE) + ",5]", snapshotCheckpointLadder(instance).toString());
                assertView(oracle);
                // The late row and the three rows of its period are above the root.
                assertResumesFrom(job, 1, 4, at(boundary + MINUTE / 2, "32.0"));
                assertView(oracle);
            });
        }
    }

    @Test
    public void testRetryOfAFailedRebuildStagesNothing() throws Exception {
        // The base's row at 00:07 fails the replay once, with the lower root already frozen. The retry runs while the
        // failure streak is open and keeps no lower root, so a lower root can never be what spends the view's budget.
        final FilterCallback filter = new FilterCallback();
        TestLatchedCounterFunctionFactory.reset(filter);
        withView(STDDEV_QUERY + " WHERE test_latched_counter()", tenRows(), job -> {
            final AtomicInteger freezes = new AtomicInteger();
            final Runnable countFreezes = new Runnable() {
                @Override
                public void run() {
                    freezes.incrementAndGet();
                    hooks(job).setSimulateHeadMissLowerRootFreezeStart(this);
                }
            };
            hooks(job).setSimulateHeadMissLowerRootFreezeStart(countFreezes);
            filter.on(ts("2026-01-01T00:07:00.000000Z"), () -> {
                throw CairoException.critical(0).put("simulated base read fault");
            });
            commit(job, LATE_ROW);
            Assert.assertEquals(1, view().getRefreshFaultCount());
            Assert.assertFalse(view().isInvalid());
            Assert.assertEquals("the retry must freeze nothing", 1, freezes.get());
            assertLowerRoots(job, 0, 0);
            Assert.assertEquals(0, checkpointTimelineStoreWriter(job).getLeasedRepairScratchCountForTest());
            assertCheckpointRoots(view(), HEAD_ONLY_ROOT);
            assertView(STDDEV_QUERY);
            // The streak has ended with the retry.
            assertNextLateRowGetsItsLowerRoot(job);
            Assert.assertEquals(2, freezes.get());
        });
    }

    @Test
    public void testRootPerCommitCadence() throws Exception {
        // A root per commit: the rebuild retires the three roots above the late row, and the commits after it add theirs
        // above both of its roots.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        withFixture(job -> {
            commit(job, row("00:10", "a", "11.0"));
            commit(job, row("00:11", "a", "12.0"));
            Assert.assertEquals(2, checkpointTimelineIds(view()).size() - 1);
            commit(job, LATE_ROW);
            assertLowerRoots(job, 1, 0);
            assertCheckpointRoots(view(), """
                    2026-01-01T00:05:00.000000Z id=1 position=6
                    2026-01-01T00:11:00.000000Z id=0 position=13
                    """);
            commit(job, row("00:12", "a", "13.0"));
            assertCheckpointRoots(view(), """
                    2026-01-01T00:05:00.000000Z id=1 position=6
                    2026-01-01T00:11:00.000000Z id=0 position=13
                    2026-01-01T00:12:00.000000Z id=2 position=14
                    """);
            // 05:30, 06, 07, 08, 08:30, 09, 10, 11 and 12 are above the lower root.
            assertResumesFrom(job, 1, 9, row("00:08:30", "a", "0.25"));
            assertLowerRoots(job, 1, 0);
            assertView(STDDEV_QUERY);
        });
    }

    @Test
    public void testRowsKeptForALostPartitionStay() throws Exception {
        // The view keeps its row of a day the base lost. The rebuild's positions count it, and a resume from the lower
        // root leaves it alone.
        withView(STDDEV_QUERY, "('2025-12-31T23:00', 'a', 0.75), " + tenRows(), job -> {
            execute("ALTER TABLE base DROP PARTITION LIST '2025-12-31'");
            driveRefreshToQuiescence(job);
            final String rows = "SELECT '2025-12-31T23:00'::TIMESTAMP ts, 'a' sym, 0.75 x, NULL::DOUBLE v FROM long_sequence(1) UNION ALL " + STDDEV_QUERY;
            commit(job, LATE_ROW);
            assertLowerRoots(job, 1, 0);
            assertCheckpointRoots(view(), """
                    2026-01-01T00:05:00.000000Z id=1 position=7
                    2026-01-01T00:09:00.000000Z id=0 position=12
                    """);
            assertView(rows);
            assertResumesFrom(job, 1, 6, row("00:08:30", "a", "0.25"));
            assertView(rows);
            assertNoRefreshFaults("v");
        });
    }

    @Test
    public void testSealCooldownStagesNothing() throws Exception {
        // A view whose seals are on cooldown gets no head, so it would keep no lower root either.
        withFixture(job -> {
            final AtomicInteger freezes = new AtomicInteger();
            hooks(job).setSimulateHeadMissLowerRootFreezeStart(freezes::incrementAndGet);
            view().setSealCooldownUntilUs(currentMicros + 60_000_000);
            commit(job, LATE_ROW);
            Assert.assertEquals(1, countHeadMissRepairs(job));
            Assert.assertEquals(0, freezes.get());
            assertLowerRoots(job, 0, 0);
            assertView(STDDEV_QUERY);

            setCurrentMicros(currentMicros + 60_000_000);
            assertNextLateRowGetsItsLowerRoot(job);
            Assert.assertEquals(1, freezes.get());
        });
    }

    @Test
    public void testSingleRowBelowTheCut() throws Exception {
        withView(STDDEV_QUERY, row("00:00", "a", "1.0") + ", " + row("00:02", "a", "2.0"), job -> {
            commit(job, row("00:01", "a", "4.0"));
            assertLowerRoots(job, 1, 0);
            assertCheckpointRoots(view(), """
                    2026-01-01T00:00:00.000000Z id=1 position=1
                    2026-01-01T00:02:00.000000Z id=0 position=3
                    """);
            assertView(STDDEV_QUERY);
        });
    }

    @Test
    public void testStartFromAboveOlderRows() throws Exception {
        // The base holds three rows below the view's START FROM of 00:03, which no position counts: the view's rows 03, 04
        // and 05 are below the first late row.
        // Left out: a commit whose rows all lie below START FROM. It rebuilds the view, though the view takes none of them.
        // LiveViewRepairRouteFuzzTest#testLowerRoot compares the view's rows after such commits.
        final String oracle = STDDEV_QUERY.replace("FROM base", "FROM (base WHERE ts >= '2026-01-01T00:03')");
        for (String startFrom : new String[]{"'2026-01-01T00:03:00.000000Z'", "NOW"}) {
            assertMemoryLeak(() -> {
                createBase("");
                execute("INSERT INTO base VALUES " + tenRows());
                drainWalQueue();
                setCurrentMicros(DAY1_MICROS + 3 * MINUTE);
                execute("CREATE LIVE VIEW v FLUSH EVERY 100ms START FROM " + startFrom + " AS " + STDDEV_QUERY);
                setCurrentMicros(CLOCK_START);
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    seed(job);
                    assertCheckpointRoots(view(), "2026-01-01T00:09:00.000000Z id=0 position=7\n");
                    commit(job, LATE_ROW);
                    assertLowerRoots(job, 1, 0);
                    assertCheckpointRoots(view(), """
                            2026-01-01T00:05:00.000000Z id=1 position=3
                            2026-01-01T00:09:00.000000Z id=0 position=8
                            """);
                    assertView(oracle);
                    // 05:30, 06, 07, 08, 08:30 and 09 are above the lower root.
                    assertResumesFrom(job, 1, 6, row("00:08:30", "a", "0.25"));
                    assertView(oracle);
                }
                restartLiveViewsAndRecover();
                assertRestoredFromTimeline("v");
                assertCheckpointRoots(view(), """
                        2026-01-01T00:05:00.000000Z id=1 position=3
                        2026-01-01T00:09:00.000000Z id=0 position=9
                        """);
                assertView(oracle);
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    // With 07:30, seven rows are above the lower root.
                    assertResumesFrom(job, 1, 7, row("00:07:30", "a", "0.125"));
                    assertView(oracle);
                    // The view takes the second row of this commit alone, which makes eleven.
                    commit(job, row("00:01:45", "a", "78.0") + ", " + row("00:08:45", "a", "3.75"));
                    final LongList ladder = snapshotCheckpointLadder(view());
                    Assert.assertEquals(DAY1_MICROS + 9 * MINUTE, ladder.getQuick(ladder.size() - 2));
                    Assert.assertEquals("position of the newest root", 11, ladder.getQuick(ladder.size() - 1));
                    assertView(oracle);
                    // Below a late row at START FROM itself the base has rows and the view has none.
                    final long rebuilds = countHeadMissRepairs(job);
                    commit(job, row("00:03", "b", "5.5"));
                    Assert.assertEquals(rebuilds + 1, countHeadMissRepairs(job));
                    assertLowerRoots(job, 0, 0);
                    assertCheckpointRoots(view(), "2026-01-01T00:09:00.000000Z id=0 position=12\n");
                    assertView(oracle);
                    // The two rows at 00:03 are below this one.
                    commit(job, row("00:03:30", "b", "6.5"));
                    assertLowerRoots(job, 1, 0);
                    assertCheckpointRoots(view(), """
                            2026-01-01T00:03:00.000000Z id=1 position=2
                            2026-01-01T00:09:00.000000Z id=0 position=13
                            """);
                    assertView(oracle);
                    assertNoRefreshFaults("v");
                }
                dropViewAndBase();
            });
        }
    }

    @Test
    public void testTimestampIsNotTheFirstColumn() throws Exception {
        // The replay looks for its cut in the rows of the view's own scan, whose timestamp stands where the SELECT list has
        // it: second, third or last, while the base has it first.
        final String range = "SELECT sym, ts, x, stddev(x)" + RANGE_3M + " v FROM base";
        final String rows = "SELECT x, sym, ts, stddev(x)" + ROWS_2 + " v FROM base";
        final String anchored = "SELECT sym, sum(x) OVER w v, x, ts FROM base";
        final String[][] queries = {
                {range, range},
                {rows, rows},
                {anchored + " WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR EXPRESSION date_trunc('day', ts))", anchored.replace(" OVER w", DAILY_ORACLE)},
        };
        for (String[] query : queries) {
            withView(query[0], tenRows(), job -> {
                commit(job, LATE_ROW);
                Assert.assertEquals(1, countHeadMissRepairs(job));
                assertLowerRoots(job, 1, 0);
                assertCheckpointRoots(view(), FIXTURE_ROOTS);
                assertView(query[1]);
                // 05:30, 06, 07, 08, 08:30 and 09 are above the lower root.
                assertResumesFrom(job, 1, 6, row("00:08:30", "a", "0.25"));
                assertView(query[1]);
                assertNoRefreshFaults("v");
            });
        }
    }

    @Test
    public void testTruncateLeavesTheKeptRootAsHead() throws Exception {
        // With no boundary allowed in a splice, the resume from the lower root drops every root above the late row and seals
        // its own frontier over the lower root.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
        withFixture(job -> {
            commit(job, LATE_ROW);
            assertCheckpointRoots(view(), FIXTURE_ROOTS);
            assertResumesFrom(job, 1, 7, row("00:08:30", "a", "0.25") + ", " + row("00:10", "a", "11.0"));
            assertCheckpointRoots(view(), """
                    2026-01-01T00:05:00.000000Z id=1 position=6
                    2026-01-01T00:10:00.000000Z id=2 position=13
                    """);
            Assert.assertEquals("[2]", view().getCheckpointRepairRootIds().toString());
            assertView(STDDEV_QUERY);
            // Once more: 05:30, 06, 07, 08, 08:30, 09, 09:30, 10 and 11 are above the lower root, and the new frontier
            // takes the place of the old one.
            assertResumesFrom(job, 1, 9, row("00:09:30", "a", "0.125") + ", " + row("00:11", "a", "12.0"));
            assertCheckpointRoots(view(), """
                    2026-01-01T00:05:00.000000Z id=1 position=6
                    2026-01-01T00:11:00.000000Z id=3 position=15
                    """);
            assertView(STDDEV_QUERY);
        });
    }

    @Test
    public void testUnclassifiedApplyAheadCutsAtTheLateRow() throws Exception {
        // A column removal ahead of the late row leaves the range the repair must cover unknown. Any cut is right, and
        // the late row's own timestamp is the one to take.
        withFixture(job -> {
            execute("ALTER TABLE base ADD COLUMN z INT");
            driveRefreshToQuiescence(job);
            execute("INSERT INTO base VALUES ('2026-01-01T00:05:30', 'a', 0.5, 1)");
            execute("ALTER TABLE base DROP COLUMN z");
            driveRefreshToQuiescence(job);
            assertLowerRoots(job, 1, 0);
            assertCheckpointRoots(view(), FIXTURE_ROOTS);
            assertView(STDDEV_QUERY);
        });
    }

    @Test
    public void testUnsortedFirstCommitKeepsOneRoot() throws Exception {
        // The view's first commit is unsorted, which the job repairs like a late row. Its lowest row is the view's
        // first, so nothing is below it.
        assertMemoryLeak(() -> {
            createBase("");
            createView(STDDEV_QUERY);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                seed(job);
                commit(job, row("00:02", "a", "1.0") + ", " + row("00:00", "a", "2.0") + ", " + row("00:01", "a", "4.0"));
                assertLowerRoots(job, 0, 0);
                assertCheckpointRoots(view(), "2026-01-01T00:02:00.000000Z id=0 position=3\n");
                assertView(STDDEV_QUERY);
            }
        });
    }

    @Test
    public void testWalPurgeBetweenTheTwoRoots() throws Exception {
        // Both roots stand at the base commit the rebuild read, so the floor the view holds the base's WAL to is the same
        // before and after the lower root, and a purge between the two takes nothing a restart needs.
        configureWalPurge();
        assertMemoryLeak(() -> {
            createBase("");
            execute("INSERT INTO base VALUES " + tenRows());
            drainWalQueue();
            createView(STDDEV_QUERY);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                seed(job);
                final LiveViewInstance instance = view();
                final long[] floors = new long[2];
                hooks(job).setSimulateHeadMissLowerRootPublicationStart(() -> {
                    floors[0] = instance.getCheckpointTimelineWalPurgeFloor();
                    purgeBaseWalAndCountSegments();
                });
                commit(job, LATE_ROW);
                floors[1] = instance.getCheckpointTimelineWalPurgeFloor();
                assertCheckpointRoots(instance, FIXTURE_ROOTS);
                Assert.assertEquals(engine.getTableSequencerAPI().lastTxn(engine.verifyTableName("base")), floors[0]);
                Assert.assertEquals(floors[0], floors[1]);
                purgeBaseWalAndCountSegments();
            }
            execute("INSERT INTO base VALUES " + row("00:10", "a", "11.0"));
            restartLiveViewsAndRecover();
            assertRestoredFromTimeline("v");
            assertView(STDDEV_QUERY);
            assertNoRefreshFaults("v");
        });
    }

    // A row of key 'a' at an epoch timestamp, as the VALUES of an INSERT.
    private static String at(long timestamp, String x) {
        return "(" + timestamp + "::TIMESTAMP, 'a', " + x + ")";
    }

    private static void awaitFreezeArmed(LiveViewInstance instance, Thread agent) {
        final long deadlineNanos = System.nanoTime() + THREAD_JOIN_MILLIS * 1_000_000L;
        while (!instance.isFreezeArmed()) {
            if (agent.getState() == Thread.State.TERMINATED || System.nanoTime() > deadlineNanos) {
                Assert.fail("the checkpoint agent never armed its freeze [state=" + agent.getState() + ']');
            }
            Os.pause();
        }
    }

    private static Path checkpointsPath(LiveViewInstance instance) {
        return new Path().of(configuration.getDbRoot()).concat(instance.getLiveViewToken()).concat(LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME);
    }

    private static long countResumes(LiveViewRefreshJob job) {
        return job.getStatsForTest().getRouteCount(LiveViewCheckpointRepairRoute.ROUTE_RESUME_FROM_ANCHOR)
                + job.getStatsForTest().getRouteCount(LiveViewCheckpointRepairRoute.ROUTE_KEYED_RESUME_FROM_ANCHOR);
    }

    private static long dropCount(LiveViewRefreshJob job) {
        return job.getStatsForTest().get(LiveViewRefreshStats.HEAD_MISS_LOWER_ROOT_DROP_COUNT);
    }

    // Rows of 'a' over the given days before CLOCK_START, 100 a day, the newest a second before it.
    private static String hundredRowsADay(int days) {
        final StringSink sink = new StringSink();
        for (int i = days * 100 - 1; i >= 0; i--) {
            sink.put(at(CLOCK_START - 1_000_000 - i * 864_000_000L, i + ".125")).put(i == 0 ? "" : ", ");
        }
        return sink.toString();
    }

    private static long keptCount(LiveViewRefreshJob job) {
        return job.getStatsForTest().get(LiveViewRefreshStats.HEAD_MISS_LOWER_ROOT_COUNT);
    }

    // A row of key 'a' at a minute of 2026-01-02, the day of the view kinds.
    private static String minute(int minute, String x) {
        return "('2026-01-02T00:0" + minute + "', 'a', " + x + ")";
    }

    // Rows of 'a', one a minute from lo to hi, with x = minute + 1.
    private static String minuteRows(int lo, int hi) {
        final StringSink sink = new StringSink();
        for (int minute = lo; minute <= hi; minute++) {
            sink.put(minute == lo ? "" : ", ").put(row("00:" + (minute < 10 ? "0" : "") + minute, "a", (minute + 1) + ".0"));
        }
        return sink.toString();
    }

    private static String row(String time, String sym, String x) {
        return "('" + DAY + time + "', '" + sym + "', " + x + ")";
    }

    // Rows of 'a', one a second from 0 to hi.
    private static String secondRows(int hi) {
        final StringSink sink = new StringSink();
        for (int second = 0; second <= hi; second++) {
            sink.put(second == 0 ? "" : ", ").put(at(DAY1_MICROS + second * 1_000_000L, second + ".125"));
        }
        return sink.toString();
    }

    // Columns ts, sym, x, y, d, str, ip, l, i, dt, c, b, g, f and dbl: x, y and d come from n, the keys from the variant.
    private static String stateShapeRow(String time, int variant, int n) {
        final String row = switch (variant) {
            case 0 -> "('%s', 's0', %s, 'str0', '1.1.1.1', 1, 1, '2026-01-01'::DATE, 'a', TRUE, #u33d, 1.5::FLOAT, 1.5)";
            case 1 -> "('%s', 's1', %s, 'str1', '1.1.1.2', 2, 2, '2026-01-02'::DATE, 'b', FALSE, #u33e, 2.5::FLOAT, 2.5)";
            default -> "('%s', NULL, %s, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)";
        };
        return row.formatted(DAY + time, (n + 1) + ".25, " + (n * n) + ".5, " + n + ".125m");
    }

    // The fixture's ten rows with x NULL, whose state over a RANGE frame needs no page.
    private static String tenNullRows() {
        final StringSink sink = new StringSink();
        for (int minute = 0; minute < 10; minute++) {
            sink.put(minute == 0 ? "" : ", ").put(row("00:0" + minute, "a", "NULL"));
        }
        return sink.toString();
    }

    private static String tenRows() {
        return minuteRows(0, 9);
    }

    // The segment files on disk the published generation does not know: what a publication that failed left behind.
    private static ObjList<String> unknownSegments(LiveViewInstance instance) {
        final ObjList<String> names = new ObjList<>();
        final Set<Long> known = catalogue(instance);
        try (Path dir = checkpointsPath(instance); Path path = new Path(); LiveViewCheckpointMetaStore store = new LiveViewCheckpointMetaStore(configuration)) {
            // The superblock alone names the newest directory segment. The next publication catalogues it.
            store.of(dir);
            known.add(store.getSuperblock().pendingDirectorySegmentId);
            final String[] files = new File(LiveViewCheckpointLayout.dataDirPath(path, dir).toString()).list();
            if (files != null) {
                for (String file : files) {
                    if (!known.contains(Long.parseLong(file.substring(LiveViewCheckpointLayout.DATA_SEGMENT_PREFIX.length())))) {
                        names.add(file);
                    }
                }
            }
        }
        for (long id : metaSegmentIds(instance)) {
            if (!known.contains(id)) {
                names.add(LiveViewCheckpointLayout.META_SEGMENT_PREFIX + id);
            }
        }
        return names;
    }

    private static LiveViewInstance view() {
        return engine.getLiveViewRegistry().getViewInstance("v");
    }

    private void assertBaseIsComposite() {
        try (TableReader reader = engine.getReader("base")) {
            Assert.assertTrue("the base's partition must be composite", reader.getTxFile().isPartitionComposite(0));
        }
    }

    private void assertClosedSegmentRepairReversionsTheLowerRoot(String function) throws Exception {
        // The lower root stands in a day that is closed once the late row below it arrives. The repair of that day,
        // which reads it whole or the late key's rows alone, gives the root its new position.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_PER_SEGMENT_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_KEYED_SCAN_INDEX_OPEN_ROWS, 1);
        final String query = "SELECT ts, sym, x, " + function + " OVER w v FROM base";
        final String oracle = "SELECT ts, sym, x, " + function + DAILY_ORACLE + " v FROM base";
        for (boolean isKeyed : new boolean[]{false, true}) {
            withOverlappedLead(query + ANCHORED_DAILY, job -> {
                // The keyed case needs a day whose rows of other keys cost more than the index: 100 rows of 'b' in
                // the day's first two seconds.
                final int others = isKeyed ? 100 : 0;
                if (isKeyed) {
                    final StringSink rows = new StringSink();
                    for (int i = 0; i < others; i++) {
                        rows.put(row("00:00:0" + (i / 60) + "." + (100 + i), "b", i + ".5")).put(", ");
                    }
                    commitPinned(job, rows + minuteRows(1, 5) + ", " + row("00:07", "a", "8.0"));
                } else {
                    commitPinned(job, minuteRows(1, 5) + ", " + row("00:07", "a", "8.0"));
                }
                commit(job, row("00:06", "a", "0.5") + ", ('2026-01-02T00:01', 'a', 16.0)");
                assertLowerRoots(job, 1, 0);
                assertCheckpointRoots(view(), "2026-01-01T00:05:00.000000Z id=1 position=" + (others + 5) + "\n"
                        + "2026-01-02T00:01:00.000000Z id=0 position=" + (others + 8) + "\n");

                final int route = isKeyed ? LiveViewCheckpointRepairRoute.ROUTE_KEYED_CLOSED_SEGMENT : LiveViewCheckpointRepairRoute.ROUTE_SEGMENT_REBUILD;
                final long closedSegments = job.getStatsForTest().getRouteCount(route);
                commit(job, row("00:03:30", "a", "0.25"));
                Assert.assertEquals(closedSegments + 1, job.getStatsForTest().getRouteCount(route));
                assertLowerRoots(job, 1, 0);
                assertCheckpointRoots(view(), "2026-01-01T00:05:00.000000Z id=1 position=" + (others + 6) + "\n"
                        + "2026-01-02T00:01:00.000000Z id=0 position=" + (others + 9) + "\n");
                assertView(oracle);

                // A late row above the lower root takes the same repair and leaves the root where it stands.
                commit(job, row("00:06:30", "a", "0.125"));
                Assert.assertEquals(closedSegments + 2, job.getStatsForTest().getRouteCount(route));
                assertCheckpointRoots(view(), "2026-01-01T00:05:00.000000Z id=1 position=" + (others + 6) + "\n"
                        + "2026-01-02T00:01:00.000000Z id=0 position=" + (others + 10) + "\n");
                assertView(oracle);
                assertNoRefreshFaults("v");
            });
        }
    }

    // After the fixture's late row: the head alone, whole and unfaulted.
    private void assertHeadStandsAlone(LiveViewRefreshJob job, long dropped) throws Exception {
        assertLowerRoots(job, 0, dropped);
        Assert.assertEquals(1, countHeadMissRepairs(job));
        Assert.assertEquals(0, view().getSealFailureStreak());
        Assert.assertEquals(0, view().getCheckpointSealFailures());
        Assert.assertFalse(view().isInvalid());
        Assert.assertEquals(0, checkpointTimelineStoreWriter(job).getLeasedRepairScratchCountForTest());
        Assert.assertEquals(1, publishedCheckpointGeneration(view()));
        assertCheckpointRoots(view(), HEAD_ONLY_ROOT);
        assertCatalogueMatchesDisk(view());
        assertView(STDDEV_QUERY);
        assertNoRefreshFaults("v");
    }

    private void assertLowerRoots(LiveViewRefreshJob job, long kept, long dropped) {
        Assert.assertEquals("kept lower roots", kept, keptCount(job));
        Assert.assertEquals("dropped lower roots", dropped, dropCount(job));
    }

    // After the fixture and its late row: a second late row, which finds no root below it, rebuilds and keeps its lower
    // root. The rows 00 to 05, 05:30 and 06 are below it.
    private void assertNextLateRowGetsItsLowerRoot(LiveViewRefreshJob job) throws Exception {
        final long kept = keptCount(job);
        final long dropped = dropCount(job);
        final long rebuilds = countHeadMissRepairs(job);
        commit(job, row("00:06:30", "a", "0.375"));
        Assert.assertEquals(rebuilds + 1, countHeadMissRepairs(job));
        assertLowerRoots(job, kept + 1, dropped);
        assertCheckpointRoots(view(), """
                2026-01-01T00:06:00.000000Z id=1 position=8
                2026-01-01T00:09:00.000000Z id=0 position=12
                """);
        assertView(STDDEV_QUERY);
    }

    /**
     * Rows arrive every 10 ms of event time over 50 keys. Writer A is in order, writer B trails it by 150 rows, and
     * each refresh takes up 300 rows of event time of both, so every commit reaches below the newest row of the one before.
     * <p>
     * The rows a commit reads, counted by hand. The history holds every row index below {@code history - 150} and the odd
     * ones, writer A's, above. Commit k adds A's 150 odd rows from {@code history + 300k} and B's 150 even rows 150 indexes
     * lower. The first reads the whole base, {@code history - 75 + 300} rows, and roots below its lowest row, at
     * {@code history - 151}. The second reads from there: 600 whole indexes and A's newest 75 rows. Each later one finds
     * the root the commit two before it sealed, at its newest index: 450 whole indexes and A's newest 75 rows. Each
     * reads {@code boundsRows} more to plan its repair.
     */
    private void assertOverlapReadsDoNotGrowWithHistory(String columns, int boundsRows) throws Exception {
        for (int history : new int[]{20_000, 40_000}) {
            final String query = "SELECT ts, sym, x, " + columns + " FROM base";
            assertMemoryLeak(() -> {
                createBase("");
                insertOverlap(0, history - OVERLAP_LATE_ROWS, 1, 0);
                insertOverlap(history - OVERLAP_LATE_ROWS, history, 2, 1);
                drainWalQueue();
                createView(query);
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    seed(job);
                    final StringSink scans = new StringSink();
                    for (int k = 0; k < 8; k++) {
                        final int lo = history + k * OVERLAP_COMMIT_ROWS;
                        final long scanned = view().getO3ReplayScanRows();
                        insertOverlap(lo, lo + OVERLAP_COMMIT_ROWS, 2, 1);
                        insertOverlap(lo - OVERLAP_LATE_ROWS, lo + OVERLAP_COMMIT_ROWS - OVERLAP_LATE_ROWS, 2, 0);
                        // One refresh for both writers' commits.
                        driveRefreshToQuiescence(job);
                        scans.put(view().getO3ReplayScanRows() - scanned).put(' ');
                    }
                    final StringSink expected = new StringSink();
                    for (int rows : new int[]{history + 225, 675, 525, 525, 525, 525, 525, 525}) {
                        expected.put(rows + boundsRows).put(' ');
                    }
                    TestUtils.assertEquals("rows read by each commit over " + history + " rows of history", expected, scans);
                    Assert.assertEquals(1, countHeadMissRepairs(job));
                    assertLowerRoots(job, 1, 0);
                }
                assertView(query);
                assertNoRefreshFaults("v");
                dropViewAndBase();
            });
        }
    }

    /**
     * Stops the process once the publication of the lower root has reached {@code failureStage}, which is past its
     * superblock, or once it has ended when that is 0, and asserts the restart restores the head, keeps both roots, and
     * resumes the next late row from the lower one.
     */
    private void assertRestartKeepsBothRoots(int failureStage) throws Exception {
        assertMemoryLeak(() -> {
            createBase("");
            execute("INSERT INTO base VALUES " + tenRows());
            drainWalQueue();
            createView(STDDEV_QUERY);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                seed(job);
                hooks(job).setSimulateHeadMissLowerRootPublicationStart(() -> job.setCheckpointTimelineTestFailureStage(failureStage));
                commit(job, LATE_ROW);
                assertLowerRoots(job, failureStage == 0 ? 1 : 0, failureStage == 0 ? 0 : 1);
                assertCheckpointRoots(view(), FIXTURE_ROOTS);
            }
            restartLiveViewsAndRecover();
            assertRestoredFromTimeline("v");
            Assert.assertEquals("the newest root is the one to restore", 0, view().getCheckpointRestoreCheckpointId());
            assertCheckpointRoots(view(), FIXTURE_ROOTS);
            assertCatalogueMatchesDisk(view());
            assertView(STDDEV_QUERY);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // 05:30, 06, 07, 08, 08:30, 09 and 10 are above the lower root.
                assertResumesFrom(job, 1, 7, row("00:08:30", "a", "0.25") + ", " + row("00:10", "a", "11.0"));
                assertLowerRoots(job, 0, 0);
            }
            // The new root takes the id after the lower root's.
            assertCheckpointRoots(view(), """
                    2026-01-01T00:05:00.000000Z id=1 position=6
                    2026-01-01T00:09:00.000000Z id=0 position=12
                    2026-01-01T00:10:00.000000Z id=2 position=13
                    """);
            Assert.assertEquals("[]", unknownSegments(view()).toString());
            assertCatalogueMatchesDisk(view());
            assertView(STDDEV_QUERY);
            assertNoRefreshFaults("v");
        });
    }

    /**
     * Stops the process, with {@code stop} run between the publications of the two roots, and asserts the restart
     * restores the head, that nothing of the lower root stays on disk, and that the next late row keeps its lower root.
     */
    private void assertRestartRestoresTheHeadAlone(JobCode stop) throws Exception {
        assertMemoryLeak(() -> {
            restartBetweenTheTwoRoots(stop);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                commit(job, row("00:06:30", "a", "0.375"));
                assertLowerRoots(job, 1, 0);
                assertCheckpointRoots(view(), """
                        2026-01-01T00:06:00.000000Z id=1 position=8
                        2026-01-01T00:09:00.000000Z id=0 position=12
                        """);
                Assert.assertEquals("[]", unknownSegments(view()).toString());
                assertCatalogueMatchesDisk(view());
                assertView(STDDEV_QUERY);
                assertNoRefreshFaults("v");
            }
            dropViewAndBase();
        });
    }

    /**
     * Commits {@code values} and asserts that their repair resumes from the root {@code checkpointId}, or from any root
     * when it is -1, and reads {@code rowsRead} base rows, unless that is -1.
     */
    private void assertResumesFrom(LiveViewRefreshJob job, long checkpointId, long rowsRead, String values) throws Exception {
        final long resumes = countResumes(job);
        final long rebuilds = countHeadMissRepairs(job);
        final long scanned = view().getO3ReplayScanRows();
        try (LiveViewEventRecorder events = new LiveViewEventRecorder()) {
            events.start();
            commit(job, values);
            events.assertLogged(LiveViewEvent.O3_RESUME_REPLAY_COMPLETED, checkpointId == -1 ? ", anchorCheckpointId=" : ", anchorCheckpointId=" + checkpointId + ", ");
        }
        Assert.assertEquals(resumes + 1, countResumes(job));
        Assert.assertEquals(rebuilds, countHeadMissRepairs(job));
        if (rowsRead != -1) {
            Assert.assertEquals("rows read", rowsRead, view().getO3ReplayScanRows() - scanned);
        }
    }

    /**
     * Nine rows, one a minute from 00:00, whose keys take three values in turn, the third NULL. The late row at 00:05:30
     * rebuilds the view and roots it at 00:05, then a commit with a row of each key above that root resumes from it.
     */
    private void assertStateShape(String columns, boolean isAnchored) throws Exception {
        final String query = "SELECT ts, x, " + columns + " FROM base";
        try {
            execute("""
                    CREATE TABLE base (
                        ts TIMESTAMP, sym SYMBOL, x DOUBLE, y DOUBLE, d DECIMAL(18, 3), str STRING, ip IPv4, l LONG, i INT, dt DATE,
                        c CHAR, b BOOLEAN, g GEOHASH(4c), f FLOAT, dbl DOUBLE
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL""");
            final StringSink rows = new StringSink();
            for (int n = 0; n < 9; n++) {
                rows.put(n == 0 ? "" : ", ").put(stateShapeRow("00:0" + n, n % 3, n));
            }
            execute("INSERT INTO base VALUES " + rows);
            drainWalQueue();
            createView(query + (isAnchored ? ANCHORED_DAILY : ""));
            final String oracle = query + (isAnchored ? " WINDOW w AS (PARTITION BY sym ORDER BY ts)" : "");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                seed(job);
                commit(job, stateShapeRow("00:05:30", 0, 9));
                assertLowerRoots(job, 1, 0);
                assertCheckpointRoots(view(), """
                        2026-01-01T00:05:00.000000Z id=1 position=6
                        2026-01-01T00:08:00.000000Z id=0 position=10
                        """);
                assertViewPrintsLikePlain("v", oracle, "ts");
                // 05:30, 06, 06:30, 06:45, 07, 08 and 09 are above the lower root.
                assertResumesFrom(job, 1, 7, stateShapeRow("00:06:30", 1, 10) + ", " + stateShapeRow("00:06:45", 2, 11) + ", " + stateShapeRow("00:09", 0, 12));
                assertViewPrintsLikePlain("v", oracle, "ts");
                assertNoRefreshFaults("v");
            }
            dropViewAndBase();
        } catch (Throwable e) {
            throw new AssertionError("state shape: " + columns, e);
        }
    }

    // Every column of the view's rows against those of the plain query, as text, so equal means equal bits.
    private void assertView(String plainQuery) throws Exception {
        assertViewPrintsLikePlain("SELECT * FROM v ORDER BY ts, sym", "SELECT * FROM (" + plainQuery + ") ORDER BY ts, sym", "ts");
    }

    private void assertViewKindKeepsTheLowerRoot(ViewKind kind, String shape, JobCode steps) throws Exception {
        assertMemoryLeak(() -> {
            try {
                final String plain = kind.plainQuery();
                final String rows = "DROP PARTITION ahead".equals(shape) ? "SELECT * FROM kept UNION ALL " + plain : plain;
                createIndexedBase();
                createView(kind.query());
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    seed(job);
                    steps.run(job);
                    assertView(rows);
                    final String lateRow = "('2026-01-02T00:01:30', 'a', 0.5)";
                    if (keptCount(job) > 0 && !kind.isBounded) {
                        final LongList ladder = snapshotCheckpointLadder(view());
                        // The late row and the rows between the two roots.
                        assertResumesFrom(job, 1, ladder.getQuick(3) - ladder.getQuick(1) + 1, lateRow);
                    } else {
                        commit(job, lateRow);
                    }
                    assertView(rows);
                }
                restartLiveViewsAndRecover();
                assertRestoredFromTimeline("v");
                assertView(rows);
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    commit(job, minute(8, "9.0"));
                }
                assertView(rows);
                assertNoRefreshFaults("v");
                execute("DROP TABLE IF EXISTS kept");
                dropViewAndBase();
            } catch (Throwable e) {
                throw new AssertionError("view kind: " + kind.name + ", shape: " + shape, e);
            }
        });
    }

    private void commit(LiveViewRefreshJob job, String values) throws Exception {
        execute("INSERT INTO base VALUES " + values);
        driveRefreshToQuiescence(job);
    }

    // Commits rows the view takes up and does not flush: they stay a lead in memory until the next pass.
    private void commitPinned(LiveViewRefreshJob job, String values) throws Exception {
        execute("INSERT INTO base VALUES " + values);
        setCurrentMicros(currentMicros + 1_000_000);
        drainWalQueue();
        view().setLastFlushTimeUs(currentMicros);
        drainJob(job);
        drainWalQueue();
    }

    private void createBase(String dedupClause) throws Exception {
        execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL" + dedupClause);
    }

    private void createIndexedBase() throws Exception {
        execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL INDEX, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
        drainWalQueue();
    }

    private void createView(String query) throws Exception {
        execute("CREATE LIVE VIEW v FLUSH EVERY 100ms START FROM BEGINNING AS " + query);
    }

    private void dropViewAndBase() throws Exception {
        execute("DROP LIVE VIEW v");
        execute("DROP TABLE base");
        drainWalQueue();
    }

    // Writer rows: every stride-th index from the first one at or above lo of the given parity, below hi.
    private void insertOverlap(int lo, int hi, int stride, int parity) throws Exception {
        final int first = stride == 1 || (lo & 1) == parity ? lo : lo + 1;
        final int count = (hi - first + stride - 1) / stride;
        final String index = "(" + first + " + (x - 1) * " + stride + ")";
        execute("INSERT INTO base SELECT (" + DAY1_MICROS + " + " + index + " * 10_000)::TIMESTAMP, 's' || (" + index + " % 50),"
                + " 100 + ((" + index + " * 7_919) % 1_000) / 100.0 FROM long_sequence(" + count + ")");
    }

    /**
     * The Java heap bytes the refresh allocates from the replay's first row to the freeze of the lower root, over a
     * history of {@code rows} rows: the smallest of five rebuilds, so warm-up does not count.
     */
    private long measureRebuildAllocation(int rows) throws Exception {
        final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
        final long threadId = Thread.currentThread().threadId();
        final FilterCallback filter = new FilterCallback();
        TestLatchedCounterFunctionFactory.reset(filter);
        final long[] bytes = {0, Long.MAX_VALUE};
        // The newest row comes first, so the one root stands there and the first late row rebuilds.
        withView(STDDEV_QUERY + " WHERE test_latched_counter()", at(DAY1_MICROS + rows * 1_000_000L, "1.0"), job -> {
            execute("INSERT INTO base SELECT (" + DAY1_MICROS + " + (x - 1) * 1_000_000)::TIMESTAMP, 'a', x::DOUBLE FROM long_sequence(" + (rows - 1) + ")");
            driveRefreshToQuiescence(job);
            assertLowerRoots(job, 0, 0);
            for (int i = 0; i < 5; i++) {
                filter.on(DAY1_MICROS, () -> bytes[0] = threads.getThreadAllocatedBytes(threadId));
                hooks(job).setSimulateHeadMissLowerRootFreezeStart(() ->
                        bytes[1] = Math.min(bytes[1], threads.getThreadAllocatedBytes(threadId) - bytes[0]));
                // Each late row lies below the lower root of the one before.
                commit(job, at(DAY1_MICROS + (rows - 10 - 2 * i) * 1_000_000L + 500_000, "0.5"));
                assertLowerRoots(job, i + 1, 0);
            }
        });
        return bytes[1];
    }

    // The fixture and its late row, with the process stopped by what runs between the publications of the two roots: the
    // restart restores the head and removes what there is of the lower root.
    private void restartBetweenTheTwoRoots(JobCode stop) throws Exception {
        createBase("");
        execute("INSERT INTO base VALUES " + tenRows());
        drainWalQueue();
        createView(STDDEV_QUERY);
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            seed(job);
            hooks(job).setSimulateHeadMissLowerRootPublicationStart(() -> {
                try {
                    stop.run(job);
                } catch (RuntimeException e) {
                    throw e;
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            });
            commit(job, LATE_ROW);
            assertHeadStandsAlone(job, 1);
        }
        restartLiveViewsAndRecover();
        assertRestoredFromTimeline("v");
        Assert.assertEquals(0, view().getCheckpointRestoreCheckpointId());
        assertCheckpointRoots(view(), HEAD_ONLY_ROOT);
        Assert.assertEquals("[]", unknownSegments(view()).toString());
        assertCatalogueMatchesDisk(view());
        assertView(STDDEV_QUERY);
    }

    private void seed(LiveViewRefreshJob job) {
        driveSeedToCompletion(job, "v");
        driveRefreshToQuiescence(job);
    }

    private void withFixture(JobCode code) throws Exception {
        withView(STDDEV_QUERY, tenRows(), code);
    }

    private void withOpenView(String query, String rows, JobCode code) throws Exception {
        createBase("");
        execute("INSERT INTO base VALUES " + rows);
        drainWalQueue();
        createView(query);
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            seed(job);
            code.run(job);
        }
        dropViewAndBase();
    }

    // A view over an empty base with an indexed key, whose first commits the code makes.
    private void withOverlappedLead(String query, JobCode code) throws Exception {
        assertMemoryLeak(() -> {
            createIndexedBase();
            createView(query);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                seed(job);
                code.run(job);
            }
            dropViewAndBase();
        });
    }

    private void withView(String query, String rows, JobCode code) throws Exception {
        assertMemoryLeak(() -> withOpenView(query, rows, code));
    }

    @FunctionalInterface
    private interface JobCode {
        void run(LiveViewRefreshJob job) throws Exception;
    }

    private record ViewKind(
            String name,
            String columns,
            String window,
            boolean isLocalized,
            boolean isLocalizedOverALead,
            boolean isBounded
    ) {
        // The rows of the view kinds lie in one anchor period, where an anchored window is the unbounded one.
        private String plainQuery() {
            return "SELECT ts, sym, x, " + columns + " v FROM base" + window.replaceAll(" ANCHOR .*\\)", ")");
        }

        private String query() {
            return "SELECT ts, sym, x, " + columns + " v FROM base" + window;
        }
    }

    // Fails the next call of one file operation on the checkpoint timeline, or refuses to unlink its _timeline file.
    private static final class FaultFacade extends TestFilesFacadeImpl {
        private volatile String failingOperation;
        private volatile boolean isTimelineLocked;

        @Override
        public boolean allocate(long fd, long size) {
            return !isFailing("allocate") && super.allocate(fd, size);
        }

        @Override
        public long openRW(LPSZ name, int opts) {
            return Utf8s.containsAscii(name, LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME) && isFailing("openRW") ? -1 : super.openRW(name, opts);
        }

        @Override
        public boolean removeQuiet(LPSZ name) {
            return (!isTimelineLocked || !Utf8s.endsWithAscii(name, LiveViewCheckpointLayout.TIMELINE_FILE_NAME)) && super.removeQuiet(name);
        }

        @Override
        public int rename(LPSZ from, LPSZ to) {
            return Utf8s.containsAscii(from, LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME) && isFailing("rename") ? Files.FILES_RENAME_ERR_OTHER : super.rename(from, to);
        }

        @Override
        public boolean rmdir(Path name, boolean haltOnError) {
            return (!isTimelineLocked || !Utf8s.endsWithAscii(name, LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME)) && super.rmdir(name, haltOnError);
        }

        private boolean isFailing(String operation) {
            if (operation.equals(failingOperation)) {
                failingOperation = null;
                return true;
            }
            return false;
        }
    }

    // Passes every row, and runs an action once when the refresh reads a row at or above a timestamp.
    private static final class FilterCallback implements TestLatchedCounterFunctionFactory.Callback {
        private Runnable action;
        private long timestamp;

        @Override
        public boolean onGet(Record rec, int count) {
            final Runnable action = this.action;
            if (action != null && rec.getTimestamp(0) >= timestamp) {
                this.action = null;
                action.run();
            }
            return true;
        }

        private void on(long timestamp, Runnable action) {
            this.timestamp = timestamp;
            this.action = action;
        }
    }
}
