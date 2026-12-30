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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.lv.LiveViewCheckpointGenerationPin;
import io.questdb.cairo.lv.LiveViewCheckpointLayout;
import io.questdb.cairo.lv.LiveViewCheckpointMetaStore;
import io.questdb.cairo.lv.LiveViewCheckpointRecoveryPhase;
import io.questdb.cairo.lv.LiveViewCheckpointRepairMarker;
import io.questdb.cairo.lv.LiveViewCheckpointRepairRoute;
import io.questdb.cairo.lv.LiveViewCheckpointTimelineReader;
import io.questdb.cairo.lv.LiveViewCheckpointTimelineStoreWriter;
import io.questdb.cairo.lv.LiveViewEvent;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.lv.LiveViewRefreshStats;
import io.questdb.cairo.pool.PoolListener;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.QueryAssertion;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * Correctness suite for live views over a DEDUP-enabled base table. Such a view
 * takes the coupled, applied-reader refresh path: instead of appending the base's
 * raw (pre-dedup) WAL stream, the refresh worker reads the applied, post-dedup base
 * via a {@code TableReader} and routes any timestamp-overlap batch through the O3
 * replay machinery. See {@code LiveViewRefreshJob#drainAppliedBase}.
 * <p>
 * All tests run under the default (V1) sequencer
 * ({@code cairo.default.seq.part.txn.count = 0}), so any accidental reliance on the
 * V2-only {@code TransactionLogCursor.getTxnMinTimestamp()} would throw immediately;
 * the overlap trigger must source min ts from the base WAL-E event file instead.
 */
public class LiveViewDedupBaseTest extends AbstractLiveViewTest {
    // The daily running sum of each key over the rows the filter keeps.
    private static final String ANCHORED_DAILY_SUM = "sum(x) OVER w s FROM base WHERE x > 0 "
            + "WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')";
    // ANCHORED_DAILY_SUM in plain SQL: the day the anchor resets on is a partition key of its own.
    private static final String ANCHORED_DAILY_SUM_RECOMPUTE = "SELECT ts, sym, x, "
            + "sum(x) OVER (PARTITION BY sym, timestamp_floor('d', ts) ORDER BY ts) s FROM base WHERE x > 0 ORDER BY ts, sym";
    // The rows the item's sequence leaves: the day the base lost, the root below the departed
    // row, and the late row between them.
    private static final String DEPARTED_ROW_THEN_LATE_ROW = """
            ts\tsym\tx\ts
            2025-12-31T12:00:00.000000Z\ta\t0.5\t0.5
            2026-01-01T00:01:00.000000Z\ta\t1.5\t2.0
            2026-01-01T00:01:30.000000Z\ta\t3.0\t5.0
            """;
    // What departTheNewestRowWithTheChainDeclined leaves: the root at 00:01, the view's new
    // frontier, above the day the base lost.
    private static final String CHAIN_DECLINED_DEPARTURE_LADDER = """
            2025-12-31T12:00:00.000000Z -> 1
            2026-01-01T00:01:00.000000Z -> 2
            """;
    // The rows departTheNewestRowWithTheChainDeclined leaves the view holding.
    private static final String CHAIN_DECLINED_DEPARTURE_ROWS = """
            ts\tsym\tx\ts
            2025-12-31T12:00:00.000000Z\ta\t0.5\t0.5
            2026-01-01T00:01:00.000000Z\ta\t1.5\t2.0
            """;
    private static final String DEPARTURE_SUM = "sum(x) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)";
    // A ten-minute RANGE frame of each key over the rows the filter keeps, and its plain-SQL recompute.
    private static final String RANGE_FRAME_SUM = "sum(x) OVER (PARTITION BY sym ORDER BY ts "
            + "RANGE BETWEEN '10' MINUTE PRECEDING AND CURRENT ROW) s FROM base WHERE x > 0";
    // One upsert over the head-miss departure fixture: 00:57 to a new value, 00:58 and 00:59 out
    // of the filter.
    private static final String HEAD_MISS_KEPT_ROW_DEPARTURE = "('2026-01-01T00:57:00.000000Z', 'a', 5.0), "
            + "('2026-01-01T00:58:00.000000Z', 'a', -1.0), ('2026-01-01T00:59:00.000000Z', 'a', -1.0)";
    // What HEAD_MISS_KEPT_ROW_DEPARTURE leaves: the kept row's one-minute frame holds 00:56 too.
    private static final String HEAD_MISS_KEPT_ROW_DEPARTURE_ROWS = headMissDepartureRows(true, 56)
            + "2026-01-01T00:57:00.000000Z\ta\t5.0\t6.0\n";
    private static final String SINGLE_DEPARTURE_FORWARD_ROW = "('2026-01-01T00:05:00.000000Z', 'a', 4.5)";
    // What the single-departure shape leaves: a root at the row that became the frontier.
    private static final String SINGLE_DEPARTURE_LADDER = """
            2025-12-31T12:00:00.000000Z -> 1
            2026-01-01T00:01:00.000000Z -> 2
            2026-01-01T00:02:00.000000Z -> 3
            """;

    // Pin the test clock below all test data before each test. A non-SEED view's
    // lower bound is the CREATE wall-clock moment, and the forward-append refresh path
    // drops rows below it. The test data is timestamped in the past, so without a
    // pinned clock every row would be dropped as pre-CREATE.
    @Before
    public void pinClockBelowTestData() {
        setCurrentMicros(0L);
    }

    @Test
    public void testAdditiveSameTimestampAcrossCommitsStaysCorrect() throws Exception {
        // Many keys share one ts across separate commits: each later commit's minTs
        // equals the frontier. The applied-reader path would over-trigger a replay here;
        // Phase 2a proves the range clean (no dedup) and takes the cheap raw-WAL append
        // instead. Assert both correctness and that the clean raw-WAL path engaged.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, val INT, ts TIMESTAMP, g SYMBOL) " +
                    "TIMESTAMP(ts) PARTITION BY HOUR WAL DEDUP UPSERT KEYS(ts, sym)");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS " +
                    "SELECT sym, val, ts, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1_000_000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO base (sym, val, ts) VALUES ('a', 10, '2026-01-01T00:00:01.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();

                setCurrentMicros(2_000_000L);
                execute("INSERT INTO base (sym, val, ts) VALUES ('b', 20, '2026-01-01T00:00:01.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();

                setCurrentMicros(4_000_000L);
                execute("INSERT INTO base (sym, val, ts) VALUES ('c', 30, '2026-01-01T00:00:01.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();

                LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(instance);
                // With no dedup in any commit, the additive same-ts commits route through
                // the cheap raw-WAL path (pre-Phase-2a every one of them would have replayed).
                Assert.assertTrue(
                        "additive same-ts commits must take the cheap raw-WAL path, not replay",
                        instance.getDedupRawWalCleanCycles() > 0
                );
            }
            assertQuery("SELECT sym, val, ts FROM lv ORDER BY sym")
                    .noLeakCheck()
                    .expectSize()
                    .returns("sym\tval\tts\n" +
                            "a\t10\t2026-01-01T00:00:01.000000Z\n" +
                            "b\t20\t2026-01-01T00:00:01.000000Z\n" +
                            "c\t30\t2026-01-01T00:00:01.000000Z\n");
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testAlterDedupEnableDisableFlipsCadence() throws Exception {
        // Create over a NON-dedup base (lead-eligible), leave an un-flushed lead, then
        // ALTER ... DEDUP ENABLE. The first coupled cycle must reconcile the stale lead
        // by rebuilding from the applied base, and a frontier-ts duplicate must
        // collapse. Then DISABLE and confirm a later forward row still appends.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, val INT, ts TIMESTAMP, g SYMBOL) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s IN MEMORY 30m START FROM NOW AS " +
                    "SELECT sym, val, ts, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1_000_000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // Batch 1: flushed to disk (first flush).
                execute("INSERT INTO base (sym, val, ts) VALUES " +
                        "('a', 10, '2026-01-01T00:00:01.000000Z'), " +
                        "('a', 20, '2026-01-01T00:00:02.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();

                // Batch 2 within FLUSH EVERY (clock still 0): stays as an un-flushed lead.
                execute("INSERT INTO base (sym, val, ts) VALUES " +
                        "('a', 25, '2026-01-01T00:00:03.000000Z'), " +
                        "('a', 35, '2026-01-01T00:00:04.000000Z')");
                drainWalQueue();
                drainJob(job);

                // Enable dedup: the view must flip to the coupled path next cycle.
                execute("ALTER TABLE base DEDUP ENABLE UPSERT KEYS(ts, sym)");
                drainWalQueue();

                // A dedup replacement at the frontier ts=02 (val 20 -> 99). The first
                // coupled cycle resumes from the disk point, sees the pending lead
                // commits at/below the frontier, replays, and drops the stale lead.
                setCurrentMicros(2_000_000L);
                execute("INSERT INTO base (sym, val, ts) VALUES ('a', 99, '2026-01-01T00:00:02.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();
            }
            assertQuery("SELECT sym, val, ts, rn FROM lv ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("sym\tval\tts\trn\n" +
                            "a\t10\t2026-01-01T00:00:01.000000Z\t1\n" +
                            "a\t99\t2026-01-01T00:00:02.000000Z\t2\n" +
                            "a\t25\t2026-01-01T00:00:03.000000Z\t3\n" +
                            "a\t35\t2026-01-01T00:00:04.000000Z\t4\n");

            // Disable dedup and confirm the view returns to normal forward appending.
            // Let the structural DISABLE commit settle in its own cycle before the
            // data insert, so the two do not share a single lead-drain range.
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("ALTER TABLE base DEDUP DISABLE");
                drainWalQueue();
                setCurrentMicros(4_000_000L);
                drainJob(job);
                drainWalQueue();

                setCurrentMicros(6_000_000L);
                execute("INSERT INTO base (sym, val, ts) VALUES ('a', 50, '2026-01-01T00:00:05.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();
            }
            assertQuery("SELECT sym, val, ts FROM lv ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("sym\tval\tts\n" +
                            "a\t10\t2026-01-01T00:00:01.000000Z\n" +
                            "a\t99\t2026-01-01T00:00:02.000000Z\n" +
                            "a\t25\t2026-01-01T00:00:03.000000Z\n" +
                            "a\t35\t2026-01-01T00:00:04.000000Z\n" +
                            "a\t50\t2026-01-01T00:00:05.000000Z\n");
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testAnchoredWindowReplayOverDedupBase() throws Exception {
        // Anchored window (a per-hour cumulative sum that resets at each anchor
        // bucket) over a dedup base. A below-frontier dedup replacement inside the
        // FIRST hour bucket routes through the O3 replay, which must restore the
        // anchor-map state and recompute only that bucket's downstream sums while the
        // SECOND bucket (a different anchor value) stays untouched. This exercises the
        // anchor-map snapshot/restore contract on the coupled dedup path, distinct
        // from the un-anchored cumulative/row_number tests.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, val DOUBLE, ts TIMESTAMP) " +
                    "TIMESTAMP(ts) PARTITION BY HOUR WAL DEDUP UPSERT KEYS(ts, sym)");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS SELECT sym, val, ts, " +
                    "sum(val) OVER w AS cum FROM base " +
                    "WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1h', ts))");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // Bucket 00:00 -> cum 10, 30; bucket 01:00 (anchor reset) -> cum 30, 70.
                execute("INSERT INTO base (sym, val, ts) VALUES " +
                        "('a', 10.0, '2026-01-01T00:00:01.000000Z'), " +
                        "('a', 20.0, '2026-01-01T00:30:00.000000Z'), " +
                        "('a', 30.0, '2026-01-01T01:00:01.000000Z'), " +
                        "('a', 40.0, '2026-01-01T01:30:00.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();

                // Replace the mid-bucket row ts=00:30 (below the frontier ts=01:30):
                // val 20 -> 200. Only bucket 00:00 recomputes (cum 10, 210); the
                // anchor reset keeps bucket 01:00 at 30, 70.
                setCurrentMicros(2_000_000L);
                execute("INSERT INTO base (sym, val, ts) VALUES ('a', 200.0, '2026-01-01T00:30:00.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();
            }
            assertQuery("SELECT sym, val, ts, cum FROM lv ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("sym\tval\tts\tcum\n" +
                            "a\t10.0\t2026-01-01T00:00:01.000000Z\t10.0\n" +
                            "a\t200.0\t2026-01-01T00:30:00.000000Z\t210.0\n" +
                            "a\t30.0\t2026-01-01T01:00:01.000000Z\t30.0\n" +
                            "a\t40.0\t2026-01-01T01:30:00.000000Z\t70.0\n");
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testAnUpsertMovingEveryNewestRowOutOfTheFilterOverALostDayRestoresRetainedRows() throws Exception {
        assertAnUpsertMovingEveryNewestRowOutOfTheFilterOverALostDayRestoresRetainedRows("-1.0");
    }

    @Test
    public void testASecondZeroRowDepartureSealsTheLowerFrontier() throws Exception {
        // The item's upsert over the lost day seals the frontier 00:56, then a second upsert moves
        // 00:55 and 00:56 out of the filter too. Its rebuild re-versions the root it sealed at
        // 00:56, warms the new frontier 00:54's frame from 00:53, truncates that root and seals
        // 00:54, and every restart restores over the lost day.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1_000_000);
        assertMemoryLeak(() -> {
            createHeadMissDepartureView("TIMESTAMP");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                commitMinuteBatchesOverTheLostDay(job);
                assertZeroRowDepartureSealsTheFrontier(
                        job,
                        () -> execute("INSERT INTO base VALUES " + minuteRowsOfA(57, 59, "-1.0")),
                        "2026-01-01T00:56:00.000000Z",
                        FRONTIER_STATE_WARM_UP,
                        1,
                        6,
                        3,
                        false,
                        """
                                2025-12-31T23:55:00.000000Z -> 1
                                2026-01-01T00:56:00.000000Z -> 58
                                """
                );
                assertZeroRowDepartureSealsTheFrontier(
                        job,
                        () -> execute("INSERT INTO base VALUES " + minuteRowsOfA(55, 56, "-1.0")),
                        "2026-01-01T00:54:00.000000Z",
                        FRONTIER_STATE_WARM_UP,
                        1,
                        // The replay reads 00:54 to 00:59, the warm-up 00:53 and 00:54.
                        8,
                        3,
                        false,
                        """
                                2025-12-31T23:55:00.000000Z -> 1
                                2026-01-01T00:54:00.000000Z -> 56
                                """
                );
            }
            final String rows = headMissDepartureRows(true, 54);
            assertDepartureRows(rows);
            assertTieAtTheFrontierFoldsOntoTheRestoredRoot(
                    rows,
                    "('2026-01-01T00:54:00.000000Z', 'a', 2.0)",
                    headMissDepartureRows(true, 53) + "2026-01-01T00:54:00.000000Z\ta\t2.0\t3.0\n"
            );
        });
    }

    @Test
    public void testAnUpsertMovingEveryNewestRowOutOfTheFilterAtTheEpochRestores() throws Exception {
        // The item's upsert over a base whose rows start at the epoch and lost nothing: the newest
        // root below the frontier, 00:30, sits below its frame, so the rebuild warms the frame from
        // 00:55, truncates the root at 00:59 the splice kept and seals 00:56 above the root at
        // 00:30.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1_000_000);
        assertMemoryLeak(() -> {
            createHeadMissDepartureView("TIMESTAMP");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                commitDeparture(job, atTheEpoch(minuteRowsOfA(0, 30, "1.0")));
                setCurrentMicros(currentMicros + DURATION_CADENCE_ELAPSED_MICROS);
                commitDeparture(job, atTheEpoch(minuteRowsOfA(31, 59, "1.0")));
                assertDepartureLadder("""
                        1970-01-01T00:30:00.000000Z -> 31
                        1970-01-01T00:59:00.000000Z -> 60
                        """);
                assertZeroRowDepartureSealsTheFrontier(
                        job,
                        () -> execute("INSERT INTO base VALUES " + atTheEpoch(minuteRowsOfA(57, 59, "-1.0"))),
                        "1970-01-01T00:56:00.000000Z",
                        FRONTIER_STATE_WARM_UP,
                        1,
                        // The replay reads 00:56 and the three upserted rows, the warm-up 00:55 and 00:56.
                        6,
                        3,
                        false,
                        """
                                1970-01-01T00:30:00.000000Z -> 31
                                1970-01-01T00:56:00.000000Z -> 57
                                """
                );
            }
            final String rows = atTheEpoch(headMissDepartureRows(false, 56));
            assertDepartureRows(rows);
            assertTieAtTheFrontierFoldsOntoTheRestoredRoot(
                    rows,
                    "('1970-01-01T00:56:00.000000Z', 'a', 2.0)",
                    atTheEpoch(headMissDepartureRows(false, 55)) + "1970-01-01T00:56:00.000000Z\ta\t2.0\t3.0\n"
            );
        });
    }

    @Test
    public void testAnUpsertMovingEveryNewestRowOutOfTheFilterInNanosRestores() throws Exception {
        // The item's upsert over a base with nanosecond timestamps: the frame floor, the frontier
        // and the seal work in the base's unit, and the derivation's log line prints them as the
        // base's dates.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1_000_000);
        assertMemoryLeak(() -> {
            createHeadMissDepartureView("TIMESTAMP_NS");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                commitNanosMinuteBatchesOverTheLostDay(job, "");
                final LiveViewEventRecorder events = new LiveViewEventRecorder();
                events.start();
                try {
                    assertZeroRowDepartureSealsTheFrontier(
                            job,
                            () -> execute("INSERT INTO base VALUES " + minuteRowsOfA(57, 59, "-1.0")),
                            "2026-01-01T00:56:00.000000000Z",
                            FRONTIER_STATE_WARM_UP,
                            1,
                            // The replay reads 00:56 and the three upserted rows, the warm-up 00:55 and 00:56.
                            6,
                            3,
                            false,
                            """
                                    2025-12-31T23:55:00.000000000Z -> 1
                                    2026-01-01T00:56:00.000000000Z -> 58
                                    """
                    );
                    events.assertLogged(LiveViewEvent.O3_HEAD_MISS_FRONTIER_STATE_DERIVED, "[view=lv, frontier=2026-01-01T00:56:00.000000000Z, "
                            + "floor=2026-01-01T00:55:00.000000000Z, openBelow=false, route=warm-up, rootMaxTs=2025-12-31T23:55:00.000000000Z, rows=2]");
                } finally {
                    events.stop();
                }
            }
            final String rows = inNanos(headMissDepartureRows(true, 56));
            assertDepartureRows(rows);
            assertTieAtTheFrontierFoldsOntoTheRestoredRoot(
                    rows,
                    "('2026-01-01T00:56:00.000000000Z', 'a', 2.0)",
                    inNanos(headMissDepartureRows(true, 55)) + "2026-01-01T00:56:00.000000000Z\ta\t2.0\t3.0\n"
            );
        });
    }

    @Test
    public void testAnUpsertMovingEveryNewestRowOutOfTheFilterOneNanoBelowItsOutputFloorRestores() throws Exception {
        // As above, with a row one nanosecond below the departed rows: the new frontier sits one
        // tick below the output floor 00:57, so its frame floor 00:55:59.999999999 sits one tick
        // below the replay's, and the rebuild folds the frame from there - 00:56 and the frontier -
        // rather than taking the replay's state.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1_000_000);
        assertMemoryLeak(() -> {
            createHeadMissDepartureView("TIMESTAMP_NS");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                commitNanosMinuteBatchesOverTheLostDay(job, ", ('2026-01-01T00:56:59.999999999Z', 'a', 1.0)");
                final LiveViewEventRecorder events = new LiveViewEventRecorder();
                events.start();
                try {
                    assertZeroRowDepartureSealsTheFrontier(
                            job,
                            () -> execute("INSERT INTO base VALUES " + minuteRowsOfA(57, 59, "-1.0")),
                            "2026-01-01T00:56:59.999999999Z",
                            FRONTIER_STATE_WARM_UP,
                            1,
                            // The replay reads 00:56, the frontier and the three upserted rows, the
                            // warm-up 00:56 and the frontier.
                            7,
                            3,
                            false,
                            """
                                    2025-12-31T23:55:00.000000000Z -> 1
                                    2026-01-01T00:56:59.999999999Z -> 59
                                    """
                    );
                    events.assertLogged(LiveViewEvent.O3_HEAD_MISS_FRONTIER_STATE_DERIVED, "[view=lv, frontier=2026-01-01T00:56:59.999999999Z, "
                            + "floor=2026-01-01T00:55:59.999999999Z, openBelow=false, route=warm-up, rootMaxTs=2025-12-31T23:55:00.000000000Z, rows=2]");
                } finally {
                    events.stop();
                }
            }
            final String rows = inNanos(headMissDepartureRows(true, 56)) + "2026-01-01T00:56:59.999999999Z\ta\t1.0\t2.0\n";
            assertDepartureRows(rows);
            assertTieAtTheFrontierFoldsOntoTheRestoredRoot(
                    rows,
                    "('2026-01-01T00:56:59.999999999Z', 'a', 2.0)",
                    inNanos(headMissDepartureRows(true, 56)) + "2026-01-01T00:56:59.999999999Z\ta\t2.0\t3.0\n"
            );
        });
    }

    @Test
    public void testAnUpsertMovingEveryNewestRowToNullOverALostDayRestoresRetainedRows() throws Exception {
        assertAnUpsertMovingEveryNewestRowOutOfTheFilterOverALostDayRestoresRetainedRows("NULL");
    }

    @Test
    public void testAnUpsertMovingEveryNewestRowToZeroOverALostDayRestoresRetainedRows() throws Exception {
        assertAnUpsertMovingEveryNewestRowOutOfTheFilterOverALostDayRestoresRetainedRows("0.0");
    }

    @Test
    public void testANewKeyAtTheFrontierFoldsOntoTheSealedFrontierStateThroughTheRawWalDrain() throws Exception {
        assertANewKeyAtTheFrontierFoldsOntoTheSealedFrontierState(true);
    }

    @Test
    public void testANewKeyAtTheFrontierOfAnIntactBaseFoldsOntoTheSealedFrontierState() throws Exception {
        assertANewKeyAtTheFrontierFoldsOntoTheSealedFrontierState(false);
    }

    @Test
    public void testAnUpsertMovingTheNewestRowOfOneKeyTiedAtTheFrontierKeepsTheSplice() throws Exception {
        // Two keys share the newest timestamp and one of them leaves the filter. The other keeps
        // the frontier where the spliced root sits, so the rebuild's output reaches that root and
        // nothing is truncated: the seal only re-stamps it.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1_000_000);
        assertMemoryLeak(() -> {
            createHeadMissDepartureView("TIMESTAMP");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                commitDeparture(job, "('2025-12-31T23:55:00.000000Z', 'a', 0.5)");
                execute("ALTER TABLE base DROP PARTITION LIST '2025-12-31'");
                drainWalQueue();
                driveRefreshToQuiescence(job);
                commitDeparture(job, minuteRowsOfA(0, 30, "1.0"));
                setCurrentMicros(currentMicros + DURATION_CADENCE_ELAPSED_MICROS);
                commitDeparture(job, minuteRowsOfA(31, 59, "1.0") + ", ('2026-01-01T00:59:00.000000Z', 'b', 1.0)");
                assertDepartureLadder("""
                        2025-12-31T23:55:00.000000Z -> 1
                        2026-01-01T00:59:00.000000Z -> 62
                        """);
                final long generationBefore = departureGeneration();
                final long headMissRepairsBefore = countHeadMissRepairs(job);
                commitDeparture(job, "('2026-01-01T00:59:00.000000Z', 'a', -1.0)");
                Assert.assertEquals("the head-miss rebuild repairs the departure", headMissRepairsBefore + 1, countHeadMissRepairs(job));
                Assert.assertEquals(0, job.getStatsForTest().get(LiveViewRefreshStats.HEAD_MISS_SPLICE_FRONTIER_TRUNCATE_COUNT));
                Assert.assertEquals("the splice alone, the seal re-stamps", generationBefore + 1, departureGeneration());
                assertDepartureLadder("""
                        2025-12-31T23:55:00.000000Z -> 1
                        2026-01-01T00:59:00.000000Z -> 61
                        """);
            }
            final String rows = headMissDepartureRows(true, 58) + "2026-01-01T00:59:00.000000Z\tb\t1.0\t1.0\n";
            assertDepartureRows(rows);
            assertNoRefreshFaults("lv");
            for (int restart = 0; restart < 2; restart++) {
                restartLiveViewsAndRecover();
                assertDepartureRestored(rows);
            }
        });
    }

    @Test
    public void testAnUpsertMovingTheNewestRowsOfOneDayOutOfTheFilterRestoresRetainedRows() throws Exception {
        // The departed rows are all the next day holds, so the kept row, the new frontier, sits on
        // the day below them: the truncate at the frontier drops the root of the emptied day.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1_000_000);
        assertMemoryLeak(() -> {
            createHeadMissDepartureView("TIMESTAMP");
            final StringSink firstBatch = new StringSink();
            final StringSink secondBatch = new StringSink();
            final StringSink rows = new StringSink();
            rows.put("ts\tsym\tx\ts\n2025-12-31T23:55:00.000000Z\ta\t0.5\t0.5\n");
            for (int minute = 0; minute <= 59; minute++) {
                final String ts = "2026-01-01T23:" + (minute < 10 ? "0" : "") + minute + ":00.000000Z";
                final StringSink batch = minute <= 30 ? firstBatch : secondBatch;
                batch.put(batch.length() > 0 ? ", " : "").put("('").put(ts).put("', 'a', 1.0)");
                if (minute < 59) {
                    rows.put(ts).put("\ta\t1.0\t").put(minute == 0 ? "1.0" : "2.0").put('\n');
                }
            }
            rows.put("2026-01-01T23:59:00.000000Z\ta\t5.0\t6.0\n");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                commitDeparture(job, "('2025-12-31T23:55:00.000000Z', 'a', 0.5)");
                execute("ALTER TABLE base DROP PARTITION LIST '2025-12-31'");
                drainWalQueue();
                driveRefreshToQuiescence(job);
                commitDeparture(job, firstBatch.toString());
                setCurrentMicros(currentMicros + DURATION_CADENCE_ELAPSED_MICROS);
                commitDeparture(job, secondBatch + ", ('2026-01-02T00:00:00.000000Z', 'a', 1.0), ('2026-01-02T00:01:00.000000Z', 'a', 1.0)");
                assertDepartureLadder("""
                        2025-12-31T23:55:00.000000Z -> 1
                        2026-01-02T00:01:00.000000Z -> 63
                        """);
                final long headMissRepairsBefore = countHeadMissRepairs(job);
                commitDeparture(
                        job,
                        "('2026-01-01T23:59:00.000000Z', 'a', 5.0), ('2026-01-02T00:00:00.000000Z', 'a', -1.0), ('2026-01-02T00:01:00.000000Z', 'a', -1.0)"
                );
                Assert.assertEquals("the head-miss rebuild repairs the departure", headMissRepairsBefore + 1, countHeadMissRepairs(job));
                Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.HEAD_MISS_SPLICE_FRONTIER_TRUNCATE_COUNT));
                assertDepartureLadder("""
                        2025-12-31T23:55:00.000000Z -> 1
                        2026-01-01T23:59:00.000000Z -> 61
                        """);
            }
            assertDepartureRows(rows.toString());
            assertNoRefreshFaults("lv");
            for (int restart = 0; restart < 2; restart++) {
                restartLiveViewsAndRecover();
                assertDepartureRestored(rows.toString());
            }
        });
    }

    @Test
    public void testAnUpsertMovingTheNewestRowsOutOfTheFilterAtNullRestoresRetainedRows() throws Exception {
        assertNewestRowsLeavingTheFilterRestore("NULL");
    }

    @Test
    public void testAnUpsertMovingTheNewestRowsOutOfTheFilterAtTheEpochRestoresRetainedRows() throws Exception {
        // The minute shape in the first hour of the epoch, so the truncate at the new frontier
        // floors a few minutes above the smallest designated timestamp.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1_000_000);
        assertMemoryLeak(() -> {
            createHeadMissDepartureView("TIMESTAMP");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                commitDeparture(job, minuteRowsOfA(0, 30, "1.0").replace("2026-01-01", "1970-01-01"));
                setCurrentMicros(currentMicros + DURATION_CADENCE_ELAPSED_MICROS);
                commitDeparture(job, minuteRowsOfA(31, 59, "1.0").replace("2026-01-01", "1970-01-01"));
                assertDepartureLadder("""
                        1970-01-01T00:30:00.000000Z -> 31
                        1970-01-01T00:59:00.000000Z -> 60
                        """);
                final long headMissRepairsBefore = countHeadMissRepairs(job);
                commitDeparture(
                        job,
                        "('1970-01-01T00:57:00.000000Z', 'a', 5.0), ('1970-01-01T00:58:00.000000Z', 'a', -1.0), ('1970-01-01T00:59:00.000000Z', 'a', -1.0)"
                );
                Assert.assertEquals("the head-miss rebuild repairs the departure", headMissRepairsBefore + 1, countHeadMissRepairs(job));
                Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.HEAD_MISS_SPLICE_FRONTIER_TRUNCATE_COUNT));
                assertDepartureLadder("""
                        1970-01-01T00:30:00.000000Z -> 31
                        1970-01-01T00:57:00.000000Z -> 58
                        """);
            }
            final String rows = (headMissDepartureRows(false, 56) + "2026-01-01T00:57:00.000000Z\ta\t5.0\t6.0\n")
                    .replace("2026-01-01", "1970-01-01");
            assertDepartureRows(rows);
            assertNoRefreshFaults("lv");
            for (int restart = 0; restart < 2; restart++) {
                restartLiveViewsAndRecover();
                assertDepartureRestored(rows);
            }
        });
    }

    @Test
    public void testAnUpsertMovingTheNewestRowsOutOfTheFilterAtZeroRestoresRetainedRows() throws Exception {
        assertNewestRowsLeavingTheFilterRestore("0.0");
    }

    @Test
    public void testAnUpsertMovingTheNewestRowsOutOfTheFilterOverTenThousandKeysRestores() throws Exception {
        // Ten thousand keys hold a row each an hour below the departure, so the seal at the new
        // frontier freezes a runtime over that many keys' expired frames. The base lost nothing,
        // so the view gives what a recompute gives.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1_000_000);
        assertMemoryLeak(() -> {
            createHeadMissDepartureView("TIMESTAMP");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                commitDeparture(job, "('2025-12-31T23:55:00.000000Z', 'a', 0.5)");
                execute("INSERT INTO base SELECT '2025-12-31T23:56:00.000000Z'::timestamp + x, 'k' || x, 1.0 FROM long_sequence(10_000)");
                drainWalQueue();
                driveRefreshToQuiescence(job);
                commitDeparture(job, minuteRowsOfA(0, 30, "1.0"));
                setCurrentMicros(currentMicros + DURATION_CADENCE_ELAPSED_MICROS);
                commitDeparture(job, minuteRowsOfA(31, 59, "1.0"));
                final long headMissRepairsBefore = countHeadMissRepairs(job);
                commitDeparture(
                        job,
                        "('2026-01-01T00:57:00.000000Z', 'a', 5.0), ('2026-01-01T00:58:00.000000Z', 'a', -1.0), ('2026-01-01T00:59:00.000000Z', 'a', -1.0)"
                );
                Assert.assertEquals("the head-miss rebuild repairs the departure", headMissRepairsBefore + 1, countHeadMissRepairs(job));
                Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.HEAD_MISS_SPLICE_FRONTIER_TRUNCATE_COUNT));
                final LongList ladder = snapshotCheckpointLadder(departureView());
                Assert.assertEquals(ts("2026-01-01T00:57:00.000000Z"), ladder.getQuick(ladder.size() - 2));
                Assert.assertEquals(10_059, ladder.getQuick(ladder.size() - 1));
            }
            assertHeadMissDepartureMatchesRecompute();
            for (int restart = 0; restart < 2; restart++) {
                restartLiveViewsAndRecover();
                assertRestoredFromTimeline("lv");
                assertHeadMissDepartureMatchesRecompute();
            }
        });
    }

    @Test
    public void testAnUpsertMovingTheNewestRowsOutOfTheFilterRestoresRetainedRows() throws Exception {
        assertNewestRowsLeavingTheFilterRestore("-1.0");
    }

    @Test
    public void testAnUpsertMovingTheNewestRowsOutOfTheFilterThenABaseColumnAddedRestoresTheRuntimeInPlace() throws Exception {
        // An unreferenced ADD COLUMN between the departure and the next late row drifts the
        // compiled plan, and the drift recovery restores the runtime from the root the departure
        // sealed at the new frontier. A root above the frontier would fail that restore's row
        // count and rebuild the view from a base that lost a day of its rows.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1_000_000);
        final LiveViewEventRecorder events = new LiveViewEventRecorder();
        events.start();
        try {
            assertMemoryLeak(() -> {
                createHeadMissDepartureView("TIMESTAMP");
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    driveSeedToCompletion(job, "lv");
                    commitMinuteBatchesOverTheLostDay(job);
                    commitDeparture(job, HEAD_MISS_KEPT_ROW_DEPARTURE);
                    execute("ALTER TABLE base ADD COLUMN extra INT");
                    drainWalQueue();
                    commitDeparture(job, "('2026-01-01T00:56:30.000000Z', 'a', 3.0, NULL)");
                }
                final LiveViewInstance instance = departureView();
                events.assertLogged(LiveViewEvent.RUNTIME_RESTORED, "[view=lv, cause=base table metadata change");
                Assert.assertEquals(1, instance.getCheckpointRuntimeRestores());
                Assert.assertEquals("the restore must not fall back to a rebuild", 0, instance.getCheckpointRebuildAttempts());
                Assert.assertEquals("the drift is the one fault", 1, instance.getRefreshFaultCount());
                Assert.assertFalse(instance.isCheckpointRecoveryBlocked());
                // The late row's frame holds 00:56, and the kept row's holds the late row too.
                final String rows = headMissDepartureRows(true, 56) + """
                        2026-01-01T00:56:30.000000Z\ta\t3.0\t4.0
                        2026-01-01T00:57:00.000000Z\ta\t5.0\t9.0
                        """;
                assertDepartureRows(rows);
                for (int restart = 0; restart < 2; restart++) {
                    restartLiveViewsAndRecover();
                    assertDepartureRestored(rows);
                }
            });
        } finally {
            events.stop();
        }
    }

    @Test
    public void testAnUpsertMovingTheNewestRowsOutOfTheFilterThenABaseTruncateRestores() throws Exception {
        // TRUNCATE removes the base rows, which the view walks past keeping its own: a restart
        // after it restores them from the root the departure sealed at the new frontier.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1_000_000);
        assertMemoryLeak(() -> {
            createHeadMissDepartureView("TIMESTAMP");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                commitMinuteBatchesOverTheLostDay(job);
                commitDeparture(job, HEAD_MISS_KEPT_ROW_DEPARTURE);
                execute("TRUNCATE TABLE base");
                drainWalQueue();
                driveRefreshToQuiescence(job);
            }
            assertDepartureRows(HEAD_MISS_KEPT_ROW_DEPARTURE_ROWS);
            assertNoRefreshFaults("lv");
            for (int restart = 0; restart < 2; restart++) {
                restartLiveViewsAndRecover();
                assertDepartureRestored(HEAD_MISS_KEPT_ROW_DEPARTURE_ROWS);
            }
        });
    }

    @Test
    public void testAnUpsertMovingTheNewestRowsOutOfTheFilterThenDropLiveViewReleasesEverything() throws Exception {
        // The view goes right after the departure that truncated its timeline and sealed the new
        // frontier: the drop leaves nothing open, and the base stays usable, holding the minute
        // rows the upsert rewrote rather than removed.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1_000_000);
        assertMemoryLeak(() -> {
            createHeadMissDepartureView("TIMESTAMP");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                commitMinuteBatchesOverTheLostDay(job);
                commitDeparture(job, HEAD_MISS_KEPT_ROW_DEPARTURE);
                Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.HEAD_MISS_SPLICE_FRONTIER_TRUNCATE_COUNT));
                execute("DROP LIVE VIEW lv");
                drainWalQueue();
                driveRefreshToQuiescence(job);
            }
            Assert.assertNull(engine.getLiveViewRegistry().getViewInstance("lv"));
            assertQuery("SELECT count() FROM base")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n60\n");
        });
    }

    @Test
    public void testAnUpsertMovingTheRowAtTheLargestMicrosecondTimestampOutOfTheFilterRestores() throws Exception {
        // The departed row sits at the largest designated timestamp a microsecond table takes,
        // so the truncate at the new frontier floors at that timestamp exactly.
        assertRowAtTheLargestTimestampLeavingTheFilterRestores(
                "TIMESTAMP",
                "9999-12-30T23:55:00.000000Z",
                "9999-12-31T23:",
                ":00.000000Z",
                "9999-12-31T23:59:59.999998Z",
                "9999-12-31T23:59:59.999999Z",
                AfterLargestTimestampDeparture.NOTHING
        );
    }

    @Test
    public void testAnUpsertMovingTheRowAtTheLargestMicrosecondTimestampOutOfTheFilterThenThreeFailedPublicationsSealNothingAboveIt() throws Exception {
        // The departure leaves the newest timestamp the view has seen one microsecond above the
        // newest row it holds, and publications failing past the seal's pause clear the head over
        // it. Each cycle without rows past the seal cooldown asks for a first root at that
        // timestamp, and the seal declines it.
        assertRowAtTheLargestTimestampLeavingTheFilterRestores(
                "TIMESTAMP",
                "9999-12-30T23:55:00.000000Z",
                "9999-12-31T23:",
                ":00.000000Z",
                "9999-12-31T23:59:59.999998Z",
                "9999-12-31T23:59:59.999999Z",
                AfterLargestTimestampDeparture.FAILED_PUBLICATIONS
        );
    }

    @Test
    public void testAnUpsertMovingTheRowAtTheLargestMicrosecondTimestampOutOfTheFilterThenACycleWithoutRowsRestores() throws Exception {
        // The departure leaves the newest timestamp the view has seen one microsecond above the
        // newest row it holds. A cycle without rows past the cadence moves the head on the root
        // at that row and seals nothing at the timestamp above it.
        assertRowAtTheLargestTimestampLeavingTheFilterRestores(
                "TIMESTAMP",
                "9999-12-30T23:55:00.000000Z",
                "9999-12-31T23:",
                ":00.000000Z",
                "9999-12-31T23:59:59.999998Z",
                "9999-12-31T23:59:59.999999Z",
                AfterLargestTimestampDeparture.CYCLE_WITHOUT_ROWS
        );
    }

    @Test
    public void testAnUpsertMovingTheRowAtTheLargestNanosecondTimestampOutOfTheFilterRestores() throws Exception {
        assertRowAtTheLargestTimestampLeavingTheFilterRestores(
                "TIMESTAMP_NS",
                "2261-12-30T23:55:00.000000000Z",
                "2261-12-31T23:",
                ":00.000000000Z",
                "2261-12-31T23:59:59.999999998Z",
                "2261-12-31T23:59:59.999999999Z",
                AfterLargestTimestampDeparture.NOTHING
        );
    }

    @Test
    public void testAnUpsertMovingTheRowAtTheLargestNanosecondTimestampOutOfTheFilterThenThreeFailedPublicationsSealNothingAboveIt() throws Exception {
        // As above, one nanosecond above the newest row the view holds: a microsecond reading of
        // the two timestamps would take them for one and seal a root at the departed row.
        assertRowAtTheLargestTimestampLeavingTheFilterRestores(
                "TIMESTAMP_NS",
                "2261-12-30T23:55:00.000000000Z",
                "2261-12-31T23:",
                ":00.000000000Z",
                "2261-12-31T23:59:59.999999998Z",
                "2261-12-31T23:59:59.999999999Z",
                AfterLargestTimestampDeparture.FAILED_PUBLICATIONS
        );
    }

    @Test
    public void testAnUpsertMovingTheRowAtTheLargestNanosecondTimestampOutOfTheFilterThenACycleWithoutRowsRestores() throws Exception {
        // As above, one nanosecond above the newest row the view holds.
        assertRowAtTheLargestTimestampLeavingTheFilterRestores(
                "TIMESTAMP_NS",
                "2261-12-30T23:55:00.000000000Z",
                "2261-12-31T23:",
                ":00.000000000Z",
                "2261-12-31T23:59:59.999999998Z",
                "2261-12-31T23:59:59.999999999Z",
                AfterLargestTimestampDeparture.CYCLE_WITHOUT_ROWS
        );
    }

    @Test(timeout = 120_000)
    public void testAppliedBaseDrainDefersOnApplyLagInsteadOfDeadlocking() throws Exception {
        // Cooperative apply-lag handoff on the coupled dedup path (regression for
        // M-1). When the base sequencer head advances past the applied reader, the
        // drainAppliedBase gate must NOT block-spin in waitForApply waiting for the
        // apply: on the single-threaded refresh/drain model the same worker has to
        // advance that apply, so spinning deadlocks (and with the flush clock frozen
        // the retry budget never trips); with a live clock a sustained-lag streak
        // instead ticks the flush-retry budget to exhaustion and durably invalidates
        // the view. ensureBaseApplied now peeks the applied seqTxn BEFORE pinning the
        // scan reader and throws a cooperative signal that unwinds the cycle untouched
        // - no watermark advance, no retry-budget tick, no invalidation - and the next
        // tick converges once the base apply lands.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, val INT, ts TIMESTAMP, g SYMBOL) " +
                    "TIMESTAMP(ts) PARTITION BY HOUR WAL DEDUP UPSERT KEYS(ts, sym)");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS " +
                    "SELECT sym, val, ts, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1_000_000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // Seed and fully refresh an initial row so the coupled path has an
                // established frontier and watermarks.
                execute("INSERT INTO base (sym, val, ts) VALUES ('a', 10, '2026-01-01T00:00:01.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();

                final long processedBefore = instance.getLastProcessedSeqTxn();
                final long latestSeenBefore = instance.getLatestSeenTs();
                final int retryBefore = instance.getFlushRetryCount();

                // Commit a second row to the base sequencer but do NOT apply it
                // (skip drainWalQueue): the sequencer head advances past the applied
                // reader, so isRangeProvablyClean fails and the coupled
                // drainAppliedBase gate observes the apply lag. Advance the clock past
                // FLUSH EVERY so the flush-due gate lets this cycle reach the drain.
                setCurrentMicros(2_000_000L);
                execute("INSERT INTO base (sym, val, ts) VALUES ('b', 20, '2026-01-01T00:00:02.000000Z')");

                // With the old block-spin this drain never returns (the frozen clock
                // keeps the retry budget from tripping). It must return, and it must
                // leave the view exactly as it was.
                drainJob(job);

                Assert.assertFalse("apply lag must not invalidate the coupled view", instance.isInvalid());
                Assert.assertEquals("watermark must not advance on apply lag",
                        processedBefore, instance.getLastProcessedSeqTxn());
                Assert.assertEquals("frontier must not advance on apply lag",
                        latestSeenBefore, instance.getLatestSeenTs());
                Assert.assertEquals("apply lag must not tick the flush-retry budget",
                        retryBefore, instance.getFlushRetryCount());

                // Apply the base commit, advance the clock past the apply-lag
                // back-off, then let the next tick converge the drain.
                drainWalQueue();
                setCurrentMicros(currentMicros + 1_000_000);
                drainJob(job);
                drainWalQueue();
                Assert.assertFalse("view must stay valid after the drain converges", instance.isInvalid());
            }
            // Both rows land in ts order with a gapless row_number sequence.
            assertQuery("SELECT sym, val, ts, rn FROM lv ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("sym\tval\tts\trn\n" +
                            "a\t10\t2026-01-01T00:00:01.000000Z\t1\n" +
                            "b\t20\t2026-01-01T00:00:02.000000Z\t2\n");
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testApplyLagBackOffThrottlesRedrainWithinWindow() throws Exception {
        // The apply-lag back-off floor must THROTTLE re-draining, not just permit
        // convergence. When a coupled dedup drain defers on base apply lag it arms a
        // short back-off (LiveViewRefreshJob.refreshInstance); a refresh tick that
        // enters the view inside that window must skip the whole cycle at the pre-latch
        // guard rather than re-enter drainAppliedBase, re-observe the same lag, and burn
        // a full window recompute every tick until apply lands. The companion
        // testAppliedBaseDrainDefersOnApplyLagInsteadOfDeadlocking proves the
        // cooperative unwind returns and leaves the view untouched; this proves the
        // throttle itself engages. Because the fallback scan gates on the APPLIED base
        // point (getWriterTxn), which does not advance during apply lag, a re-entry has
        // to come from a fresh notification (a new committed-but-unapplied base commit);
        // this test posts one inside the window. Deleting either the arm or the
        // pre-latch guard fails an assertion below.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, val INT, ts TIMESTAMP, g SYMBOL) " +
                    "TIMESTAMP(ts) PARTITION BY HOUR WAL DEDUP UPSERT KEYS(ts, sym)");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS " +
                    "SELECT sym, val, ts, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1_000_000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // Establish the coupled frontier and watermarks with a fully applied
                // first row.
                execute("INSERT INTO base (sym, val, ts) VALUES ('a', 10, '2026-01-01T00:00:01.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();

                // Commit a second row to the base sequencer but do NOT apply it (skip
                // drainWalQueue): the commit posts a refresh notification, and the
                // coupled drainAppliedBase gate then observes the apply lag. Freeze the
                // clock at a known point past FLUSH EVERY so the flush-due gate lets this
                // cycle reach the drain.
                final long deferArmedAtUs = 2_000_000L;
                final long backOffUs = 5_000L; // APPLY_LAG_DEFER_BACKOFF_US
                setCurrentMicros(deferArmedAtUs);
                execute("INSERT INTO base (sym, val, ts) VALUES ('b', 20, '2026-01-01T00:00:02.000000Z')");
                drainJob(job);

                // The cooperative unwind armed the back-off floor at now + backOffUs.
                // Deleting the arm leaves the floor LONG_NULL, so this fails.
                Assert.assertEquals("apply-lag defer must arm a back-off floor",
                        deferArmedAtUs + backOffUs, instance.getApplyLagDeferUntilUs());

                // Step the clock forward but stay strictly INSIDE the back-off window,
                // then commit (again without applying) a third row so its notification
                // re-enters the view this tick. The re-entry must be throttled: the
                // pre-latch guard skips the cycle, so the floor is left exactly where it
                // was. Deleting the guard lets the tick re-enter the drain, re-observe
                // the lag, and re-arm the floor to (now + backOffUs) = a strictly LATER
                // value, so the assertion fails.
                setCurrentMicros(deferArmedAtUs + 2_000L);
                execute("INSERT INTO base (sym, val, ts) VALUES ('c', 30, '2026-01-01T00:00:03.000000Z')");
                drainJob(job);
                Assert.assertEquals("a tick inside the back-off window must not re-drain (floor unchanged)",
                        deferArmedAtUs + backOffUs, instance.getApplyLagDeferUntilUs());
                Assert.assertFalse("a throttled tick must not invalidate the view", instance.isInvalid());

                // Apply the base commits, step past the back-off floor, and let the next
                // tick converge the drain.
                drainWalQueue();
                setCurrentMicros(deferArmedAtUs + backOffUs + 1_000_000L);
                drainJob(job);
                drainWalQueue();
                Assert.assertFalse("view must stay valid after the drain converges", instance.isInvalid());
                // recordRefreshSuccess must clear the back-off floor once the drain
                // converges. Deleting that clear leaves the stale floor here, so this fails.
                Assert.assertEquals("a converged refresh must clear the back-off floor",
                        Numbers.LONG_NULL, instance.getApplyLagDeferUntilUs());
            }
            // All three rows land in ts order with a gapless row_number sequence.
            assertQuery("SELECT sym, val, ts, rn FROM lv ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("sym\tval\tts\trn\n" +
                            "a\t10\t2026-01-01T00:00:01.000000Z\t1\n" +
                            "b\t20\t2026-01-01T00:00:02.000000Z\t2\n" +
                            "c\t30\t2026-01-01T00:00:03.000000Z\t3\n");
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testApplyLagBackOffClearsEarlyWhenBaseAppliesBeforeFloor() throws Exception {
        // The apply-lag back-off floor is only an anti-spin bound; the real
        // precondition is the base applying past the seqTxn that forced the defer.
        // When apply catches up while the clock is still strictly BELOW the floor,
        // the pre-latch guard in LiveViewRefreshJob.refreshInstance must re-check
        // getWriterTxn against the armed target, clear the floor, and drain this
        // tick rather than stall until the wall-clock floor elapses - which a
        // frozen test clock never crosses. The companion
        // testApplyLagBackOffThrottlesRedrainWithinWindow proves the throttle
        // engages while apply still lags; this proves the early clear fires the
        // moment apply catches up. Reverting the early-clear re-check leaves the
        // pre-latch guard a plain clock comparison, so under the frozen clock the
        // deferred row never converges and the assertions below fail.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, val INT, ts TIMESTAMP, g SYMBOL) " +
                    "TIMESTAMP(ts) PARTITION BY HOUR WAL DEDUP UPSERT KEYS(ts, sym)");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS " +
                    "SELECT sym, val, ts, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1_000_000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // Establish the coupled frontier with a fully applied first row.
                execute("INSERT INTO base (sym, val, ts) VALUES ('a', 10, '2026-01-01T00:00:01.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();

                final long processedAfterFirst = instance.getLastProcessedSeqTxn();

                // Commit a second row to the sequencer but do NOT apply it: the
                // coupled drainAppliedBase gate observes the apply lag and the
                // cooperative unwind arms the back-off floor at now + backOffUs.
                final long deferArmedAtUs = 2_000_000L;
                final long backOffUs = 5_000L; // APPLY_LAG_DEFER_BACKOFF_US
                setCurrentMicros(deferArmedAtUs);
                execute("INSERT INTO base (sym, val, ts) VALUES ('b', 20, '2026-01-01T00:00:02.000000Z')");
                drainJob(job);
                Assert.assertEquals("apply-lag defer must arm a back-off floor",
                        deferArmedAtUs + backOffUs, instance.getApplyLagDeferUntilUs());
                Assert.assertEquals("watermark must not advance while deferred",
                        processedAfterFirst, instance.getLastProcessedSeqTxn());

                // Apply the base commit so getWriterTxn passes the armed target,
                // but keep the clock frozen strictly BELOW the floor. The re-entry
                // now finds apply caught up: the pre-latch guard must clear the
                // floor early and drain this tick.
                drainWalQueue();
                Assert.assertTrue("clock must stay below the floor to isolate the early clear",
                        engine.getConfiguration().getMicrosecondClock().getTicks() < deferArmedAtUs + backOffUs);
                drainJob(job);
                drainWalQueue();

                Assert.assertFalse("early-clear convergence must not invalidate the view", instance.isInvalid());
                Assert.assertEquals("apply catching up below the floor must clear it early",
                        Numbers.LONG_NULL, instance.getApplyLagDeferUntilUs());
                Assert.assertTrue("the deferred row must be processed after the early clear",
                        instance.getLastProcessedSeqTxn() > processedAfterFirst);
            }
            // Both rows land in ts order with a gapless row_number sequence.
            assertQuery("SELECT sym, val, ts, rn FROM lv ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("sym\tval\tts\trn\n" +
                            "a\t10\t2026-01-01T00:00:01.000000Z\t1\n" +
                            "b\t20\t2026-01-01T00:00:02.000000Z\t2\n");
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testBaseTruncateFreezesDerivedPrefix() throws Exception {
        // A base TRUNCATE below the frontier is a data-shaped non-DATA commit
        // (walId>0, isDataType=false): the WAL-E walk excludes it from batchMinTs, so
        // no history-rewriting replay fires and the LV's derived prefix stays frozen.
        // A following in-order commit still appends.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, val INT, ts TIMESTAMP, g SYMBOL) " +
                    "TIMESTAMP(ts) PARTITION BY HOUR WAL DEDUP UPSERT KEYS(ts, sym)");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS " +
                    "SELECT sym, val, ts, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1_000_000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO base (sym, val, ts) VALUES " +
                        "('a', 10, '2026-01-01T00:00:01.000000Z'), " +
                        "('a', 20, '2026-01-01T00:00:02.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();

                // Remove all base history below the frontier.
                setCurrentMicros(2_000_000L);
                execute("TRUNCATE TABLE base");
                drainWalQueue();
                drainJob(job); // frozen: no replay, no change to the derived prefix
                drainWalQueue();

                // A later forward row still appends on top of the frozen prefix.
                setCurrentMicros(4_000_000L);
                execute("INSERT INTO base (sym, val, ts) VALUES ('a', 30, '2026-01-01T00:00:03.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();
            }
            assertQuery("SELECT sym, val, ts FROM lv ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("sym\tval\tts\n" +
                            "a\t10\t2026-01-01T00:00:01.000000Z\n" +
                            "a\t20\t2026-01-01T00:00:02.000000Z\n" +
                            "a\t30\t2026-01-01T00:00:03.000000Z\n");
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testChangeDedupKeysWhileDedupEnabled() throws Exception {
        // Changing the dedup UPSERT keys on an already-dedup base (no DISABLE first) is a
        // structural op that does NOT invalidate the view - SET_DEDUP_ENABLE carries no
        // mat-view/live-view invalidation reason - and the refresh cadence stays coupled
        // to the applied, post-dedup base. After switching the key set, a below-frontier
        // UPSERT that now collides under the NEW keys must collapse in the view; under the
        // OLD keys the same row would have been a new insert. That the row collapses (not
        // appends) proves the coupled path reads the re-keyed dedup result, not the raw
        // WAL stream.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, val INT, ts TIMESTAMP, g SYMBOL) " +
                    "TIMESTAMP(ts) PARTITION BY HOUR WAL DEDUP UPSERT KEYS(ts, sym)");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS " +
                    "SELECT sym, val, ts, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1_000_000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO base (sym, val, ts) VALUES " +
                        "('a', 10, '2026-01-01T00:00:01.000000Z'), " +
                        "('b', 20, '2026-01-01T00:00:02.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();
                Assert.assertFalse("view must start valid",
                        engine.getLiveViewRegistry().getViewInstance("lv").isInvalid());

                // Switch the dedup keys in place: (ts, sym) -> (ts, val). No DISABLE
                // needed; the change must not invalidate the view.
                execute("ALTER TABLE base DEDUP ENABLE UPSERT KEYS(ts, val)");
                drainWalQueue();
                Assert.assertFalse("changing dedup keys must not invalidate the LV",
                        engine.getLiveViewRegistry().getViewInstance("lv").isInvalid());

                // A below-frontier UPSERT keyed (ts=01, val=10) now collides with
                // ('a', 10, 01) and replaces its sym; under the OLD (ts, sym) keys it
                // would have been a distinct row. The coupled O3 replay must collapse it.
                setCurrentMicros(2_000_000L);
                execute("INSERT INTO base (sym, val, ts) VALUES ('c', 10, '2026-01-01T00:00:01.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();
                Assert.assertFalse("view must stay valid after the re-keyed replace",
                        engine.getLiveViewRegistry().getViewInstance("lv").isInvalid());
            }
            assertQuery("SELECT sym, val, ts, rn FROM lv ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("sym\tval\tts\trn\n" +
                            "c\t10\t2026-01-01T00:00:01.000000Z\t1\n" +
                            "b\t20\t2026-01-01T00:00:02.000000Z\t2\n");
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testCreateRejectsUnsnapshottableAnchorKeyOverDedupBase() throws Exception {
        // Replay is the normal correction path for a dedup base, and replay restores
        // window state from a checkpoint whose anchor map is keyed by the PARTITION BY
        // columns. A key type the snapshot codec cannot persist (here UUID) must be
        // rejected at CREATE rather than pass and then serve wrong results at the first
        // replay. The reject is enforced by the per-function supportsCheckpointState() check,
        // which folds in LiveViewSnapshotKeyCodec.isAllTypesSupported over the same
        // partition keys and runs for every view. This test pins the observable contract:
        // such a view does not silently create over a dedup base.
        assertMemoryLeak(() -> {
            // sym drives the dedup keys; u (UUID) is the unsupported anchor partition key.
            execute("CREATE TABLE base (sym SYMBOL, u UUID, val DOUBLE, ts TIMESTAMP) " +
                    "TIMESTAMP(ts) PARTITION BY HOUR WAL DEDUP UPSERT KEYS(ts, sym)");
            try {
                execute("CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS SELECT u, val, ts, " +
                        "sum(val) OVER w AS cum FROM base " +
                        "WINDOW w AS (PARTITION BY u ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1h', ts))");
                Assert.fail("expected SqlException for an unsnapshottable anchor key over a DEDUP base");
            } catch (SqlException e) {
                Assert.assertTrue(
                        e.getMessage(),
                        e.getMessage().contains("incremental snapshot is not supported")
                );
            }
            Assert.assertNull(
                    "the rejected view must not have been created",
                    engine.getLiveViewRegistry().getViewInstance("lv")
            );
        });
    }

    @Test
    public void testDeepDedupRecomputesDownstreamWindow() throws Exception {
        // Replace the OLDEST row (below the head checkpoint): the head-miss full
        // rebuild must reflect the new value and recompute every downstream cumulative
        // sum in the same partition frame.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, val DOUBLE, ts TIMESTAMP) " +
                    "TIMESTAMP(ts) PARTITION BY HOUR WAL DEDUP UPSERT KEYS(ts, sym)");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS SELECT sym, val, ts, " +
                    "sum(val) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 100 PRECEDING AND CURRENT ROW) AS cum FROM base");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO base (sym, val, ts) VALUES " +
                        "('a', 10.0, '2026-01-01T00:00:01.000000Z'), " +
                        "('a', 20.0, '2026-01-01T00:00:02.000000Z'), " +
                        "('a', 30.0, '2026-01-01T00:00:03.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();

                // Replace ts=01: val 10.0 -> 100.0. cum must become 100/120/150.
                setCurrentMicros(2_000_000L);
                execute("INSERT INTO base (sym, val, ts) VALUES ('a', 100.0, '2026-01-01T00:00:01.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();
            }
            assertQuery("SELECT sym, val, ts, cum FROM lv ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("sym\tval\tts\tcum\n" +
                            "a\t100.0\t2026-01-01T00:00:01.000000Z\t100.0\n" +
                            "a\t20.0\t2026-01-01T00:00:02.000000Z\t120.0\n" +
                            "a\t30.0\t2026-01-01T00:00:03.000000Z\t150.0\n");
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testDepartedNewestRowAloneInItsDayRestores() throws Exception {
        // The departed row was the view's only row of its day, so the replacement leaves that
        // day's partition of the view empty and the new frontier falls on the day below it.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> {
            createDepartureView("TIMESTAMP", DEPARTURE_SUM + " s FROM base WHERE x > 0", "");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                commitTheDayTheBaseLoses(job);
                commitDeparture(job, "('2026-01-01T00:01:00.000000Z', 'a', 1.5)");
                commitDeparture(job, "('2026-01-01T23:59:00.000000Z', 'a', 2.5), ('2026-01-02T00:01:00.000000Z', 'a', 9.5)");
                assertDepartureLadder("""
                        2025-12-31T12:00:00.000000Z -> 1
                        2026-01-01T00:01:00.000000Z -> 2
                        2026-01-02T00:01:00.000000Z -> 4
                        """);
                commitDeparture(job, "('2026-01-02T00:01:00.000000Z', 'a', -9.5)");
                assertDepartureLadder("""
                        2025-12-31T12:00:00.000000Z -> 1
                        2026-01-01T00:01:00.000000Z -> 2
                        2026-01-01T23:59:00.000000Z -> 3
                        """);
                Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.SPLICE_FRONTIER_TRUNCATE_COUNT));
            }
            final String rows = """
                    ts\tsym\tx\ts
                    2025-12-31T12:00:00.000000Z\ta\t0.5\t0.5
                    2026-01-01T00:01:00.000000Z\ta\t1.5\t2.0
                    2026-01-01T23:59:00.000000Z\ta\t2.5\t4.5
                    """;
            assertDepartureRows(rows);
            assertNoRefreshFaults("lv");
            assertDepartureRestoresTwice(rows, "('2026-01-02T00:05:00.000000Z', 'a', 4.5)", """
                    2026-01-02T00:05:00.000000Z\ta\t4.5\t8.5
                    """);
        });
    }

    @Test
    public void testDepartedNewestRowAndALateRowInOneCommitRestoreRetainedRows() throws Exception {
        // One commit carries a late row below the newest root and the upsert that moves that
        // root's row out of the filter. The resume replays the late row alone, so its output ends
        // below the root its splice kept, and that root holds the state at the late row. The
        // resume truncates the spliced timeline at the late row and seals a root there: splice,
        // truncate and seal are three generations.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> {
            createDepartureView("TIMESTAMP", DEPARTURE_SUM + " s FROM base WHERE x > 0", "");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                commitTheDayTheBaseLoses(job);
                commitDeparture(job, "('2026-01-01T00:01:00.000000Z', 'a', 1.5)");
                commitDeparture(job, "('2026-01-01T00:02:00.000000Z', 'a', 2.5)");
                final long generationBefore = departureGeneration();
                commitDeparture(job, "('2026-01-01T00:01:30.000000Z', 'a', 3.0), ('2026-01-01T00:02:00.000000Z', 'a', -2.5)");
                assertDepartureLadder("""
                        2025-12-31T12:00:00.000000Z -> 1
                        2026-01-01T00:01:00.000000Z -> 2
                        2026-01-01T00:01:30.000000Z -> 3
                        """);
                Assert.assertEquals(generationBefore + 3, departureGeneration());
                Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.SPLICE_FRONTIER_TRUNCATE_COUNT));
            }
            assertDepartureRows(DEPARTED_ROW_THEN_LATE_ROW);
            assertNoRefreshFaults("lv");
            assertDepartureRestoresTwice(DEPARTED_ROW_THEN_LATE_ROW, "('2026-01-01T00:03:00.000000Z', 'a', 4.0)", """
                    2026-01-01T00:03:00.000000Z\ta\t4.0\t8.5
                    """);
        });
    }

    @Test
    public void testForwardAppendAtLastTimestampOpensNoViewWriter() throws Exception {
        // A frontier at Long.MAX_VALUE has no successor, so the cheap append of the applied-reader cycle has an empty
        // forward range: it neither opens the view's WalWriter nor runs the incremental window cursor, and still
        // advances the watermarks. Designated timestamps end before the year 10000, so only a frontier a checkpoint
        // restores reaches it; forceSetLatestSeenTs() puts it there. The TRUNCATE commit has no DATA commit to
        // overlap the frontier, so the cycle takes the forward path.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, val INT, ts TIMESTAMP, g SYMBOL) " +
                    "TIMESTAMP(ts) PARTITION BY HOUR WAL DEDUP UPSERT KEYS(ts, sym)");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS " +
                    "SELECT sym, val, ts, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1_000_000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO base (sym, val, ts) VALUES ('a', 10, '2026-01-01T00:00:01.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();

                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(instance);
                instance.forceSetLatestSeenTs(Long.MAX_VALUE);
                final long processedBefore = instance.getLastProcessedSeqTxn();
                setCurrentMicros(2_000_000L);
                execute("TRUNCATE TABLE base");
                drainWalQueue();
                final AtomicInteger viewWriters = new AtomicInteger();
                engine.setPoolListener((factoryType, thread, tableToken, event, segment, position) -> {
                    if (factoryType == PoolListener.SRC_WAL_WRITER && instance.getLiveViewToken().equals(tableToken)
                            && (event == PoolListener.EV_GET || event == PoolListener.EV_CREATE)) {
                        viewWriters.incrementAndGet();
                    }
                });
                try {
                    drainJob(job);
                } finally {
                    engine.setPoolListener(null);
                }
                drainWalQueue();
                Assert.assertEquals(0, viewWriters.get());
                Assert.assertTrue(instance.getLastProcessedSeqTxn() > processedBefore);
                Assert.assertEquals(Long.MAX_VALUE, instance.getLatestSeenTs());
            }
            assertQuery("SELECT sym, val, ts FROM lv")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("sym\tval\tts\na\t10\t2026-01-01T00:00:01.000000Z\n");
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testDepartedNewestRowAtTheEpochRestores() throws Exception {
        // The smallest frontier a designated timestamp can hold: the view's output ends at the
        // epoch itself once the row one microsecond above it departs. The truncate floors one
        // above that frontier, and drops the root on that microsecond and nothing below it.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> {
            createDepartureView("TIMESTAMP", DEPARTURE_SUM + " s FROM base WHERE x > 0", "");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                commitDeparture(job, "('1970-01-01T00:00:00.000000Z', 'a', 1.5)");
                commitDeparture(job, "('1970-01-01T00:00:00.000001Z', 'a', 2.5)");
                assertDepartureLadder("""
                        1970-01-01T00:00:00.000000Z -> 1
                        1970-01-01T00:00:00.000001Z -> 2
                        """);
                commitDeparture(job, "('1970-01-01T00:00:00.000001Z', 'a', -2.5)");
                assertDepartureLadder("""
                        1970-01-01T00:00:00.000000Z -> 1
                        """);
                Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.SPLICE_FRONTIER_TRUNCATE_COUNT));
            }
            final String rows = """
                    ts\tsym\tx\ts
                    1970-01-01T00:00:00.000000Z\ta\t1.5\t1.5
                    """;
            assertDepartureRows(rows);
            assertDepartureRestoresTwice(rows, "('1970-01-01T00:00:00.000002Z', 'a', 4.0)", """
                    1970-01-01T00:00:00.000002Z\ta\t4.0\t5.5
                    """);
        });
    }

    @Test
    public void testDepartedNewestRowInAnInMemoryViewRestoresRetainedRows() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> assertDepartedNewestRowThenALateRowRestore("-2.5", "IN MEMORY 1h ", false));
    }

    @Test
    public void testDepartedNewestRowOfOneKeyTiedAtTheFrontierKeepsTheSplice() throws Exception {
        // The newest root holds two keys on one timestamp, and only one of them departs. The
        // other keeps the view's frontier on that root, so the splice it re-versioned stays
        // where it is and the head seal only re-stamps it: nothing is truncated.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> {
            createDepartureView("TIMESTAMP", DEPARTURE_SUM + " s FROM base WHERE x > 0", "");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                commitTheDayTheBaseLoses(job);
                commitDeparture(job, "('2026-01-01T00:01:00.000000Z', 'a', 1.5)");
                commitDeparture(job, "('2026-01-01T00:02:00.000000Z', 'a', 2.5), ('2026-01-01T00:02:00.000000Z', 'b', 5.0)");
                final long generationBefore = departureGeneration();
                commitDeparture(job, "('2026-01-01T00:02:00.000000Z', 'a', -2.5)");
                assertDepartureLadder("""
                        2025-12-31T12:00:00.000000Z -> 1
                        2026-01-01T00:01:00.000000Z -> 2
                        2026-01-01T00:02:00.000000Z -> 3
                        """);
                Assert.assertEquals("the splice alone publishes", generationBefore + 1, departureGeneration());
                Assert.assertEquals(0, job.getStatsForTest().get(LiveViewRefreshStats.SPLICE_FRONTIER_TRUNCATE_COUNT));
            }
            final String rows = """
                    ts\tsym\tx\ts
                    2025-12-31T12:00:00.000000Z\ta\t0.5\t0.5
                    2026-01-01T00:01:00.000000Z\ta\t1.5\t2.0
                    2026-01-01T00:02:00.000000Z\tb\t5.0\t5.0
                    """;
            assertDepartureRows(rows);
            assertDepartureRestoresTwice(rows, "('2026-01-01T00:03:00.000000Z', 'a', 4.0)", """
                    2026-01-01T00:03:00.000000Z\ta\t4.0\t6.0
                    """);
        });
    }

    @Test
    public void testDepartedNewestRowOfTenThousandKeysRestores() throws Exception {
        // The seal at the new frontier follows a truncate, so it images every key the runtime
        // holds rather than the keys a dropped root's dirty set names. A forward row on an
        // untouched key after the restart reads that key's restored state back.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> {
            createDepartureView("TIMESTAMP", DEPARTURE_SUM + " s FROM base WHERE x > 0", "");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                execute("INSERT INTO base SELECT ('2026-01-01T00:00:00.000000Z'::timestamp + x * 1_000_000)::timestamp, "
                        + "('k' || x)::symbol, 1.0 FROM long_sequence(10_000)");
                drainWalQueue();
                driveRefreshToQuiescence(job);
                commitDeparture(job, "('2026-01-01T03:00:00.000000Z', 'n1', 2.0), ('2026-01-01T03:01:00.000000Z', 'n2', 4.0)");
                assertDepartureLadder("""
                        2026-01-01T02:46:40.000000Z -> 10000
                        2026-01-01T03:01:00.000000Z -> 10002
                        """);
                commitDeparture(job, "('2026-01-01T03:01:00.000000Z', 'n2', -4.0)");
                assertDepartureLadder("""
                        2026-01-01T02:46:40.000000Z -> 10000
                        2026-01-01T03:00:00.000000Z -> 10001
                        """);
                Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.SPLICE_FRONTIER_TRUNCATE_COUNT));
            }
            assertDepartureMatchesRecompute();
            for (int restart = 0; restart < 2; restart++) {
                restartLiveViewsAndRecover();
                assertRestoredFromTimeline("lv");
                Assert.assertFalse(departureView().isCheckpointRecoveryBlocked());
                assertDepartureMatchesRecompute();
                if (restart == 0) {
                    try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                        commitDeparture(job, "('2026-01-01T03:05:00.000000Z', 'k1', 2.0), ('2026-01-01T03:05:00.000000Z', 'n1', 3.0), "
                                + "('2026-01-01T03:05:00.000000Z', 'k10000', 5.0)");
                    }
                    assertQuery("SELECT ts, sym, x, s FROM lv WHERE ts = '2026-01-01T03:05:00.000000Z' ORDER BY sym")
                            .noLeakCheck()
                            .returns("""
                                    ts\tsym\tx\ts
                                    2026-01-01T03:05:00.000000Z\tk1\t2.0\t3.0
                                    2026-01-01T03:05:00.000000Z\tk10000\t5.0\t6.0
                                    2026-01-01T03:05:00.000000Z\tn1\t3.0\t5.0
                                    """);
                    assertDepartureMatchesRecompute();
                }
            }
        });
    }

    @Test
    public void testDepartedNewestRowOnARootTheReplayStopsAtRestampsTheHead() throws Exception {
        // One commit carries a late row and the upsert that moves the newest of three roots out
        // of the filter. The replay stops on the middle root, which the splice re-versions at
        // the new frontier, so the truncate leaves that root as its head: the seal re-stamps it
        // and mints no checkpoint id. Splice and truncate are two generations.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> {
            createDepartureView("TIMESTAMP", DEPARTURE_SUM + " s FROM base WHERE x > 0", "");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                commitTheDayTheBaseLoses(job);
                commitDeparture(job, "('2026-01-01T00:01:00.000000Z', 'a', 1.5)");
                commitDeparture(job, "('2026-01-01T00:02:00.000000Z', 'a', 2.5)");
                commitDeparture(job, "('2026-01-01T00:03:00.000000Z', 'a', 4.5)");
                assertDepartureLadder("""
                        2025-12-31T12:00:00.000000Z -> 1
                        2026-01-01T00:01:00.000000Z -> 2
                        2026-01-01T00:02:00.000000Z -> 3
                        2026-01-01T00:03:00.000000Z -> 4
                        """);
                final long generationBefore = departureGeneration();
                Assert.assertEquals(4, departureNextCheckpointId());
                commitDeparture(job, "('2026-01-01T00:01:30.000000Z', 'a', 3.0), ('2026-01-01T00:03:00.000000Z', 'a', -4.5)");
                assertDepartureLadder("""
                        2025-12-31T12:00:00.000000Z -> 1
                        2026-01-01T00:01:00.000000Z -> 2
                        2026-01-01T00:02:00.000000Z -> 4
                        """);
                Assert.assertEquals("[0,1,2]", departureCheckpointIds().toString());
                Assert.assertEquals("the re-stamp must mint no checkpoint id", 4, departureNextCheckpointId());
                Assert.assertEquals(generationBefore + 2, departureGeneration());
                Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.SPLICE_FRONTIER_TRUNCATE_COUNT));
                Assert.assertEquals(ts("2026-01-01T00:02:00.000000Z"), departureView().getHeadCheckpointMaxTs());
            }
            final String rows = """
                    ts\tsym\tx\ts
                    2025-12-31T12:00:00.000000Z\ta\t0.5\t0.5
                    2026-01-01T00:01:00.000000Z\ta\t1.5\t2.0
                    2026-01-01T00:01:30.000000Z\ta\t3.0\t5.0
                    2026-01-01T00:02:00.000000Z\ta\t2.5\t7.0
                    """;
            assertDepartureRows(rows);
            assertNoRefreshFaults("lv");
            assertDepartureRestoresTwice(rows, "('2026-01-01T00:04:00.000000Z', 'a', 1.0)", """
                    2026-01-01T00:04:00.000000Z\ta\t1.0\t6.5
                    """);
        });
    }

    @Test
    public void testDepartedNewestRowRestoresARangeFrame() throws Exception {
        assertSingleDepartureRestores(
                "sum(x) OVER (PARTITION BY sym ORDER BY ts RANGE BETWEEN '10' MINUTE PRECEDING AND CURRENT ROW) s FROM base WHERE x > 0",
                "0.5", "1.5", "4.0",
                "8.5"
        );
    }

    @Test
    public void testDepartedNewestRowRestoresARowNumber() throws Exception {
        // A live view takes an unbounded window only under an anchor, which resets it per day.
        assertSingleDepartureRestores(
                "row_number() OVER w s FROM base WHERE x > 0 WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')",
                "1", "1", "2",
                "3"
        );
    }

    @Test
    public void testDepartedNewestRowRestoresACount() throws Exception {
        assertSingleDepartureRestores(
                "count(*) OVER w s FROM base WHERE x > 0 WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')",
                "1", "1", "2",
                "3"
        );
    }

    @Test
    public void testDepartedNewestRowRestoresACumulativeSum() throws Exception {
        assertSingleDepartureRestores(
                "sum(x) OVER w s FROM base WHERE x > 0 WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d', ts))",
                "0.5", "1.5", "4.0",
                "8.5"
        );
    }

    @Test
    public void testDepartedNewestRowRestoresADailyAnchor() throws Exception {
        assertSingleDepartureRestores(
                "sum(x) OVER w s FROM base WHERE x > 0 WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')",
                "0.5", "1.5", "4.0",
                "8.5"
        );
    }

    @Test
    public void testDepartedNewestRowRestoresAMax() throws Exception {
        // The departed row held the key's maximum, which the root at the new frontier no longer
        // carries: the forward row after the restart is below it.
        assertSingleDepartureRestores(
                "max(x) OVER w s FROM base WHERE x > 0 WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')",
                "0.5", "1.5", "2.5",
                "4.5"
        );
    }

    @Test
    public void testDepartedNewestRowRestoresAProjectedWindowValue() throws Exception {
        // The view stores an expression over the window value, which the replay writes through
        // the projection and the seal at the new frontier freezes beneath it.
        assertSingleDepartureRestores(
                DEPARTURE_SUM + " * 2 s FROM base WHERE x > 0",
                "1.0", "4.0", "9.0",
                "17.0"
        );
    }

    @Test
    public void testDepartedNewestRowRestoresAtTheDefaultCadence() throws Exception {
        // The duration cadence seals every in-order commit here, as one row per seal does above:
        // the clock moves past it before each one.
        assertMemoryLeak(() -> assertDepartedNewestRowThenALateRowRestore("-2.5", "", true));
    }

    @Test
    public void testDepartedNewestRowRestoresRetainedRowsWhenUpsertedToNegative() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> assertDepartedNewestRowThenALateRowRestore("-2.5", "", false));
    }

    @Test
    public void testDepartedNewestRowRestoresRetainedRowsWhenUpsertedToNull() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> assertDepartedNewestRowThenALateRowRestore("NULL", "", false));
    }

    @Test
    public void testDepartedNewestRowRestoresRetainedRowsWhenUpsertedToZero() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> assertDepartedNewestRowThenALateRowRestore("0.0", "", false));
    }

    @Test
    public void testDepartedNewestRowRestoresRetainedRowsWithJitDisabled() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_SQL_JIT_MODE, SqlJitMode.toString(SqlJitMode.JIT_MODE_DISABLED));
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> assertDepartedNewestRowThenALateRowRestore("-2.5", "", false));
    }

    @Test
    public void testDepartedNewestRowThenALateRowOfAnotherKeyRestoresRetainedRows() throws Exception {
        // The late row after the departure is another key's, and the root it resumes from is
        // the one the departure left at the frontier.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> {
            createDepartureView("TIMESTAMP", DEPARTURE_SUM + " s FROM base WHERE x > 0", "");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                commitTheDayTheBaseLoses(job);
                commitDeparture(job, "('2026-01-01T00:01:00.000000Z', 'a', 1.5)");
                commitDeparture(job, "('2026-01-01T00:02:00.000000Z', 'a', 2.5)");
                commitDeparture(job, "('2026-01-01T00:02:00.000000Z', 'a', -2.5)");
                commitDeparture(job, "('2026-01-01T00:01:45.000000Z', 'b', 7.0)");
                assertDepartureLadder("""
                        2025-12-31T12:00:00.000000Z -> 1
                        2026-01-01T00:01:00.000000Z -> 2
                        2026-01-01T00:01:45.000000Z -> 3
                        """);
                Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.SPLICE_FRONTIER_TRUNCATE_COUNT));
            }
            final String rows = """
                    ts\tsym\tx\ts
                    2025-12-31T12:00:00.000000Z\ta\t0.5\t0.5
                    2026-01-01T00:01:00.000000Z\ta\t1.5\t2.0
                    2026-01-01T00:01:45.000000Z\tb\t7.0\t7.0
                    """;
            assertDepartureRows(rows);
            assertDepartureRestoresTwice(rows, "('2026-01-01T00:03:00.000000Z', 'b', 1.0)", """
                    2026-01-01T00:03:00.000000Z\tb\t1.0\t8.0
                    """);
        });
    }

    @Test
    public void testDepartedNewestRowWithAnUnsealedRowBelowRestoresRetainedRows() throws Exception {
        // One commit sealed two rows under one root, at the newer of them. That one departs, so
        // the resume replays the older one, and its output ends below the root the splice kept:
        // one departure is enough, no late row needed.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> {
            createDepartureView("TIMESTAMP", DEPARTURE_SUM + " s FROM base WHERE x > 0", "");
            assertSingleDepartureOfTheViewRestores("0.5", "2.0", "4.5", "8.5");
        });
    }

    @Test
    public void testDepartedNewestRowWithAnUnsealedRowBelowRestoresInNanoseconds() throws Exception {
        // The departed row sits one nanosecond above the row that becomes the frontier, so the
        // truncate must floor one nanosecond above it: a floor a microsecond up would keep the
        // root of the departed row.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> {
            createDepartureView("TIMESTAMP_NS", DEPARTURE_SUM + " s FROM base WHERE x > 0", "");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                commitTheDayTheBaseLoses(job);
                commitDeparture(job, "('2026-01-01T00:01:00.000000000Z', 'a', 1.5)");
                commitDeparture(job, "('2026-01-01T00:02:00.000000000Z', 'a', 2.5), ('2026-01-01T00:02:00.000000001Z', 'a', 4.5)");
                assertDepartureLadderNanos("""
                        2025-12-31T12:00:00.000000000Z -> 1
                        2026-01-01T00:01:00.000000000Z -> 2
                        2026-01-01T00:02:00.000000001Z -> 4
                        """);
                commitDeparture(job, "('2026-01-01T00:02:00.000000001Z', 'a', -4.5)");
                assertDepartureLadderNanos("""
                        2025-12-31T12:00:00.000000000Z -> 1
                        2026-01-01T00:01:00.000000000Z -> 2
                        2026-01-01T00:02:00.000000000Z -> 3
                        """);
                Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.SPLICE_FRONTIER_TRUNCATE_COUNT));
            }
            final String rows = """
                    ts\tsym\tx\ts
                    2025-12-31T12:00:00.000000000Z\ta\t0.5\t0.5
                    2026-01-01T00:01:00.000000000Z\ta\t1.5\t2.0
                    2026-01-01T00:02:00.000000000Z\ta\t2.5\t4.5
                    """;
            assertDepartureRows(rows);
            assertDepartureRestoresTwice(rows, "('2026-01-01T00:03:00.000000000Z', 'a', 4.5)", """
                    2026-01-01T00:03:00.000000000Z\ta\t4.5\t8.5
                    """);
        });
    }

    @Test
    public void testDepartedNewestRowsOfTwoCorrectionsRestoreRetainedRows() throws Exception {
        // The first departure leaves the root it removed the row of in place, re-versioned with
        // the row below it, because a root above it still holds a row. The second departure
        // removes that row: its resume anchors on the rowless root and replays nothing, so the
        // new frontier sits below the anchor itself, and the truncate drops the anchor too.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> {
            createDepartureView("TIMESTAMP", DEPARTURE_SUM + " s FROM base WHERE x > 0", "");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                commitTheDayTheBaseLoses(job);
                commitDeparture(job, "('2026-01-01T00:01:00.000000Z', 'a', 1.5)");
                commitDeparture(job, "('2026-01-01T00:02:00.000000Z', 'a', 2.5), ('2026-01-01T00:03:00.000000Z', 'a', 4.5)");
                commitDeparture(job, "('2026-01-01T00:04:00.000000Z', 'a', 8.5)");
                commitDeparture(job, "('2026-01-01T00:03:00.000000Z', 'a', -4.5)");
                assertDepartureLadder("""
                        2025-12-31T12:00:00.000000Z -> 1
                        2026-01-01T00:01:00.000000Z -> 2
                        2026-01-01T00:03:00.000000Z -> 3
                        2026-01-01T00:04:00.000000Z -> 4
                        """);
                Assert.assertEquals(0, job.getStatsForTest().get(LiveViewRefreshStats.SPLICE_FRONTIER_TRUNCATE_COUNT));
                final long generationBefore = departureGeneration();
                commitDeparture(job, "('2026-01-01T00:04:00.000000Z', 'a', -8.5)");
                assertDepartureLadder(SINGLE_DEPARTURE_LADDER);
                Assert.assertEquals(generationBefore + 3, departureGeneration());
                Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.SPLICE_FRONTIER_TRUNCATE_COUNT));
            }
            final String rows = singleDepartureRows("0.5", "2.0", "4.5");
            assertDepartureRows(rows);
            assertNoRefreshFaults("lv");
            assertDepartureRestoresTwice(rows, SINGLE_DEPARTURE_FORWARD_ROW, """
                    2026-01-01T00:05:00.000000Z\ta\t4.5\t8.5
                    """);
        });
    }

    @Test
    public void testDepartedNewestRowsPastAChainBudgetOfOneRestore() throws Exception {
        // A chain budget of one boundary declines the first departure's chain, which crosses two,
        // and the truncate it falls back to keeps the ladder below its anchor. The second
        // departure crosses one boundary, chains, and its output ends below the root it kept.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 1);
        assertMemoryLeak(() -> {
            createDepartureView("TIMESTAMP", DEPARTURE_SUM + " s FROM base WHERE x > 0", "");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                commitTheDayTheBaseLoses(job);
                commitDeparture(job, "('2026-01-01T00:01:00.000000Z', 'a', 1.5)");
                commitDeparture(job, "('2026-01-01T00:02:00.000000Z', 'a', 2.5), ('2026-01-01T00:03:00.000000Z', 'a', 4.5)");
                commitDeparture(job, "('2026-01-01T00:04:00.000000Z', 'a', 8.5)");
                commitDeparture(job, "('2026-01-01T00:03:00.000000Z', 'a', -4.5)");
                assertDepartureLadder("""
                        2025-12-31T12:00:00.000000Z -> 1
                        2026-01-01T00:01:00.000000Z -> 2
                        2026-01-01T00:04:00.000000Z -> 4
                        """);
                commitDeparture(job, "('2026-01-01T00:04:00.000000Z', 'a', -8.5)");
                assertDepartureLadder(SINGLE_DEPARTURE_LADDER);
                Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.SPLICE_FRONTIER_TRUNCATE_COUNT));
            }
            final String rows = singleDepartureRows("0.5", "2.0", "4.5");
            assertDepartureRows(rows);
            assertDepartureRestoresTwice(rows, SINGLE_DEPARTURE_FORWARD_ROW, """
                    2026-01-01T00:05:00.000000Z\ta\t4.5\t8.5
                    """);
        });
    }

    @Test
    public void testDepartedNewestRowWithTheChainDeclinedAndNoRowToReplayKeepsItsTimeline() throws Exception {
        // With the chain declined, the resume truncates at its anchor before the commit, and its
        // replay emits no row: the newest row departed with nothing between it and the anchor.
        // The anchor is the view's new frontier, so the truncated prefix is restorable once its
        // base coordinate moves to the repair commit: a watermark publishes it there, and a
        // restart restores the view from it. No splice kept a root above the frontier, so
        // nothing is truncated after the commit.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
        assertMemoryLeak(() -> {
            createDepartureView("TIMESTAMP", DEPARTURE_SUM + " s FROM base WHERE x > 0", "");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                commitDeparture(job, "('2026-01-01T00:01:00.000000Z', 'a', 1.5)");
                commitDeparture(job, "('2026-01-01T00:02:00.000000Z', 'a', 2.5)");
                assertDepartureLadder("""
                        2026-01-01T00:01:00.000000Z -> 1
                        2026-01-01T00:02:00.000000Z -> 2
                        """);
                final LiveViewInstance instance = departureView();
                final long resetsBefore = instance.getCheckpointTimelineResets();
                final long generationBefore = departureGeneration();
                commitDeparture(job, "('2026-01-01T00:02:00.000000Z', 'a', -2.5)");
                Assert.assertEquals("the truncated prefix stays", resetsBefore, instance.getCheckpointTimelineResets());
                Assert.assertEquals(0, job.getStatsForTest().get(LiveViewRefreshStats.SPLICE_FRONTIER_TRUNCATE_COUNT));
                Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.TRUNCATE_ZERO_ROW_KEEP_COUNT));
                assertDepartureLadder("2026-01-01T00:01:00.000000Z -> 1\n");
                Assert.assertEquals("the truncate and the watermark", generationBefore + 2, departureGeneration());
                try (Path dir = departureCheckpointsDir(); Path timelinePath = new Path()) {
                    LiveViewCheckpointLayout.timelinePath(timelinePath, dir);
                    Assert.assertTrue(configuration.getFilesFacade().exists(timelinePath.$()));
                    Assert.assertFalse(LiveViewCheckpointRepairMarker.exists(configuration.getFilesFacade(), dir));
                }
            }
            final String rows = """
                    ts\tsym\tx\ts
                    2026-01-01T00:01:00.000000Z\ta\t1.5\t1.5
                    """;
            assertDepartureRows(rows);
            assertNoRefreshFaults("lv");
            restartLiveViewsAndRecover();
            assertRestoredFromTimeline("lv");
            Assert.assertFalse(departureView().isCheckpointRecoveryBlocked());
            assertDepartureRows(rows);
            assertDepartureMatchesRecompute();
        });
    }

    @Test
    public void testDepartedNewestRowAloneInItsDayWithTheChainDeclinedKeepsItsTimeline() throws Exception {
        // The departed row was the view's only row of its day, so the replacement leaves that
        // day's partition of the view empty, and the new frontier falls on the day below it.
        assertDepartedNewestRootWithTheChainDeclinedKeepsItsTimeline(
                "2025-12-31",
                "2026-01-01T00:01:00.000000Z",
                "2026-01-02T00:02:00.000000Z",
                "2026-01-02T00:05:00.000000Z",
                CHAIN_DECLINED_DEPARTURE_ROWS,
                "6.5"
        );
    }

    @Test
    public void testDepartedNewestRowAtTheEpochWithTheChainDeclinedKeepsItsTimeline() throws Exception {
        // The smallest frontier a designated timestamp can hold: the view's output ends at the
        // epoch itself once the row one microsecond above it departs.
        assertDepartedNewestRootWithTheChainDeclinedKeepsItsTimeline(
                null,
                "1970-01-01T00:00:00.000000Z",
                "1970-01-01T00:00:00.000001Z",
                "1970-01-01T00:00:00.000002Z",
                """
                        ts\tsym\tx\ts
                        1970-01-01T00:00:00.000000Z\ta\t1.5\t1.5
                        """,
                "6.0"
        );
    }

    @Test
    public void testDepartedNewestRowWithTheChainDeclinedKeepsItsTimelineAtTheDefaultCadence() throws Exception {
        // The duration cadence seals every in-order commit here, as one row per seal does in the
        // other cases: the clock moves past it before each one.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
        assertMemoryLeak(() -> assertDepartedNewestRowWithTheChainDeclinedKeepsItsTimeline("", "-2.5", true));
    }

    @Test
    public void testDepartedNewestRowWithTheChainDeclinedKeepsItsTimelineInAnInMemoryView() throws Exception {
        assertDepartedNewestRowWithTheChainDeclinedKeepsItsTimeline("IN MEMORY 1h ", "-2.5");
    }

    @Test
    public void testDepartedNewestRowWithTheChainDeclinedKeepsItsTimelineOverALostDay() throws Exception {
        assertDepartedNewestRowWithTheChainDeclinedKeepsItsTimeline("", "-2.5");
    }

    @Test
    public void testDepartedNewestRowWithTheChainDeclinedKeepsItsTimelineWhenUpsertedToNull() throws Exception {
        assertDepartedNewestRowWithTheChainDeclinedKeepsItsTimeline("", "NULL");
    }

    @Test
    public void testDepartedNewestRowWithTheChainDeclinedKeepsItsTimelineWhenUpsertedToZero() throws Exception {
        assertDepartedNewestRowWithTheChainDeclinedKeepsItsTimeline("", "0.0");
    }

    @Test
    public void testDepartedNewestRowWithTheChainDeclinedKeepsItsTimelineWithJitDisabled() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_SQL_JIT_MODE, SqlJitMode.toString(SqlJitMode.JIT_MODE_DISABLED));
        assertDepartedNewestRowWithTheChainDeclinedKeepsItsTimeline("", "-2.5");
    }

    @Test
    public void testDepartedNewestRowWithTheChainDeclinedThenAForwardRowRestoresACount() throws Exception {
        assertDepartedNewestRowWithTheChainDeclinedThenAForwardRowRestores(
                "count(*) OVER w s FROM base WHERE x > 0 WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')",
                "1", "1", "2", "3"
        );
    }

    @Test
    public void testDepartedNewestRowWithTheChainDeclinedThenAForwardRowRestoresACumulativeSum() throws Exception {
        assertDepartedNewestRowWithTheChainDeclinedThenAForwardRowRestores(
                "sum(x) OVER w s FROM base WHERE x > 0 WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d', ts))",
                "0.5", "1.5", "6.0", "7.0"
        );
    }

    @Test
    public void testDepartedNewestRowWithTheChainDeclinedThenAForwardRowRestoresADailyAnchor() throws Exception {
        assertDepartedNewestRowWithTheChainDeclinedThenAForwardRowRestores(
                "sum(x) OVER w s FROM base WHERE x > 0 WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')",
                "0.5", "1.5", "6.0", "7.0"
        );
    }

    @Test
    public void testDepartedNewestRowWithTheChainDeclinedThenAForwardRowRestoresAMax() throws Exception {
        // The departed row held the key's maximum, which the root at the frontier does not carry.
        assertDepartedNewestRowWithTheChainDeclinedThenAForwardRowRestores(
                "max(x) OVER w s FROM base WHERE x > 0 WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')",
                "0.5", "1.5", "4.5", "4.5"
        );
    }

    @Test
    public void testDepartedNewestRowWithTheChainDeclinedThenAForwardRowRestoresAProjectedWindowValue() throws Exception {
        assertDepartedNewestRowWithTheChainDeclinedThenAForwardRowRestores(
                DEPARTURE_SUM + " * 2 s FROM base WHERE x > 0",
                "1.0", "4.0", "13.0", "14.0"
        );
    }

    @Test
    public void testDepartedNewestRowWithTheChainDeclinedThenAForwardRowRestoresARangeFrame() throws Exception {
        assertDepartedNewestRowWithTheChainDeclinedThenAForwardRowRestores(
                "sum(x) OVER (PARTITION BY sym ORDER BY ts RANGE BETWEEN '10' MINUTE PRECEDING AND CURRENT ROW) s FROM base WHERE x > 0",
                "0.5", "1.5", "6.0", "7.0"
        );
    }

    @Test
    public void testDepartedNewestRowWithTheChainDeclinedThenAForwardRowRestoresARowNumber() throws Exception {
        // A live view takes an unbounded window only under an anchor, which resets it per day.
        assertDepartedNewestRowWithTheChainDeclinedThenAForwardRowRestores(
                "row_number() OVER w s FROM base WHERE x > 0 WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')",
                "1", "1", "2", "3"
        );
    }

    @Test
    public void testDepartedNewestRowWithTheChainDeclinedThenAForwardRowRestoresARowsFrame() throws Exception {
        assertDepartedNewestRowWithTheChainDeclinedThenAForwardRowRestores(
                DEPARTURE_SUM + " s FROM base WHERE x > 0",
                "0.5", "2.0", "6.5", "7.0"
        );
    }

    @Test
    public void testDepartedNewestRowWithTheChainDeclinedThenALateRowKeepsTheLostDaysWindowValues() throws Exception {
        // The departure leaves the root at 00:01 at the view's frontier, published at the repair
        // commit, so the late row between the two roots resumes from it, with nothing above it.
        // An unanchored rebuild would recompute 00:01 and the late row from a base that no
        // longer holds the day the view keeps.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
        assertMemoryLeak(() -> {
            createDepartureView("TIMESTAMP", DEPARTURE_SUM + " s FROM base WHERE x > 0", "");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                departTheNewestRowWithTheChainDeclined(job, "-2.5");
                final long resumesBefore = job.getStatsForTest().getRouteCount(LiveViewCheckpointRepairRoute.ROUTE_RESUME_FROM_ANCHOR);
                final long headMissRepairsBefore = countHeadMissRepairs(job);
                commitDeparture(job, "('2026-01-01T00:01:30.000000Z', 'a', 3.0)");
                Assert.assertEquals("no rebuild repairs the late row", headMissRepairsBefore, countHeadMissRepairs(job));
                Assert.assertEquals(
                        "the late row resumes from the root at the frontier",
                        resumesBefore + 1,
                        job.getStatsForTest().getRouteCount(LiveViewCheckpointRepairRoute.ROUTE_RESUME_FROM_ANCHOR)
                );
                assertDepartureLadder("""
                        2025-12-31T12:00:00.000000Z -> 1
                        2026-01-01T00:01:00.000000Z -> 2
                        2026-01-01T00:01:30.000000Z -> 3
                        """);
            }
            assertDepartureRows(DEPARTED_ROW_THEN_LATE_ROW);
            assertNoRefreshFaults("lv");
            assertDepartureRestoresTwice(DEPARTED_ROW_THEN_LATE_ROW, "('2026-01-01T00:03:00.000000Z', 'a', 4.0)", """
                    2026-01-01T00:03:00.000000Z\ta\t4.0\t8.5
                    """);
        });
    }

    @Test
    public void testDepartedNewestRowWithTheChainDeclinedThenABaseColumnAddedRestoresTheRuntimeInPlace() throws Exception {
        // An unreferenced ADD COLUMN between the departure and the next late row drifts the
        // compiled plan, and the drift recovery restores the runtime from the timeline the
        // zero-row resume kept, over a base that lost a day of the view's rows.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
        final LiveViewEventRecorder events = new LiveViewEventRecorder();
        events.start();
        try {
            assertMemoryLeak(() -> {
                createDepartureView("TIMESTAMP", DEPARTURE_SUM + " s FROM base WHERE x > 0", "");
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    driveSeedToCompletion(job, "lv");
                    departTheNewestRowWithTheChainDeclined(job, "-2.5");
                    execute("ALTER TABLE base ADD COLUMN extra INT");
                    drainWalQueue();
                    commitDeparture(job, "('2026-01-01T00:01:30.000000Z', 'a', 3.0, NULL)");
                    assertDepartureLadder("""
                            2025-12-31T12:00:00.000000Z -> 1
                            2026-01-01T00:01:00.000000Z -> 2
                            2026-01-01T00:01:30.000000Z -> 3
                            """);
                }
                final LiveViewInstance instance = departureView();
                events.assertLogged(LiveViewEvent.RUNTIME_RESTORED, "[view=lv, cause=base table metadata change");
                Assert.assertEquals(1, instance.getCheckpointRuntimeRestores());
                Assert.assertEquals("the restore must not fall back to a rebuild", 0, instance.getCheckpointRebuildAttempts());
                Assert.assertEquals("the drift is the one fault", 1, instance.getRefreshFaultCount());
                Assert.assertFalse(instance.isCheckpointRecoveryBlocked());
                assertDepartureRows(DEPARTED_ROW_THEN_LATE_ROW);
                assertDepartureRestoresTwice(DEPARTED_ROW_THEN_LATE_ROW, "('2026-01-01T00:05:00.000000Z', 'a', 4.5, NULL)", """
                        2026-01-01T00:05:00.000000Z\ta\t4.5\t9.0
                        """);
            });
        } finally {
            events.stop();
        }
    }

    @Test
    public void testDepartedNewestRowWithTheChainDeclinedThenABaseTruncateRestores() throws Exception {
        // TRUNCATE is base data removal, which the view walks past keeping its rows: a restart
        // after it must restore them from the timeline the zero-row resume kept.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
        assertMemoryLeak(() -> {
            createDepartureView("TIMESTAMP", DEPARTURE_SUM + " s FROM base WHERE x > 0", "");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                departTheNewestRowWithTheChainDeclined(job, "-2.5");
                execute("TRUNCATE TABLE base");
                drainWalQueue();
                driveRefreshToQuiescence(job);
            }
            assertDepartureRows(CHAIN_DECLINED_DEPARTURE_ROWS);
            assertNoRefreshFaults("lv");
            assertDepartureRestoresTwice(CHAIN_DECLINED_DEPARTURE_ROWS, SINGLE_DEPARTURE_FORWARD_ROW, """
                    2026-01-01T00:05:00.000000Z\ta\t4.5\t6.5
                    """);
        });
    }

    @Test
    public void testDepartedNewestRowWithTheChainDeclinedThenAMidDrainFaultRestoresTheRuntimeInPlace() throws Exception {
        // The forward drain after the departure takes two commits in one pass and fails on the
        // second, with the first one's row already in the accumulators, and the recovery restores
        // the runtime in place from the timeline the zero-row resume kept.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault("ts", "x", "sym");
        assertMemoryLeak(fault.facade(), () -> {
            createDepartureView("TIMESTAMP", DEPARTURE_SUM + " s FROM base WHERE x > 0", "");
            fault.of(engine.verifyTableName("base").getDirName());
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                departTheNewestRowWithTheChainDeclined(job, "-2.5");
                // A row the filter rejects above the departed row, then two provably clean commits.
                // The first goes in on its own turn, with no row to seal; the next two coalesce
                // behind it and drain through the raw WAL in one pass, which puts the failure after
                // a row that pass has already fed, above the root at the frontier.
                execute("INSERT INTO base VALUES ('2026-01-01T00:03:30.000000Z', 'a', -1.0)");
                drainWalQueue();
                execute("INSERT INTO base VALUES ('2026-01-01T00:04:00.000000Z', 'a', 8.0)");
                execute("INSERT INTO base VALUES ('2026-01-01T00:05:00.000000Z', 'a', 4.5)");
                drainWalQueue();
                runOneDeparturePass(job);
                assertDepartureRows(CHAIN_DECLINED_DEPARTURE_ROWS);
                assertDepartureLadder(CHAIN_DECLINED_DEPARTURE_LADDER);
                fault.arm(1);
                runOneDeparturePass(job);
                Assert.assertTrue("the drain must have met the fault", fault.hasFired());
                driveRefreshToQuiescence(job);
            }
            final LiveViewInstance instance = departureView();
            Assert.assertEquals(1, instance.getCheckpointRuntimeRestores());
            Assert.assertEquals("the restore must not fall back to a rebuild", 0, instance.getCheckpointRebuildAttempts());
            Assert.assertEquals("the fault is the one fault", 1, instance.getRefreshFaultCount());
            Assert.assertFalse(instance.isCheckpointRecoveryBlocked());
            final String rows = CHAIN_DECLINED_DEPARTURE_ROWS + """
                    2026-01-01T00:04:00.000000Z\ta\t8.0\t10.0
                    2026-01-01T00:05:00.000000Z\ta\t4.5\t14.0
                    """;
            assertDepartureRows(rows);
            assertDepartureRestoresTwice(rows, "('2026-01-01T00:06:00.000000Z', 'a', 1.0)", """
                    2026-01-01T00:06:00.000000Z\ta\t1.0\t13.5
                    """);
        });
    }

    @Test
    public void testDepartedNewestRowsWithTheChainDeclinedTwiceInARowKeepTheTimeline() throws Exception {
        // Two departures in a row, each one's resume declining the chain and replaying nothing:
        // the first leaves the root at 00:02 at the frontier, the second the one at 00:01.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
        assertMemoryLeak(() -> {
            createDepartureView("TIMESTAMP", DEPARTURE_SUM + " s FROM base WHERE x > 0", "");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                commitTheDayTheBaseLoses(job);
                commitDeparture(job, "('2026-01-01T00:01:00.000000Z', 'a', 1.5)");
                commitDeparture(job, "('2026-01-01T00:02:00.000000Z', 'a', 2.5)");
                commitDeparture(job, "('2026-01-01T00:03:00.000000Z', 'a', 3.5)");
                final LiveViewInstance instance = departureView();
                final long resetsBefore = instance.getCheckpointTimelineResets();
                commitDeparture(job, "('2026-01-01T00:03:00.000000Z', 'a', -3.5)");
                assertDepartureLadder("""
                        2025-12-31T12:00:00.000000Z -> 1
                        2026-01-01T00:01:00.000000Z -> 2
                        2026-01-01T00:02:00.000000Z -> 3
                        """);
                Assert.assertEquals(ts("2026-01-01T00:02:00.000000Z"), instance.getHeadCheckpointMaxTs());
                Assert.assertEquals(lastBaseSeqTxn(), instance.getHeadCheckpointBaseSeqTxn());
                commitDeparture(job, "('2026-01-01T00:02:00.000000Z', 'a', -2.5)");
                assertDepartureLadder(CHAIN_DECLINED_DEPARTURE_LADDER);
                Assert.assertEquals(ts("2026-01-01T00:01:00.000000Z"), instance.getHeadCheckpointMaxTs());
                Assert.assertEquals(lastBaseSeqTxn(), instance.getHeadCheckpointBaseSeqTxn());
                Assert.assertEquals(2, job.getStatsForTest().get(LiveViewRefreshStats.TRUNCATE_ZERO_ROW_KEEP_COUNT));
                Assert.assertEquals(resetsBefore, instance.getCheckpointTimelineResets());
                assertNoDepartureRepairMarker();
            }
            assertDepartureRows(CHAIN_DECLINED_DEPARTURE_ROWS);
            assertNoRefreshFaults("lv");
            assertDepartureRestoresTwice(CHAIN_DECLINED_DEPARTURE_ROWS, SINGLE_DEPARTURE_FORWARD_ROW, """
                    2026-01-01T00:05:00.000000Z\ta\t4.5\t6.5
                    """);
        });
    }

    @Test
    public void testDepartedNewestRowWithTheChainDeclinedRestores() throws Exception {
        // With the chain declined, the resume truncates at its anchor before the commit and
        // seals the new frontier, as every resume did before the chain: nothing above the
        // frontier survives, so there is nothing left to truncate after the commit.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
        assertMemoryLeak(() -> {
            createDepartureView("TIMESTAMP", DEPARTURE_SUM + " s FROM base WHERE x > 0", "");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                commitSingleDeparture(job);
                Assert.assertEquals(0, job.getStatsForTest().get(LiveViewRefreshStats.SPLICE_FRONTIER_TRUNCATE_COUNT));
            }
            final String rows = singleDepartureRows("0.5", "2.0", "4.5");
            assertDepartureRows(rows);
            assertDepartureRestoresTwice(rows, SINGLE_DEPARTURE_FORWARD_ROW, """
                    2026-01-01T00:05:00.000000Z\ta\t4.5\t8.5
                    """);
        });
    }

    @Test
    public void testDepartedRootsPastAChainBudgetOfOneKeepTheTimeline() throws Exception {
        // One upsert moves the two newest roots' rows out of the filter, and the chain budget of
        // one boundary declines the resume's chain: it truncates at its anchor 00:01, replays no
        // row, and publishes the root at 00:01, the view's new frontier, at its commit.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 1);
        assertMemoryLeak(() -> {
            createDepartureView("TIMESTAMP", DEPARTURE_SUM + " s FROM base WHERE x > 0", "");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                commitTheDayTheBaseLoses(job);
                commitDeparture(job, "('2026-01-01T00:01:00.000000Z', 'a', 1.5)");
                commitDeparture(job, "('2026-01-01T00:02:00.000000Z', 'a', 2.5)");
                commitDeparture(job, "('2026-01-01T00:03:00.000000Z', 'a', 3.5)");
                final LiveViewInstance instance = departureView();
                final long resetsBefore = instance.getCheckpointTimelineResets();
                final long generationBefore = departureGeneration();
                commitDeparture(job, "('2026-01-01T00:02:00.000000Z', 'a', -2.5), ('2026-01-01T00:03:00.000000Z', 'a', -3.5)");
                Assert.assertEquals("the zero-row resume keeps its timeline", resetsBefore, instance.getCheckpointTimelineResets());
                Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.TRUNCATE_ZERO_ROW_KEEP_COUNT));
                assertDepartureLadder(CHAIN_DECLINED_DEPARTURE_LADDER);
                Assert.assertEquals("the truncate and the watermark", generationBefore + 2, departureGeneration());
                Assert.assertEquals(lastBaseSeqTxn(), instance.getHeadCheckpointBaseSeqTxn());
                assertNoDepartureRepairMarker();
            }
            assertDepartureRows(CHAIN_DECLINED_DEPARTURE_ROWS);
            assertNoRefreshFaults("lv");
            assertDepartureRestoresTwice(CHAIN_DECLINED_DEPARTURE_ROWS, SINGLE_DEPARTURE_FORWARD_ROW, """
                    2026-01-01T00:05:00.000000Z\ta\t4.5\t6.5
                    """);
        });
    }

    @Test
    public void testDepartureAboveARowlessAnchorWithTheChainDeclinedPublishesTheRootAtTheFrontier() throws Exception {
        assertDepartureAboveARowlessAnchorWithTheChainDeclinedPublishesTheRootAtTheFrontier(false);
    }

    @Test
    public void testDepartureAboveARowlessAnchorWithTheChainDeclinedPublishesTheRootAtTheFrontierInNanoseconds() throws Exception {
        // The rowless anchor sits one nanosecond above the row that becomes the frontier, so the
        // frontier truncate must floor one nanosecond above it: a floor a microsecond up would
        // keep the anchor.
        assertDepartureAboveARowlessAnchorWithTheChainDeclinedPublishesTheRootAtTheFrontier(true);
    }

    @Test
    public void testDepartureAboveARowlessAnchorWithTheChainDeclinedSealsTheFrontier() throws Exception {
        assertDepartureAboveARowlessAnchorWithTheChainDeclinedSealsTheFrontier(DEPARTURE_SUM + " s FROM base WHERE x > 0", "0.5", "2.0", "4.5", "8.5");
    }

    @Test
    public void testDepartureAboveARowlessAnchorWithTheChainDeclinedSealsTheFrontierOfACount() throws Exception {
        assertDepartureAboveARowlessAnchorWithTheChainDeclinedSealsTheFrontier(
                "count(*) OVER w s FROM base WHERE x > 0 WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')",
                "1", "1", "2", "3"
        );
    }

    @Test
    public void testDepartureAboveARowlessAnchorWithTheChainDeclinedSealsTheFrontierOfACumulativeSum() throws Exception {
        assertDepartureAboveARowlessAnchorWithTheChainDeclinedSealsTheFrontier(
                "sum(x) OVER w s FROM base WHERE x > 0 WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d', ts))",
                "0.5", "1.5", "4.0", "8.5"
        );
    }

    @Test
    public void testDepartureAboveARowlessAnchorWithTheChainDeclinedSealsTheFrontierOfADailyAnchor() throws Exception {
        assertDepartureAboveARowlessAnchorWithTheChainDeclinedSealsTheFrontier(
                "sum(x) OVER w s FROM base WHERE x > 0 WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')",
                "0.5", "1.5", "4.0", "8.5"
        );
    }

    @Test
    public void testDepartureAboveARowlessAnchorWithTheChainDeclinedSealsTheFrontierOfAMax() throws Exception {
        // The departed rows held the key's maximum, which the root at the new frontier does not
        // carry: the forward row after the restart is below them.
        assertDepartureAboveARowlessAnchorWithTheChainDeclinedSealsTheFrontier(
                "max(x) OVER w s FROM base WHERE x > 0 WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')",
                "0.5", "1.5", "2.5", "4.5"
        );
    }

    @Test
    public void testDepartureAboveARowlessAnchorWithTheChainDeclinedSealsTheFrontierOfAProjectedWindowValue() throws Exception {
        assertDepartureAboveARowlessAnchorWithTheChainDeclinedSealsTheFrontier(DEPARTURE_SUM + " * 2 s FROM base WHERE x > 0", "1.0", "4.0", "9.0", "17.0");
    }

    @Test
    public void testDepartureAboveARowlessAnchorWithTheChainDeclinedSealsTheFrontierOfARangeFrame() throws Exception {
        assertDepartureAboveARowlessAnchorWithTheChainDeclinedSealsTheFrontier(
                "sum(x) OVER (PARTITION BY sym ORDER BY ts RANGE BETWEEN '10' MINUTE PRECEDING AND CURRENT ROW) s FROM base WHERE x > 0",
                "0.5", "1.5", "4.0", "8.5"
        );
    }

    @Test
    public void testDepartureAboveARowlessAnchorWithTheChainDeclinedSealsTheFrontierOfARowNumber() throws Exception {
        assertDepartureAboveARowlessAnchorWithTheChainDeclinedSealsTheFrontier(
                "row_number() OVER w s FROM base WHERE x > 0 WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')",
                "1", "1", "2", "3"
        );
    }

    @Test
    public void testDepartureAboveARowlessAnchorWithTheChainDeclinedSealsTheFrontierOfAnAnchoredSumAndARowsFrame() throws Exception {
        // The ROWS frame leaves the anchored view without a closed-form dependency floor, so the
        // resume restores the newest complete root below the frontier, whatever its age, and folds
        // the base rows above it into both functions. s adds the anchored daily sum to the sum of
        // the frame of three rows: 0.5 + 0.5, 1.5 + 2.0, 4.0 + 4.5, then 8.5 + 8.5 for the forward row.
        assertDepartureAboveARowlessAnchorWithTheChainDeclinedSealsTheFrontier(
                "sum(x) OVER w + " + DEPARTURE_SUM + " s FROM base WHERE x > 0 WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')",
                "1.0", "3.5", "8.5", "17.0"
        );
    }

    @Test
    public void testDepartureAboveARowlessAnchorWithTheChainDeclinedSealsTheFrontierOfAnAnchoredSumAndARowsFrameFromTheDayBefore() throws Exception {
        // The anchored sum and the ROWS frame of one view, whose frontier's newest root sits in the
        // day before: 00:01 and 00:02 share the root at 00:02. A chained correction moves 00:02 out
        // of the filter, which leaves that root without a row of its own; then, with the chain
        // declined, 00:03 departs, and the resume from the rowless root replays nothing, leaving
        // the frontier at 00:01. The ROWS frame has no closed-form dependency floor, so the resume
        // restores the root at 2025-12-31T12:00 below the frontier's day and folds 00:01 onto it.
        // The forward row's frame of three rows reaches the day before: s at 00:05 is the day's
        // 1.5 + 4.5 plus the frame's 0.5 + 1.5 + 4.5. A floor at the frontier's day start would pass
        // that root over and warm the frame from 00:00, without 0.5.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final String sum = "sum(x) OVER (PARTITION BY sym, timestamp_floor('d', ts) ORDER BY ts) + " + DEPARTURE_SUM;
        final LiveViewEventRecorder events = new LiveViewEventRecorder();
        try {
            assertMemoryLeak(() -> {
                createDepartureView(
                        "TIMESTAMP",
                        "sum(x) OVER w + " + DEPARTURE_SUM + " s FROM base WHERE x > 0 WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')",
                        ""
                );
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    driveSeedToCompletion(job, "lv");
                    commitDeparture(job, "('2025-12-31T12:00:00.000000Z', 'a', 0.5)");
                    commitDeparture(job, "('2026-01-01T00:01:00.000000Z', 'a', 1.5), ('2026-01-01T00:02:00.000000Z', 'a', 2.5)");
                    commitDeparture(job, "('2026-01-01T00:03:00.000000Z', 'a', 4.5)");
                    assertDepartureLadder("""
                            2025-12-31T12:00:00.000000Z -> 1
                            2026-01-01T00:02:00.000000Z -> 3
                            2026-01-01T00:03:00.000000Z -> 4
                            """);
                    commitDeparture(job, "('2026-01-01T00:02:00.000000Z', 'a', -2.5)");
                    assertDepartureLadder("""
                            2025-12-31T12:00:00.000000Z -> 1
                            2026-01-01T00:02:00.000000Z -> 2
                            2026-01-01T00:03:00.000000Z -> 3
                            """);
                    setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
                    final LiveViewInstance instance = departureView();
                    final LiveViewRefreshStats stats = job.getStatsForTest();
                    final long generationBefore = departureGeneration();
                    final long nextCheckpointIdBefore = departureNextCheckpointId();
                    final long scanRowsBefore = instance.getO3ReplayScanRows();
                    events.start();
                    commitDeparture(job, "('2026-01-01T00:03:00.000000Z', 'a', -4.5)");
                    events.stop();
                    events.assertLogged(LiveViewEvent.O3_RESUME_FRONTIER_STATE_DERIVED, "[view=lv, frontier=2026-01-01T00:01:00.000000Z, "
                            + "floor=, openBelow=false, route=restore, rootMaxTs=2025-12-31T12:00:00.000000Z, rows=1]");
                    Assert.assertEquals(1, stats.get(LiveViewRefreshStats.RESUME_FRONTIER_STATE_RESTORE_COUNT));
                    Assert.assertEquals(0, stats.get(LiveViewRefreshStats.RESUME_FRONTIER_STATE_WARM_UP_COUNT));
                    Assert.assertEquals("the replay's base row and the fold's", 2, instance.getO3ReplayScanRows() - scanRowsBefore);
                    Assert.assertEquals(1, stats.get(LiveViewRefreshStats.TRUNCATE_ZERO_ROW_KEEP_COUNT));
                    assertDepartureLadder("""
                            2025-12-31T12:00:00.000000Z -> 1
                            2026-01-01T00:01:00.000000Z -> 2
                            """);
                    Assert.assertEquals("the truncate, the frontier truncate and the seal", generationBefore + 3, departureGeneration());
                    Assert.assertEquals("the seal mints one checkpoint id", nextCheckpointIdBefore + 1, departureNextCheckpointId());
                    Assert.assertEquals(ts("2026-01-01T00:01:00.000000Z"), instance.getHeadCheckpointMaxTs());
                    assertNoDepartureRepairMarker();
                }
                final String rows = """
                        ts\tsym\tx\ts
                        2025-12-31T12:00:00.000000Z\ta\t0.5\t1.0
                        2026-01-01T00:01:00.000000Z\ta\t1.5\t3.5
                        """;
                assertDepartureRows(rows);
                assertNoRefreshFaults("lv");
                assertDepartureRestoresTwice(rows, SINGLE_DEPARTURE_FORWARD_ROW, "2026-01-01T00:05:00.000000Z\ta\t4.5\t12.5\n");
                assertMatchesRecompute("SELECT ts, sym, x, " + sum + " s FROM base WHERE x > 0 ORDER BY ts, sym");
            });
        } finally {
            events.stop();
        }
    }

    @Test
    public void testDepartureAboveARowlessAnchorWithTheChainDeclinedWhoseRootLookupFailsWarmsTheViewFromItsStart() throws Exception {
        // The rowless-anchor departure of the ROWS frame, with the read of the timeline that looks
        // up the root below the frontier failing once. The frame has no closed-form floor, so the
        // resume folds every base row up to the frontier into an identity runtime: the two rows of
        // 01-01 the base still holds, which fill the frame as the root would have.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final TimelineOpenFault fault = new TimelineOpenFault();
        final LiveViewEventRecorder events = new LiveViewEventRecorder();
        try {
            assertMemoryLeak(fault, () -> {
                createDepartureView("TIMESTAMP", DEPARTURE_SUM + " s FROM base WHERE x > 0", "");
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    driveSeedToCompletion(job, "lv");
                    final LiveViewInstance instance = commitARowlessRootUnderTheNewestRoot(job);
                    setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
                    final LiveViewRefreshStats stats = job.getStatsForTest();
                    final long generationBefore = departureGeneration();
                    final long nextCheckpointIdBefore = departureNextCheckpointId();
                    final long scanRowsBefore = instance.getO3ReplayScanRows();
                    // The lookup's read of the timeline is the first one after the hook.
                    hooks(job).setSimulateResumeFrontierStateFoldStart(() -> fault.arm(instance, 1));
                    events.start();
                    commitDeparture(job, "('2026-01-01T00:04:00.000000Z', 'a', -8.5)");
                    events.stop();
                    Assert.assertTrue("the lookup's read of the timeline fails", fault.hasFired());
                    events.assertLogged(LiveViewEvent.ROOT_BELOW_FRONTIER_UNREADABLE, "[view=lv, "
                            + "frontier=2026-01-01T00:02:00.000000Z");
                    events.assertLogged(LiveViewEvent.O3_RESUME_FRONTIER_STATE_DERIVED, "[view=lv, frontier=2026-01-01T00:02:00.000000Z, "
                            + "floor=, openBelow=false, route=warm-up, rootMaxTs=, rows=2]");
                    Assert.assertEquals(0, stats.get(LiveViewRefreshStats.RESUME_FRONTIER_STATE_RESTORE_COUNT));
                    Assert.assertEquals(1, stats.get(LiveViewRefreshStats.RESUME_FRONTIER_STATE_WARM_UP_COUNT));
                    Assert.assertEquals("the replay's base row and the warm-up's two", 3, instance.getO3ReplayScanRows() - scanRowsBefore);
                    Assert.assertEquals(1, stats.get(LiveViewRefreshStats.TRUNCATE_ZERO_ROW_KEEP_COUNT));
                    assertDepartureLadder(SINGLE_DEPARTURE_LADDER);
                    Assert.assertEquals("the truncate, the frontier truncate and the seal", generationBefore + 3, departureGeneration());
                    Assert.assertEquals("the seal mints one checkpoint id", nextCheckpointIdBefore + 1, departureNextCheckpointId());
                    Assert.assertEquals(ts("2026-01-01T00:02:00.000000Z"), instance.getHeadCheckpointMaxTs());
                    assertNoDepartureRepairMarker();
                }
                final String rows = singleDepartureRows("0.5", "2.0", "4.5");
                assertDepartureRows(rows);
                assertNoRefreshFaults("lv");
                assertDepartureRestoresTwice(rows, SINGLE_DEPARTURE_FORWARD_ROW, "2026-01-01T00:05:00.000000Z\ta\t4.5\t8.5\n");
            });
        } finally {
            events.stop();
        }
    }

    @Test
    public void testTwoDeparturesEmptyingTheNewestDayKeepTheRunningSumOfTheDayBefore() throws Exception {
        // The newest day's rows depart in two correction commits. The first takes a localized head
        // miss, whose splice re-versions the new day's roots from a runtime warmed from that day's
        // start, so the root at 00:01 holds no state of the day before. The second resumes from that
        // root and replays nothing, which leaves the view's frontier at 23:58, below its anchor: the
        // resume derives the state at 23:58 from the root at 23:57 and the base row above it, and
        // seals it there, so the late row at 23:59 adds to the day's running sum.
        final NewestDay c = new NewestDay();
        c.expectedLog = "live view O3 resume derived the frontier state [view=lv, frontier=2026-01-01T23:58:00.000000Z, "
                + "floor=2026-01-01T00:00:00.000000Z, openBelow=false, route=restore, rootMaxTs=2026-01-01T23:57:00.000000Z, rows=1]";
        assertNewestDayDeparture(c);
    }

    @Test
    public void testTwoDeparturesEmptyingTheNewestDayWithTheChainDeclinedKeepTheRunningSumOfTheDayBefore() throws Exception {
        // As above, with the chain declined for the second correction: the resume holds no
        // capture, so the truncate at the frontier runs after its commit and the seal puts the
        // root at 23:58 on the derived state.
        final NewestDay c = new NewestDay();
        c.isChainDeclined = true;
        c.expectedLog = "live view O3 resume derived the frontier state [view=lv, frontier=2026-01-01T23:58:00.000000Z, "
                + "floor=2026-01-01T00:00:00.000000Z, openBelow=false, route=restore, rootMaxTs=2026-01-01T23:57:00.000000Z, rows=1]";
        assertNewestDayDeparture(c);
    }

    @Test
    public void testTwoDeparturesEmptyingTheNewestDayKeepTheRunningSumAcrossARestart() throws Exception {
        // A restart after the second correction restores the root at 23:58, and the late row at
        // 23:59 folds over it in order.
        final NewestDay c = new NewestDay();
        c.isRestartBeforeTheLateRow = true;
        assertNewestDayDeparture(c);
    }

    @Test
    public void testTwoDeparturesEmptyingTheNewestDayWithTheChainDeclinedKeepTheRunningSumAcrossARestart() throws Exception {
        final NewestDay c = new NewestDay();
        c.isChainDeclined = true;
        c.isRestartBeforeTheLateRow = true;
        assertNewestDayDeparture(c);
    }

    @Test
    public void testTwoDeparturesEmptyingTheNewestDayKeepTheRunningSumOfAnAnchorExpression() throws Exception {
        final NewestDay c = new NewestDay();
        c.selectTail = "sum(x) OVER w s FROM base WHERE x > 0 WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d', ts))";
        assertNewestDayDeparture(c);
    }

    @Test
    public void testTwoDeparturesEmptyingTheNewestDayWithTheChainDeclinedKeepTheRunningSumOfAnAnchorExpression() throws Exception {
        final NewestDay c = new NewestDay();
        c.isChainDeclined = true;
        c.selectTail = "sum(x) OVER w s FROM base WHERE x > 0 WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d', ts))";
        assertNewestDayDeparture(c);
    }

    @Test
    public void testTwoDeparturesEmptyingTheNewestDayKeepTheRunningSumAtTheDefaultCadence() throws Exception {
        // A root per commit at the default cadence: each commit lands past the duration cadence.
        final NewestDay c = new NewestDay();
        c.isDefaultCadence = true;
        assertNewestDayDeparture(c);
    }

    @Test
    public void testTwoDeparturesEmptyingTheNewestDayKeepTheRunningSumAtTheDefaultCadenceAcrossARestart() throws Exception {
        final NewestDay c = new NewestDay();
        c.isDefaultCadence = true;
        c.isRestartBeforeTheLateRow = true;
        assertNewestDayDeparture(c);
    }

    @Test
    public void testTwoDeparturesEmptyingTheNewestDayOfSparseRootsKeepTheRunningSum() throws Exception {
        // At the default cadence 23:58 lands a minute after 23:57, in a commit of its own, and no
        // root seals it.
        final NewestDay c = new NewestDay();
        c.isDefaultCadence = true;
        c.isSparse = true;
        assertNewestDayDeparture(c);
    }

    @Test
    public void testTwoDeparturesEmptyingTheNewestDayOfSparseRootsKeepTheRunningSumAcrossARestart() throws Exception {
        final NewestDay c = new NewestDay();
        c.isDefaultCadence = true;
        c.isSparse = true;
        c.isRestartBeforeTheLateRow = true;
        assertNewestDayDeparture(c);
    }

    @Test
    public void testTwoDeparturesEmptyingTheNewestDayKeepTheRunningCount() throws Exception {
        final NewestDay c = new NewestDay();
        c.selectTail = "count(*) OVER w s FROM base WHERE x > 0 WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')";
        c.recomputeSql = "SELECT ts, sym, x, count(*) OVER (PARTITION BY sym, timestamp_floor('d', ts) ORDER BY ts) s FROM base WHERE x > 0 ORDER BY ts, sym";
        c.s = new String[]{"1", "2", "3", "1"};
        assertNewestDayDeparture(c);
    }

    @Test
    public void testTwoDeparturesEmptyingTheNewestDayKeepTheRunningLag() throws Exception {
        // The late row's predecessor in its day is the row at 23:58, and the next day's first row
        // has none.
        final NewestDay c = new NewestDay();
        c.selectTail = "lag(x) OVER w s FROM base WHERE x > 0 WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')";
        c.recomputeSql = "SELECT ts, sym, x, lag(x) OVER (PARTITION BY sym, timestamp_floor('d', ts) ORDER BY ts) s FROM base WHERE x > 0 ORDER BY ts, sym";
        c.s = new String[]{"null", "1.5", "2.5", "null"};
        assertNewestDayDeparture(c);
    }

    @Test
    public void testTwoDeparturesEmptyingTheNewestDayKeepTheRunningMax() throws Exception {
        final NewestDay c = new NewestDay();
        c.selectTail = "max(x) OVER w s FROM base WHERE x > 0 WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')";
        c.recomputeSql = "SELECT ts, sym, x, max(x) OVER (PARTITION BY sym, timestamp_floor('d', ts) ORDER BY ts) s FROM base WHERE x > 0 ORDER BY ts, sym";
        c.s = new String[]{"1.5", "2.5", "2.5", "3.0"};
        assertNewestDayDeparture(c);
    }

    @Test
    public void testTwoDeparturesEmptyingTheNewestDayKeepTheRunningRowNumber() throws Exception {
        final NewestDay c = new NewestDay();
        c.selectTail = "row_number() OVER w s FROM base WHERE x > 0 WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')";
        c.recomputeSql = "SELECT ts, sym, x, row_number() OVER (PARTITION BY sym, timestamp_floor('d', ts) ORDER BY ts) s FROM base WHERE x > 0 ORDER BY ts, sym";
        c.s = new String[]{"1", "2", "3", "1"};
        assertNewestDayDeparture(c);
    }

    @Test
    public void testTwoDeparturesEmptyingTheNewestDayToNullKeepTheRunningSum() throws Exception {
        final NewestDay c = new NewestDay();
        c.departedX = "NULL";
        assertNewestDayDeparture(c);
    }

    @Test
    public void testTwoDeparturesEmptyingTheNewestDayToZeroKeepTheRunningSum() throws Exception {
        final NewestDay c = new NewestDay();
        c.departedX = "0.0";
        assertNewestDayDeparture(c);
    }

    @Test
    public void testTwoDeparturesEmptyingTheNewestDayKeepTheRunningSumOfAnInMemoryView() throws Exception {
        final NewestDay c = new NewestDay();
        c.inMemoryClause = "IN MEMORY 1h ";
        assertNewestDayDeparture(c);
    }

    @Test
    public void testTwoDeparturesEmptyingTheNewestDayKeepTheRunningSumWithJitDisabled() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_SQL_JIT_MODE, SqlJitMode.toString(SqlJitMode.JIT_MODE_DISABLED));
        final NewestDay c = new NewestDay();
        assertNewestDayDeparture(c);
    }

    @Test
    public void testTwoDeparturesEmptyingTheNewestDayKeepTheRunningSumInNanoseconds() throws Exception {
        final NewestDay c = new NewestDay();
        c.createTable = "CREATE TABLE base (ts TIMESTAMP_NS, sym SYMBOL, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, sym)";
        c.isNanos = true;
        c.expectedLog = "live view O3 resume derived the frontier state [view=lv, frontier=2026-01-01T23:58:00.000000000Z, "
                + "floor=2026-01-01T00:00:00.000000000Z, openBelow=false, route=restore, rootMaxTs=2026-01-01T23:57:00.000000000Z, rows=1]";
        assertNewestDayDeparture(c);
    }

    @Test
    public void testTwoDeparturesEmptyingTheNewestDayKeepTheRunningSumAtTheEpoch() throws Exception {
        final NewestDay c = new NewestDay();
        c.hourBefore = "1970-01-01T23";
        c.hourAfter = "1970-01-02T00";
        c.expectedLog = "live view O3 resume derived the frontier state [view=lv, frontier=1970-01-01T23:58:00.000000Z, "
                + "floor=1970-01-01T00:00:00.000000Z, openBelow=false, route=restore, rootMaxTs=1970-01-01T23:57:00.000000Z, rows=1]";
        assertNewestDayDeparture(c);
    }

    @Test
    public void testTwoDeparturesEmptyingTheNewestDayKeepTheRunningSumOverAnIndexedSymbol() throws Exception {
        final NewestDay c = new NewestDay();
        c.createTable = "CREATE TABLE base (ts TIMESTAMP, sym SYMBOL INDEX, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, sym)";
        assertNewestDayDeparture(c);
    }

    @Test
    public void testTwoDeparturesEmptyingTheNewestDayKeepTheRunningSumOverAParquetDay() throws Exception {
        // The day the frontier sits on goes to parquet between the two corrections, so the fold of
        // the base row above the root at 23:57 reads it there, and so does the late row's repair.
        final NewestDay c = new NewestDay();
        c.betweenTheDepartures = this::convertTheDayBeforeToParquet;
        assertNewestDayDeparture(c);
    }

    @Test
    public void testTwoDeparturesEmptyingTheNewestDayWithTheChainDeclinedKeepTheRunningSumOverAParquetDay() throws Exception {
        final NewestDay c = new NewestDay();
        c.isChainDeclined = true;
        c.betweenTheDepartures = this::convertTheDayBeforeToParquet;
        assertNewestDayDeparture(c);
    }

    @Test
    public void testTwoDeparturesEmptyingTheNewestDayKeepTheRunningSumOfALongKey() throws Exception {
        final NewestDay c = new NewestDay();
        c.createTable = "CREATE TABLE base (ts TIMESTAMP, sym LONG, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, sym)";
        c.key = "7";
        c.printedKey = "7";
        assertNewestDayDeparture(c);
    }

    @Test
    public void testTwoDeparturesEmptyingTheNewestDayKeepTheRunningSumOfAStringKey() throws Exception {
        // A key of multi-byte text: an anchored window's snapshot keys take STRING, not VARCHAR.
        final NewestDay c = new NewestDay();
        c.createTable = "CREATE TABLE base (ts TIMESTAMP, sym STRING, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, sym)";
        c.key = "'k\u00e9y'";
        c.printedKey = "k\u00e9y";
        assertNewestDayDeparture(c);
    }

    @Test
    public void testTwoDeparturesEmptyingTheNewestDayKeepAProjectedRunningSum() throws Exception {
        final NewestDay c = new NewestDay();
        c.selectTail = "sum(x) OVER w * 2 s FROM base WHERE x > 0 WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')";
        c.recomputeSql = "SELECT ts, sym, x, sum(x) OVER (PARTITION BY sym, timestamp_floor('d', ts) ORDER BY ts) * 2 s FROM base WHERE x > 0 ORDER BY ts, sym";
        c.s = new String[]{"3.0", "8.0", "10.0", "6.0"};
        assertNewestDayDeparture(c);
    }

    @Test
    public void testTwoDeparturesEmptyingTheNewestDayKeepTheRunningSumOfABerlinAnchor() throws Exception {
        // The Europe/Berlin day starts at 23:00Z in January, so the trigger runs an hour earlier in
        // UTC, all of it on 01-01, and the frontier's floor is 2025-12-31T23:00Z.
        final NewestDay c = new NewestDay();
        c.selectTail = "sum(x) OVER w s FROM base WHERE x > 0 WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00' 'Europe/Berlin')";
        c.hourBefore = "2026-01-01T22";
        c.hourAfter = "2026-01-01T23";
        c.recomputeSql = null;
        c.expectedLog = "live view O3 resume derived the frontier state [view=lv, frontier=2026-01-01T22:58:00.000000Z, "
                + "floor=2025-12-31T23:00:00.000000Z, openBelow=false, route=restore, rootMaxTs=2026-01-01T22:57:00.000000Z, rows=1]";
        assertNewestDayDeparture(c);
    }

    @Test
    public void testTwoDeparturesEmptyingTheNewestDayKeepTheRunningSumAndTheRangeFrameOfOneView() throws Exception {
        // The anchored sum and a ten-minute RANGE frame in one view: the frontier's floor is the
        // lower of the two, the day's start. s adds them: the frame of the late row at 23:59 holds
        // every row of the day, and the next day's row at 00:03 reaches back to 23:53. The frame
        // takes the first correction's floor down to 23:51, below the root at 23:57, so a resume
        // from that root repairs it.
        final NewestDay c = new NewestDay();
        c.isFirstCorrectionHeadMiss = false;
        c.selectTail = "sum(x) OVER w + sum(x) OVER (PARTITION BY sym ORDER BY ts RANGE BETWEEN '10' MINUTE PRECEDING AND CURRENT ROW) s "
                + "FROM base WHERE x > 0 WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')";
        c.recomputeSql = "SELECT ts, sym, x, sum(x) OVER (PARTITION BY sym, timestamp_floor('d', ts) ORDER BY ts) "
                + "+ sum(x) OVER (PARTITION BY sym ORDER BY ts RANGE BETWEEN '10' MINUTE PRECEDING AND CURRENT ROW) s FROM base WHERE x > 0 ORDER BY ts, sym";
        c.s = new String[]{"3.0", "8.0", "10.0", "11.0"};
        c.expectedLog = "live view O3 resume derived the frontier state [view=lv, frontier=2026-01-01T23:58:00.000000Z, "
                + "floor=2026-01-01T00:00:00.000000Z, openBelow=false, route=restore, rootMaxTs=2026-01-01T23:57:00.000000Z, rows=1]";
        assertNewestDayDeparture(c);
    }

    @Test
    public void testTwoDeparturesEmptyingTheNewestDayKeepTheRunningSumOverALostDay() throws Exception {
        // Over the day the base loses, below the trigger: the derivation restores the root at
        // 23:57, above that day, and every restart restores the view's timeline.
        final NewestDay c = new NewestDay();
        c.loseTheDayBelow();
        assertNewestDayDeparture(c);
    }

    @Test
    public void testTwoDeparturesEmptyingTheNewestDayAfterTheBaseLostTheDayBeforeKeepTheFrozenPrefix() throws Exception {
        // The base drops the day the frontier sits on between the two corrections: the derivation
        // restores the root at 23:57 and finds no base row above it to fold, so the root at 23:58
        // holds what the root at 23:57 held, 1.5. The late row at 23:59 after a restart folds over
        // it in order: 2.5.
        final NewestDay c = new NewestDay();
        c.betweenTheDepartures = job -> {
            execute("ALTER TABLE base DROP PARTITION LIST '2026-01-01'");
            drainWalQueue();
            driveRefreshToQuiescence(job);
        };
        c.foldRows = 0;
        c.isRestartBeforeTheLateRow = true;
        c.recomputeSql = null;
        c.s = new String[]{"1.5", "4.0", "2.5", "3.0"};
        assertNewestDayDeparture(c);
    }

    @Test
    public void testTwoDeparturesEmptyingTheNewestDayKeepTheRunningSumOfAKeyTheyNeverTouched() throws Exception {
        // A key the corrections never touched has rows of the day before on both sides of the root
        // at 23:57, and its newest row is the view's frontier: the derivation restores the root and
        // folds its rows above it with a's, so its late row adds to its day's sum.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final LiveViewEventRecorder events = new LiveViewEventRecorder();
        try {
            assertMemoryLeak(() -> {
                createDepartureView("TIMESTAMP", ANCHORED_DAILY_SUM, "");
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    driveSeedToCompletion(job, "lv");
                    commitDeparture(job, "('2026-01-01T23:50:00.000000Z', 'b', 10.0), ('2026-01-01T23:57:00.000000Z', 'a', 1.5)");
                    commitDeparture(job, "('2026-01-01T23:58:00.000000Z', 'a', 2.5), ('2026-01-01T23:58:10.000000Z', 'b', 1.0), "
                            + "('2026-01-01T23:58:20.000000Z', 'b', 2.0), ('2026-01-02T00:01:00.000000Z', 'a', 4.5)");
                    commitDeparture(job, "('2026-01-02T00:02:00.000000Z', 'a', 8.5)");
                    final long headMissRepairsBefore = countHeadMissRepairs(job);
                    commitDeparture(job, "('2026-01-02T00:01:00.000000Z', 'a', -4.5)");
                    Assert.assertEquals("the first correction takes a localized head miss", headMissRepairsBefore + 1, countHeadMissRepairs(job));
                    assertDepartureLadder("""
                            2026-01-01T23:57:00.000000Z -> 2
                            2026-01-02T00:01:00.000000Z -> 5
                            2026-01-02T00:02:00.000000Z -> 6
                            """);
                    final LiveViewInstance instance = departureView();
                    final long scanRowsBefore = instance.getO3ReplayScanRows();
                    events.start();
                    commitDeparture(job, "('2026-01-02T00:02:00.000000Z', 'a', -8.5)");
                    events.stop();
                    events.assertLogged(LiveViewEvent.O3_RESUME_FRONTIER_STATE_DERIVED, "[view=lv, frontier=2026-01-01T23:58:20.000000Z, "
                            + "floor=2026-01-01T00:00:00.000000Z, openBelow=false, route=restore, rootMaxTs=2026-01-01T23:57:00.000000Z, rows=3]");
                    Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.RESUME_FRONTIER_STATE_RESTORE_COUNT));
                    Assert.assertEquals("the replay's base row and the fold's three", 4, instance.getO3ReplayScanRows() - scanRowsBefore);
                    assertDepartureLadder("""
                            2026-01-01T23:57:00.000000Z -> 2
                            2026-01-01T23:58:20.000000Z -> 5
                            """);
                    commitDeparture(job, "('2026-01-01T23:59:00.000000Z', 'a', 1.0), ('2026-01-01T23:59:45.000000Z', 'b', 5.0)");
                }
                final String rows = """
                        ts\tsym\tx\ts
                        2026-01-01T23:50:00.000000Z\tb\t10.0\t10.0
                        2026-01-01T23:57:00.000000Z\ta\t1.5\t1.5
                        2026-01-01T23:58:00.000000Z\ta\t2.5\t4.0
                        2026-01-01T23:58:10.000000Z\tb\t1.0\t11.0
                        2026-01-01T23:58:20.000000Z\tb\t2.0\t13.0
                        2026-01-01T23:59:00.000000Z\ta\t1.0\t5.0
                        2026-01-01T23:59:45.000000Z\tb\t5.0\t18.0
                        """;
                assertDepartureRows(rows);
                assertMatchesRecompute(ANCHORED_DAILY_SUM_RECOMPUTE);
                for (int restart = 0; restart < 2; restart++) {
                    restartLiveViewsAndRecover();
                    assertDepartureRestored(rows);
                }
            });
        } finally {
            events.stop();
        }
    }

    @Test
    public void testTwoDeparturesEmptyingTheNewestDayKeepTheRunningSumsOfTwoThousandKeys() throws Exception {
        // A thousand keys with a row of the day before below the root at 23:57, which the derivation
        // restores, and a thousand with one between that root and the frontier, which it folds: the
        // maps it fills grow past their first size, and every key's late row adds to its day's sum.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> {
            createDepartureView("TIMESTAMP", ANCHORED_DAILY_SUM, "");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                final LiveViewInstance instance = commitTwoThousandKeysUnderTheNewestDay(job);
                final long scanRowsBefore = instance.getO3ReplayScanRows();
                commitDeparture(job, "('2026-01-02T00:02:00.000000Z', 'a', -8.5)");
                Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.RESUME_FRONTIER_STATE_RESTORE_COUNT));
                Assert.assertEquals("the replay's base row and the fold's thousand and one", 1_002, instance.getO3ReplayScanRows() - scanRowsBefore);
                assertDepartureLadder("""
                        2026-01-01T23:57:00.000000Z -> 1001
                        2026-01-01T23:58:00.000000Z -> 2002
                        """);
                commitDeparture(job, lateRowsOfTwoThousandKeys());
            }
            assertTwoThousandKeysAddedTheirLateRows();
            assertMatchesRecompute(ANCHORED_DAILY_SUM_RECOMPUTE);
            assertNoRefreshFaults("lv");
            restartLiveViewsAndRecover();
            assertRestoredFromTimeline("lv");
            assertTwoThousandKeysAddedTheirLateRows();
        });
    }

    @Test
    public void testTwoDeparturesEmptyingTheNewestDayOfTwoThousandKeysPastTheRefreshMemoryLimitInvalidateTheView() throws Exception {
        // The derivation of the two thousand keys' state breaches the view's refresh memory limit,
        // ahead of the resume's commit: the view is invalidated with the tracker's own message, and
        // the turn committed nothing - the timeline, the consumed base commit and the view's rows
        // stay as the first correction left them.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        // Fits everything the view does here; the derivation's charge supplies the breach.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_REFRESH_MEMORY_LIMIT_BYTES, 67_108_864);
        assertMemoryLeak(() -> {
            createDepartureView("TIMESTAMP", ANCHORED_DAILY_SUM, "");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                final LiveViewInstance instance = commitTwoThousandKeysUnderTheNewestDay(job);
                final long generationBefore = departureGeneration();
                final long processedBefore = instance.getLastProcessedSeqTxn();
                final AtomicBoolean hasBreached = new AtomicBoolean();
                hooks(job).setSimulateResumeFrontierStateFoldStart(() -> {
                    hasBreached.set(true);
                    LiveViewMidDrainFault.breach(instance.getMemoryTracker());
                });
                commitDeparture(job, "('2026-01-02T00:02:00.000000Z', 'a', -8.5)");
                Assert.assertTrue("the derivation must charge the view's tracker", hasBreached.get());
                Assert.assertTrue("a breach of the view's own limit invalidates it", instance.isInvalid());
                TestUtils.assertContains(instance.getInvalidationReason(), "query memory limit exceeded [workload=LIVE_VIEW_REFRESH");
                Assert.assertEquals("nothing publishes", generationBefore, departureGeneration());
                Assert.assertEquals("the correction stays unconsumed", processedBefore, instance.getLastProcessedSeqTxn());
                Assert.assertEquals(0, job.getStatsForTest().get(LiveViewRefreshStats.RESUME_FRONTIER_STATE_RESTORE_COUNT));
                assertDepartureLadder("""
                        2026-01-01T23:57:00.000000Z -> 1001
                        2026-01-02T00:01:00.000000Z -> 2002
                        2026-01-02T00:02:00.000000Z -> 2003
                        """);
                assertNoDepartureRepairMarker();
            }
            assertQuery("SELECT count() FROM lv")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n2003\n");
            assertQuery("SELECT view_status FROM live_views() WHERE view_name = 'lv'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("view_status\ninvalid\n");
        });
    }

    @Test
    public void testTwoDeparturesOverARootAtTheFrontierKeepThatRoot() throws Exception {
        // A root sits at the frontier the second correction leaves, and counts every row at or
        // below it: the derivation restores it with no fold, and the truncate keeps it, so the
        // splice's seal only re-stamps the head on it.
        assertTwoDeparturesOverARootAtTheFrontier(false);
    }

    @Test
    public void testTwoDeparturesOverARootAtTheFrontierWithTheChainDeclinedKeepThatRoot() throws Exception {
        // As above, with the chain declined: the watermark publishes the root at the frontier.
        assertTwoDeparturesOverARootAtTheFrontier(true);
    }

    @Test
    public void testTwoDeparturesOverARootAtTheFrontierWhoseTruncateFailsSealTheRestoredRootState() throws Exception {
        // The splice's truncate at the frontier fails after writing its metadata and before the
        // superblock names it, so the timeline retires, and the seal at the frontier opens a fresh
        // history on the state the derivation restored there. The fault is armed at the truncate's
        // own marker, the turn's second, and disarmed ahead of the seal.
        final AtomicReference<LiveViewRefreshJob> faultedJob = new AtomicReference<>();
        final AtomicInteger markerRenames = new AtomicInteger();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public int rename(LPSZ from, LPSZ to) {
                final int result = super.rename(from, to);
                final LiveViewRefreshJob job = faultedJob.get();
                if (job != null
                        && result == Files.FILES_RENAME_OK
                        && Utf8s.endsWithAscii(to, LiveViewCheckpointLayout.REPAIRING_MARKER_FILE_NAME)
                        && markerRenames.incrementAndGet() == 2) {
                    job.setCheckpointTimelineTestFailureStage(LiveViewCheckpointTimelineStoreWriter.TEST_FAIL_AFTER_METADATA_PUBLISH);
                }
                return result;
            }
        };
        assertTwoDeparturesOverARootAtTheFrontierWhoseTruncateFails(ff, false, job -> {
            faultedJob.set(job);
            hooks(job).setSimulateResumeHeadSealStart(() -> job.setCheckpointTimelineTestFailureStage(0));
        }, () -> {
            faultedJob.set(null);
            Assert.assertEquals("the splice's marker and the truncate's", 2, markerRenames.get());
        });
    }

    @Test
    public void testTwoDeparturesOverARootAtTheFrontierWithTheChainDeclinedWhoseTruncateFailsSealTheRestoredRootState() throws Exception {
        // The truncate at the frontier fails on a metadata segment and retires the timeline, and
        // the seal at the frontier opens a fresh history on the state the derivation restored there.
        final LiveViewCheckpointDiskFullFault fault = new LiveViewCheckpointDiskFullFault();
        assertTwoDeparturesOverARootAtTheFrontierWhoseTruncateFails(
                fault,
                true,
                job -> hooks(job).setSimulateResumeHeadSealStart(
                        () -> fault.arm(LiveViewCheckpointDiskFullFault.OP_ALLOCATE, LiveViewCheckpointLayout.META_DIR_NAME, 1)
                ),
                () -> {
                    fault.disarm();
                    Assert.assertNotNull("the truncate at the frontier must reach its metadata segment", fault.getFailedFile());
                }
        );
    }

    @Test
    public void testTwoDeparturesOverARootAtTheFrontierWhoseLookupFailsWarmTheStateAndReplaceThatRoot() throws Exception {
        // The read of the timeline that looks up the root at the frontier fails once: the resume
        // takes it for no root and folds the day from its start, then the truncate drops the root
        // at the frontier and the seal replaces it on the folded state.
        assertTwoDeparturesOverARootAtTheFrontierWhoseRestoreFails(
                false,
                1,
                "could not read the live view checkpoint root below the frontier, deriving its state from the base [view=lv, "
                        + "frontier=2026-01-01T23:58:00.000000Z",
                ""
        );
    }

    @Test
    public void testTwoDeparturesOverARootAtTheFrontierWhoseRestoreFailsWarmTheStateAndReplaceThatRoot() throws Exception {
        // The restore of the root at the frontier fails on a file that is gone, which no retry gets
        // past: the resume folds the day from its start over an identity runtime instead.
        assertTwoDeparturesOverARootAtTheFrontierWhoseRestoreFails(
                false,
                2,
                "could not restore live view O3 resume anchor [view=lv, anchorMaxTs=2026-01-01T23:58:00.000000Z",
                "2026-01-01T23:58:00.000000Z"
        );
    }

    @Test
    public void testTwoDeparturesOverARootAtTheFrontierWithTheChainDeclinedWhoseRestoreFailsWarmTheStateAndReplaceThatRoot() throws Exception {
        // As above, with the chain declined: the resume holds no capture, so its truncate at the
        // frontier runs after its commit. The restore of the root at the frontier failed, so that
        // truncate drops the root there too, rather than keep it for the watermark to publish, and
        // the seal puts a new root at the frontier on the folded state.
        assertTwoDeparturesOverARootAtTheFrontierWhoseRestoreFails(
                true,
                2,
                "could not restore live view O3 resume anchor [view=lv, anchorMaxTs=2026-01-01T23:58:00.000000Z",
                "2026-01-01T23:58:00.000000Z"
        );
    }

    @Test
    public void testAFaultInTheFrontierStateDerivationOfTwoDeparturesRepeatsTheRepair() throws Exception {
        // The derivation faults once, ahead of the resume's commit: the timeline, the view's table
        // and its rows stay as the first correction left them, with the window-state debt on the
        // view. The recovery restores the runtime in place from that timeline, and the repair runs
        // again, derives the state and seals it.
        final NewestDay c = new NewestDay();
        c.refreshFaults = 1;
        c.betweenTheDepartures = job -> {
            final LiveViewInstance instance = departureView();
            final long generationBefore = departureGeneration();
            hooks(job).setSimulateResumeFrontierStateFoldStart(() -> {
                Assert.assertEquals("ahead of the commit", generationBefore, departureGeneration());
                Assert.assertTrue("the derivation rewrites the runtime", instance.isWindowStateDirty());
                assertNoDepartureRepairMarker();
                throw CairoException.critical(0).put("simulated live view frontier state fold fault");
            });
        };
        assertNewestDayDeparture(c);
    }

    @Test
    public void testACrashBetweenTheFrontierTruncateAndTheSealOfTwoDeparturesRebuildsOnRestart() throws Exception {
        // A crash after the truncate at the frontier published and ahead of the seal leaves the
        // truncate's marker, which records no seqTxn and reads as live: the restart rebuilds from
        // the applied base, which lost nothing, and the late row folds over the rebuilt state.
        assertACrashBetweenTheFrontierTruncateAndTheSeal(false);
    }

    @Test
    public void testACrashBetweenTheFrontierTruncateAndTheSealOfTwoDeparturesOverALostDayBlocksTheRestart() throws Exception {
        // As above, over a base that lost a day the view keeps: the restatement guard refuses the
        // rebuild, and the view stops with every row it holds.
        assertACrashBetweenTheFrontierTruncateAndTheSeal(true);
    }

    @Test
    public void testTwoDeparturesWhoseMarkerClearFailsRestoreTheFrontierRootAfterARestart() throws Exception {
        assertTwoDeparturesWhoseMarkerClearFails(false);
    }

    @Test
    public void testTwoDeparturesWithTheChainDeclinedWhoseMarkerClearFailsRestoreTheFrontierRootAfterARestart() throws Exception {
        assertTwoDeparturesWhoseMarkerClearFails(true);
    }

    @Test
    public void testTwoDeparturesInsideASealPauseRetireTheTimelineAndRepairTheLateRowFromTheBase() throws Exception {
        // A seal pause holds the seal at the frontier, so the timeline retires. Past the pause, the
        // late row repairs from the base, which holds every row of its day.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> {
            createDepartureView("TIMESTAMP", ANCHORED_DAILY_SUM, "");
            final NewestDay c = new NewestDay();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                final LiveViewInstance instance = commitTheNewestDayAndItsFirstCorrection(job, c);
                final long resetsBefore = instance.getCheckpointTimelineResets();
                hooks(job).setSimulateResumeHeadSealStart(() -> instance.setSealCooldownUntilUs(currentMicros + Micros.MINUTE_MICROS));
                commitDeparture(job, c.row(c.after(2), "-8.5"));
                hooks(job).setSimulateResumeHeadSealStart(null);
                Assert.assertTrue(instance.isSealOnCooldown(currentMicros));
                Assert.assertEquals("the resume derived the frontier's state", 1, job.getStatsForTest().get(LiveViewRefreshStats.RESUME_FRONTIER_STATE_RESTORE_COUNT));
                Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.SPLICE_FRONTIER_TRUNCATE_COUNT));
                Assert.assertEquals("the held seal retires the timeline", resetsBefore + 1, instance.getCheckpointTimelineResets());
                Assert.assertEquals("a held seal is no failed one", 0, instance.getCheckpointSealFailures());
                assertNoDepartureTimeline();
                assertNoDepartureRepairMarker();
                assertDepartureRows(c.rows(2));
                setCurrentMicros(currentMicros + Micros.MINUTE_MICROS + Micros.SECOND_MICROS);
                commitDeparture(job, c.row(c.before(59), "1.0"));
                commitDeparture(job, c.row(c.after(3), "3.0"));
            }
            assertDepartureRows(c.rows(4));
            assertMatchesRecompute(ANCHORED_DAILY_SUM_RECOMPUTE);
            for (int restart = 0; restart < 2; restart++) {
                restartLiveViewsAndRecover();
                assertDepartureRestored(c.rows(4));
            }
        });
    }

    @Test
    public void testTwoDeparturesLeavingTheOnlyRowBelowTheAnchorWarmTheStateAndOpenAFreshHistory() throws Exception {
        // The view's only row below the anchor is the frontier, and no root sits at or below it:
        // the resume folds the day from its start, and the truncate at the frontier keeps no root,
        // so the seal opens a fresh history there on the folded state.
        assertTwoDeparturesLeavingTheOnlyRowBelowTheAnchor(false);
    }

    @Test
    public void testTwoDeparturesWithTheChainDeclinedLeavingTheOnlyRowBelowTheAnchorWarmTheStateAndOpenAFreshHistory() throws Exception {
        assertTwoDeparturesLeavingTheOnlyRowBelowTheAnchor(true);
    }

    @Test
    public void testTwoDeparturesBelowAHeadMissFloorKeepTheRangeFrameRows() throws Exception {
        // A ten-minute RANGE frame. The first correction's head miss warms from 23:51, ten minutes
        // below it, so the root it re-versions at 00:01 holds none of the rows of 23:49 and 23:50.
        // The second resumes from that root and leaves the frontier at 23:58, whose frame reaches
        // back to 23:48: the root at 23:40 sits below that, so the resume folds the frame's eight
        // base rows into an identity runtime.
        assertTwoDeparturesBelowAHeadMissFloor(false, 0, null);
    }

    @Test
    public void testTwoDeparturesBelowAHeadMissFloorWithTheChainDeclinedKeepTheRangeFrameRows() throws Exception {
        assertTwoDeparturesBelowAHeadMissFloor(true, 0, null);
    }

    @Test
    public void testTwoDeparturesBelowAHeadMissFloorKeepTheRangeFrameRowsAcrossADayPartition() throws Exception {
        // Seven minutes later, so the frontier sits at 00:05 and the frame the resume folds starts
        // on the day partition below it, at 23:55.
        assertTwoDeparturesBelowAHeadMissFloor(false, 7, null);
    }

    @Test
    public void testTwoDeparturesBelowAHeadMissFloorKeepTheRangeFrameRowsOverPagesOfFourRows() throws Exception {
        // The fold reads the frame four base rows a page frame at a time.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 4);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 4);
        assertTwoDeparturesBelowAHeadMissFloor(false, 0, null);
    }

    @Test
    public void testTwoDeparturesBelowAHeadMissFloorKeepTheRangeFrameRowsOverAParquetDay() throws Exception {
        // The day the frame sits on goes to parquet between the two corrections, so the fold reads
        // the frame there.
        assertTwoDeparturesBelowAHeadMissFloor(false, 0, this::convertTheDayBeforeToParquet);
    }

    @Test
    public void testCrashAfterAZeroRowResumeCommitsRebuildsUnderItsMarker() throws Exception {
        // A crash after the replacement commit and ahead of the watermark leaves the truncated
        // generation under the truncate's marker, which reads as live: the restart rebuilds from
        // the applied base, which lost nothing here.
        assertCrashAfterAZeroRowResumeCommits(false);
    }

    @Test
    public void testCrashAfterAZeroRowResumeCommitsOverALostDayBlocksTheRestart() throws Exception {
        // As above, over a base that lost a day the view keeps: the restatement guard refuses the
        // rebuild, and the view stops with every row it holds.
        assertCrashAfterAZeroRowResumeCommits(true);
    }

    @Test
    public void testZeroRowResumeInsideASealPauseRetiresItsTruncatedTimeline() throws Exception {
        // A seal pause holds the watermark that would publish the root at the frontier, as it
        // holds every checkpoint write, and a truncated timeline whose closing write is held
        // retires: the cooldown declines the publication without counting a failure. Past the
        // pause, the next row opens a fresh history.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
        assertMemoryLeak(() -> {
            createDepartureView("TIMESTAMP", DEPARTURE_SUM + " s FROM base WHERE x > 0", "");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                final LiveViewInstance instance = commitTwoRootsAboveTheLostDay(job, false);
                final long resetsBefore = instance.getCheckpointTimelineResets();
                // The pause a third seal failure in a row arms, set just ahead of the publication.
                hooks(job).setSimulateResumeHeadSealStart(() -> instance.setSealCooldownUntilUs(currentMicros + Micros.MINUTE_MICROS));
                commitDeparture(job, "('2026-01-01T00:02:00.000000Z', 'a', -2.5)");
                hooks(job).setSimulateResumeHeadSealStart(null);
                Assert.assertTrue(instance.isSealOnCooldown(currentMicros));
                assertZeroRowResumeRetired(job, instance, resetsBefore, 0);
                assertDepartureRows(CHAIN_DECLINED_DEPARTURE_ROWS);
                setCurrentMicros(currentMicros + Micros.MINUTE_MICROS + Micros.SECOND_MICROS);
                commitDeparture(job, SINGLE_DEPARTURE_FORWARD_ROW);
                Assert.assertEquals("the next row opens a fresh history", 1, departureGeneration());
                assertDepartureLadder("2026-01-01T00:05:00.000000Z -> 3\n");
                Assert.assertEquals(0, instance.getCheckpointSealFailures());
            }
            assertNoRefreshFaults("lv");
            assertDepartureRestoresTwiceAfterARetiredZeroRowResume();
        });
    }

    @Test
    public void testZeroRowResumeWhoseMarkerClearFailsRestoresAfterARestart() throws Exception {
        // The clear of the truncate's marker fails once the watermark has published, so the
        // marker stays behind: the generation stands two past the one it names, so a restart reads
        // it as stale, clears it and restores the view from the root at its frontier.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
        final AtomicBoolean isMarkerRemovalFailing = new AtomicBoolean();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public boolean removeQuiet(LPSZ name) {
                if (isMarkerRemovalFailing.get() && Utf8s.endsWithAscii(name, LiveViewCheckpointLayout.REPAIRING_MARKER_FILE_NAME)) {
                    return false;
                }
                return super.removeQuiet(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            createDepartureView("TIMESTAMP", DEPARTURE_SUM + " s FROM base WHERE x > 0", "");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                commitTwoRootsAboveTheLostDay(job, false);
                final long generationBefore = departureGeneration();
                hooks(job).setSimulateResumeHeadSealStart(() -> isMarkerRemovalFailing.set(true));
                commitDeparture(job, "('2026-01-01T00:02:00.000000Z', 'a', -2.5)");
                isMarkerRemovalFailing.set(false);
                Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.TRUNCATE_ZERO_ROW_KEEP_COUNT));
                Assert.assertEquals("the truncate and the watermark", generationBefore + 2, departureGeneration());
                try (Path dir = departureCheckpointsDir()) {
                    Assert.assertTrue("the marker the clear failed on stays", LiveViewCheckpointRepairMarker.exists(configuration.getFilesFacade(), dir));
                    Assert.assertEquals(
                            "it names the generation the truncate replaced",
                            generationBefore,
                            LiveViewCheckpointRepairMarker.readBaseGeneration(configuration, dir)
                    );
                }
            }
            assertDepartureRows(CHAIN_DECLINED_DEPARTURE_ROWS);
            assertNoRefreshFaults("lv");
            restartLiveViewsAndRecover();
            assertDepartureRestored(CHAIN_DECLINED_DEPARTURE_ROWS);
            assertNoDepartureRepairMarker();
            assertDepartureRestoresTwice(CHAIN_DECLINED_DEPARTURE_ROWS, SINGLE_DEPARTURE_FORWARD_ROW, """
                    2026-01-01T00:05:00.000000Z\ta\t4.5\t6.5
                    """);
        });
    }

    @Test
    public void testZeroRowResumeAtAFrontierTheApplyHasNotReachedRetiresItsTruncatedTimeline() throws Exception {
        // A late row the filter rejects below the departed row, resumed from the root at the
        // view's frontier with the view's writer busy: the replacement commit removes nothing, so
        // the table's frontier is the anchor either way, but the row count the publication is
        // held to cannot be taken while the commit waits for its apply. The publication declines
        // without counting a failure, and the truncated timeline retires; the next row opens a
        // fresh history.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
        assertMemoryLeak(() -> {
            createDepartureView("TIMESTAMP", DEPARTURE_SUM + " s FROM base WHERE x > 0", "");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                departTheNewestRowWithTheChainDeclined(job, "-2.5");
                final LiveViewInstance instance = departureView();
                final long resetsBefore = instance.getCheckpointTimelineResets();
                final AtomicLong frontierAtThePublication = new AtomicLong(Numbers.LONG_NULL);
                execute("INSERT INTO base VALUES ('2026-01-01T00:01:30.000000Z', 'b', -1.0)");
                drainWalQueue();
                try (TableWriter ignore = engine.getWriter(instance.getLiveViewToken(), "test holds the view's writer")) {
                    hooks(job).setSimulateResumeHeadSealStart(() -> {
                        try (TableReader reader = engine.getReader(instance.getLiveViewToken())) {
                            frontierAtThePublication.set(reader.getMaxTimestamp());
                        }
                    });
                    runOneDeparturePass(job);
                    hooks(job).setSimulateResumeHeadSealStart(null);
                }
                Assert.assertEquals("the frontier is the anchor", ts("2026-01-01T00:01:00.000000Z"), frontierAtThePublication.get());
                Assert.assertEquals("the truncated timeline retires", resetsBefore + 1, instance.getCheckpointTimelineResets());
                Assert.assertEquals("a declined publication is no failed one", 0, instance.getCheckpointSealFailures());
                Assert.assertEquals("the departure's keep alone", 1, job.getStatsForTest().get(LiveViewRefreshStats.TRUNCATE_ZERO_ROW_KEEP_COUNT));
                assertNoDepartureTimeline();
                assertNoDepartureRepairMarker();
                driveRefreshToQuiescence(job);
                assertDepartureRows(CHAIN_DECLINED_DEPARTURE_ROWS);
                commitDeparture(job, SINGLE_DEPARTURE_FORWARD_ROW);
                Assert.assertEquals("the next row opens a fresh history", 1, departureGeneration());
                assertDepartureLadder("2026-01-01T00:05:00.000000Z -> 3\n");
            }
            assertNoRefreshFaults("lv");
            assertDepartureRestoresTwiceAfterARetiredZeroRowResume();
        });
    }

    @Test
    public void testZeroRowResumeWhosePrefixTruncateFailsPublishesNothing() throws Exception {
        // The truncate ahead of the replacement commit fails after its pre-commit repair marker
        // became durable, so the resume holds no prefix and defers the retire until the
        // replacement commit lands: its zero-row replay publishes nothing, the timeline retires
        // after the commit, and the next row opens a fresh history.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
        final LiveViewEventRecorder events = new LiveViewEventRecorder();
        try {
            assertMemoryLeak(() -> {
                createDepartureView("TIMESTAMP", DEPARTURE_SUM + " s FROM base WHERE x > 0", "");
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    driveSeedToCompletion(job, "lv");
                    final LiveViewInstance instance = commitTwoRootsAboveTheLostDay(job, false);
                    final long resetsBefore = instance.getCheckpointTimelineResets();
                    final AtomicBoolean hasReachedThePublication = new AtomicBoolean();
                    hooks(job).setSimulateResumeHeadSealStart(() -> hasReachedThePublication.set(true));
                    job.setCheckpointTimelineTestFailureStage(LiveViewCheckpointTimelineStoreWriter.TEST_FAIL_AFTER_METADATA_PUBLISH);
                    events.start();
                    execute("INSERT INTO base VALUES ('2026-01-01T00:02:00.000000Z', 'a', -2.5)");
                    drainWalQueue();
                    // The observer runs immediately ahead of every live view commit; the first
                    // one the refresh makes is the replacement commit.
                    final AtomicInteger commits = new AtomicInteger();
                    final AtomicBoolean isTimelineOnDiskAtCommit = new AtomicBoolean();
                    final AtomicBoolean isMarkerOnDiskAtCommit = new AtomicBoolean();
                    CairoEngine.setRoleSwitchMintObserver(() -> {
                        if (commits.getAndIncrement() == 0) {
                            isTimelineOnDiskAtCommit.set(isDepartureTimelineOnDisk());
                            isMarkerOnDiskAtCommit.set(isDepartureRepairMarkerOnDisk());
                        }
                    });
                    try {
                        driveRefreshToQuiescence(job);
                    } finally {
                        CairoEngine.setRoleSwitchMintObserver(null);
                    }
                    events.stop();
                    job.setCheckpointTimelineTestFailureStage(0);
                    hooks(job).setSimulateResumeHeadSealStart(null);
                    events.assertLogged(LiveViewEvent.TIMELINE_PREFIX_PRESERVE_FAILED_RETIRE_DEFERRED, "[view=lv");
                    Assert.assertTrue("the refresh reaches the replacement commit", commits.get() > 0);
                    Assert.assertTrue("the timeline stands until the replacement commit", isTimelineOnDiskAtCommit.get());
                    Assert.assertTrue("the marker guards the replacement commit", isMarkerOnDiskAtCommit.get());
                    Assert.assertFalse("a resume holding no prefix publishes nothing", hasReachedThePublication.get());
                    assertZeroRowResumeRetired(job, instance, resetsBefore, 0);
                    assertDepartureRows(CHAIN_DECLINED_DEPARTURE_ROWS);
                    commitDeparture(job, SINGLE_DEPARTURE_FORWARD_ROW);
                    Assert.assertEquals("the next row opens a fresh history", 1, departureGeneration());
                    assertDepartureLadder("2026-01-01T00:05:00.000000Z -> 3\n");
                }
                assertNoRefreshFaults("lv");
                assertDepartureRestoresTwiceAfterARetiredZeroRowResume();
            });
        } finally {
            events.stop();
        }
    }

    @Test
    public void testZeroRowResumeWhoseFrontierCannotBeReadRetiresItsTruncatedTimeline() throws Exception {
        // The read of the view's frontier after the replacement fails, so the resume cannot tell
        // which root sits there: it retires the truncated timeline, as before, and the next row
        // opens a fresh history.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
        final AtomicReference<String> failedOpenDir = new AtomicReference<>();
        final AtomicInteger failedOpens = new AtomicInteger();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                final String dirName = failedOpenDir.get();
                if (dirName != null
                        && Utf8s.containsAscii(name, Files.SEPARATOR + dirName + Files.SEPARATOR)
                        && Utf8s.endsWithAscii(name, Files.SEPARATOR + TableUtils.TXN_FILE_NAME)
                        && failedOpenDir.compareAndSet(dirName, null)) {
                    failedOpens.incrementAndGet();
                    return -1;
                }
                return super.openRO(name);
            }
        };
        final LiveViewEventRecorder events = new LiveViewEventRecorder();
        try {
            assertMemoryLeak(ff, () -> {
                createDepartureView("TIMESTAMP", DEPARTURE_SUM + " s FROM base WHERE x > 0", "");
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    driveSeedToCompletion(job, "lv");
                    final LiveViewInstance instance = commitTwoRootsAboveTheLostDay(job, false);
                    final long resetsBefore = instance.getCheckpointTimelineResets();
                    hooks(job).setSimulateResumeHeadSealStart(() -> {
                        // No pooled reader of the view's table may serve the read, so it opens the
                        // table's files: locking its readers closes the idle ones.
                        Assert.assertTrue(engine.lockReaders(instance.getLiveViewToken()));
                        engine.unlockReaders(instance.getLiveViewToken());
                        failedOpenDir.set(instance.getLiveViewToken().getDirName());
                    });
                    events.start();
                    commitDeparture(job, "('2026-01-01T00:02:00.000000Z', 'a', -2.5)");
                    events.stop();
                    hooks(job).setSimulateResumeHeadSealStart(null);
                    Assert.assertEquals("the read of the frontier fails", 1, failedOpens.get());
                    events.assertLogged(LiveViewEvent.O3_RESUME_FRONTIER_UNREADABLE, "[view=lv, error=");
                    assertZeroRowResumeRetired(job, instance, resetsBefore, 0);
                    assertDepartureRows(CHAIN_DECLINED_DEPARTURE_ROWS);
                    commitDeparture(job, SINGLE_DEPARTURE_FORWARD_ROW);
                    Assert.assertEquals("the next row opens a fresh history", 1, departureGeneration());
                    assertDepartureLadder("2026-01-01T00:05:00.000000Z -> 3\n");
                }
                assertDepartureRestoresTwiceAfterARetiredZeroRowResume();
            });
        } finally {
            events.stop();
        }
    }

    @Test
    public void testZeroRowResumeWhosePublicationFailsRetiresItsTruncatedTimeline() throws Exception {
        // The watermark that would publish the root at the frontier at the repair commit fails:
        // it counts as a failed seal, and the truncated timeline retires, as when the closing seal
        // of a truncating resume fails. The next row opens a fresh history.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
        assertMemoryLeak(() -> {
            createDepartureView("TIMESTAMP", DEPARTURE_SUM + " s FROM base WHERE x > 0", "");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                final LiveViewInstance instance = commitTwoRootsAboveTheLostDay(job, false);
                final long resetsBefore = instance.getCheckpointTimelineResets();
                final AtomicBoolean hasReachedThePublication = new AtomicBoolean();
                hooks(job).setSimulateResumeHeadSealStart(() -> {
                    job.setCheckpointTimelineTestFailureStage(LiveViewCheckpointTimelineStoreWriter.TEST_FAIL_AFTER_METADATA_PUBLISH);
                    hasReachedThePublication.set(true);
                });
                commitDeparture(job, "('2026-01-01T00:02:00.000000Z', 'a', -2.5)");
                job.setCheckpointTimelineTestFailureStage(0);
                hooks(job).setSimulateResumeHeadSealStart(null);
                Assert.assertTrue("the zero-row resume must reach its publication", hasReachedThePublication.get());
                assertZeroRowResumeRetired(job, instance, resetsBefore, 1);
                assertDepartureRows(CHAIN_DECLINED_DEPARTURE_ROWS);
                commitDeparture(job, SINGLE_DEPARTURE_FORWARD_ROW);
                Assert.assertEquals("the next row opens a fresh history", 1, departureGeneration());
                assertDepartureLadder("2026-01-01T00:05:00.000000Z -> 3\n");
            }
            assertDepartureRestoresTwiceAfterARetiredZeroRowResume();
        });
    }

    @Test
    public void testZeroRowResumeWhoseReplacementDidNotApplyRetiresItsTruncatedTimeline() throws Exception {
        // The view's writer is busy when the resume applies its replacement, so the table still
        // holds the departed row above the anchor: no root sits at that frontier, and the resume
        // retires the truncated timeline, as before. The next turn applies the replacement.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
        assertMemoryLeak(() -> {
            createDepartureView("TIMESTAMP", DEPARTURE_SUM + " s FROM base WHERE x > 0", "");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                final LiveViewInstance instance = commitTwoRootsAboveTheLostDay(job, false);
                final long resetsBefore = instance.getCheckpointTimelineResets();
                final AtomicLong frontierAtThePublication = new AtomicLong(Numbers.LONG_NULL);
                execute("INSERT INTO base VALUES ('2026-01-01T00:02:00.000000Z', 'a', -2.5)");
                drainWalQueue();
                try (TableWriter ignore = engine.getWriter(instance.getLiveViewToken(), "test holds the view's writer")) {
                    hooks(job).setSimulateResumeHeadSealStart(() -> {
                        try (TableReader reader = engine.getReader(instance.getLiveViewToken())) {
                            frontierAtThePublication.set(reader.getMaxTimestamp());
                        }
                    });
                    runOneDeparturePass(job);
                    hooks(job).setSimulateResumeHeadSealStart(null);
                }
                Assert.assertEquals(
                        "the replacement has not applied",
                        ts("2026-01-01T00:02:00.000000Z"),
                        frontierAtThePublication.get()
                );
                assertZeroRowResumeRetired(job, instance, resetsBefore, 0);
                driveRefreshToQuiescence(job);
                assertDepartureRows(CHAIN_DECLINED_DEPARTURE_ROWS);
                commitDeparture(job, SINGLE_DEPARTURE_FORWARD_ROW);
                Assert.assertEquals("the next row opens a fresh history", 1, departureGeneration());
                assertDepartureLadder("2026-01-01T00:05:00.000000Z -> 3\n");
            }
            assertDepartureRestoresTwiceAfterARetiredZeroRowResume();
        });
    }

    @Test
    public void testZeroRowResumeWhoseRootAtTheFrontierCannotBeReadRetiresItsTruncatedTimeline() throws Exception {
        // The read of the root at the frontier fails, so the resume cannot vet the root its
        // watermark would publish: it retires the truncated timeline, as before.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
        final AtomicBoolean isMetaSegmentOpenFailing = new AtomicBoolean();
        final AtomicInteger failedOpens = new AtomicInteger();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (Utf8s.containsAscii(name, Files.SEPARATOR + LiveViewCheckpointLayout.META_DIR_NAME + Files.SEPARATOR + LiveViewCheckpointLayout.META_SEGMENT_PREFIX)
                        && isMetaSegmentOpenFailing.compareAndSet(true, false)) {
                    failedOpens.incrementAndGet();
                    return -1;
                }
                return super.openRO(name);
            }
        };
        final LiveViewEventRecorder events = new LiveViewEventRecorder();
        try {
            assertMemoryLeak(ff, () -> {
                createDepartureView("TIMESTAMP", DEPARTURE_SUM + " s FROM base WHERE x > 0", "");
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    driveSeedToCompletion(job, "lv");
                    final LiveViewInstance instance = commitTwoRootsAboveTheLostDay(job, false);
                    final long resetsBefore = instance.getCheckpointTimelineResets();
                    hooks(job).setSimulateResumeHeadSealStart(() -> isMetaSegmentOpenFailing.set(true));
                    events.start();
                    commitDeparture(job, "('2026-01-01T00:02:00.000000Z', 'a', -2.5)");
                    events.stop();
                    hooks(job).setSimulateResumeHeadSealStart(null);
                    Assert.assertEquals("the read of the root at the frontier fails", 1, failedOpens.get());
                    events.assertLogged(LiveViewEvent.ROOT_AT_FRONTIER_UNREADABLE, "[view=lv, frontier=2026-01-01T00:01:00.000000Z, error=");
                    assertZeroRowResumeRetired(job, instance, resetsBefore, 0);
                }
                assertDepartureRows(CHAIN_DECLINED_DEPARTURE_ROWS);
                assertNoRefreshFaults("lv");
            });
        } finally {
            events.stop();
        }
    }

    @Test
    public void testDepartureThenABaseColumnAddedRestoresTheRuntimeInPlace() throws Exception {
        // An unreferenced ADD COLUMN between the departure and the next late row drifts the
        // compiled plan, and the drift recovery restores the runtime from the timeline the
        // departure left. A root above the frontier would fail that restore's row count and
        // rebuild the view from a base that lost a day of its rows.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final LiveViewEventRecorder events = new LiveViewEventRecorder();
        events.start();
        try {
            assertMemoryLeak(() -> {
                createDepartureView("TIMESTAMP", DEPARTURE_SUM + " s FROM base WHERE x > 0", "");
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    driveSeedToCompletion(job, "lv");
                    commitSingleDeparture(job);
                    execute("ALTER TABLE base ADD COLUMN extra INT");
                    drainWalQueue();
                    commitDeparture(job, "('2026-01-01T00:01:30.000000Z', 'a', 3.0, NULL)");
                    assertDepartureLadder("""
                            2025-12-31T12:00:00.000000Z -> 1
                            2026-01-01T00:01:00.000000Z -> 2
                            2026-01-01T00:02:00.000000Z -> 4
                            """);
                }
                final LiveViewInstance instance = departureView();
                events.assertLogged(LiveViewEvent.RUNTIME_RESTORED, "[view=lv, cause=base table metadata change");
                Assert.assertEquals(1, instance.getCheckpointRuntimeRestores());
                Assert.assertEquals("the restore must not fall back to a rebuild", 0, instance.getCheckpointRebuildAttempts());
                Assert.assertEquals("the drift is the one fault", 1, instance.getRefreshFaultCount());
                Assert.assertFalse(instance.isCheckpointRecoveryBlocked());
                final String rows = """
                        ts\tsym\tx\ts
                        2025-12-31T12:00:00.000000Z\ta\t0.5\t0.5
                        2026-01-01T00:01:00.000000Z\ta\t1.5\t2.0
                        2026-01-01T00:01:30.000000Z\ta\t3.0\t5.0
                        2026-01-01T00:02:00.000000Z\ta\t2.5\t7.0
                        """;
                assertDepartureRows(rows);
                assertDepartureRestoresTwice(rows, "('2026-01-01T00:05:00.000000Z', 'a', 4.5, NULL)", """
                        2026-01-01T00:05:00.000000Z\ta\t4.5\t10.0
                        """);
            });
        } finally {
            events.stop();
        }
    }

    @Test
    public void testDepartureThenABaseTruncateRestores() throws Exception {
        // TRUNCATE is base data removal, which the view walks past keeping its rows. A restart
        // after it must restore them from the timeline: the base it would rebuild from is empty.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> {
            createDepartureView("TIMESTAMP", DEPARTURE_SUM + " s FROM base WHERE x > 0", "");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                commitSingleDeparture(job);
                execute("TRUNCATE TABLE base");
                drainWalQueue();
                driveRefreshToQuiescence(job);
            }
            final String rows = singleDepartureRows("0.5", "2.0", "4.5");
            assertDepartureRows(rows);
            assertNoRefreshFaults("lv");
            assertDepartureRestoresTwice(rows, SINGLE_DEPARTURE_FORWARD_ROW, """
                    2026-01-01T00:05:00.000000Z\ta\t4.5\t8.5
                    """);
        });
    }

    @Test
    public void testDepartureThenAMidDrainFaultRestoresTheRuntimeInPlace() throws Exception {
        // The forward drain after the departure takes two commits in one pass and fails on the
        // second, with the first one's row already in the accumulators, and the recovery
        // restores the runtime in place from the timeline the departure left.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault("ts", "x", "sym");
        assertMemoryLeak(fault.facade(), () -> {
            createDepartureView("TIMESTAMP", DEPARTURE_SUM + " s FROM base WHERE x > 0", "");
            fault.of(engine.verifyTableName("base").getDirName());
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                commitSingleDeparture(job);
                // A row the filter rejects, then two provably clean commits. The first goes in
                // on its own turn, with no row to seal; the next two coalesce behind it and drain
                // through the raw WAL in one pass, which puts the failure after a row that pass
                // has already fed, above the root the departure left at the frontier.
                execute("INSERT INTO base VALUES ('2026-01-01T00:03:30.000000Z', 'a', -1.0)");
                drainWalQueue();
                execute("INSERT INTO base VALUES ('2026-01-01T00:04:00.000000Z', 'a', 8.0)");
                execute("INSERT INTO base VALUES ('2026-01-01T00:05:00.000000Z', 'a', 4.5)");
                drainWalQueue();
                runOneDeparturePass(job);
                assertDepartureRows(singleDepartureRows("0.5", "2.0", "4.5"));
                assertDepartureLadder(SINGLE_DEPARTURE_LADDER);
                fault.arm(1);
                runOneDeparturePass(job);
                Assert.assertTrue("the drain must have met the fault", fault.hasFired());
                driveRefreshToQuiescence(job);
            }
            final LiveViewInstance instance = departureView();
            Assert.assertEquals(1, instance.getCheckpointRuntimeRestores());
            Assert.assertEquals("the restore must not fall back to a rebuild", 0, instance.getCheckpointRebuildAttempts());
            Assert.assertEquals("the fault is the one fault", 1, instance.getRefreshFaultCount());
            Assert.assertFalse(instance.isCheckpointRecoveryBlocked());
            final String rows = singleDepartureRows("0.5", "2.0", "4.5") + """
                    2026-01-01T00:04:00.000000Z\ta\t8.0\t12.0
                    2026-01-01T00:05:00.000000Z\ta\t4.5\t15.0
                    """;
            assertDepartureRows(rows);
            assertDepartureRestoresTwice(rows, "('2026-01-01T00:06:00.000000Z', 'a', 1.0)", """
                    2026-01-01T00:06:00.000000Z\ta\t1.0\t13.5
                    """);
        });
    }

    @Test
    public void testFilteredLowestRowReplacementIsDeleted() throws Exception {
        // A below-frontier dedup replacement flips the LOWEST result row's value so it
        // fails the WHERE filter; the row must be DELETED (the recompute over the
        // applied base no longer has it). Regression for the o3HeadMissReplay boundary:
        // the rebuild's first row is above the filtered ts, so replayMinTs jumps past
        // it and a replayMinTs-only REPLACE_RANGE would leave the stale row frozen.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, val INT, ts TIMESTAMP) " +
                    "TIMESTAMP(ts) PARTITION BY HOUR WAL DEDUP UPSERT KEYS(ts, sym)");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS SELECT sym, val, ts, " +
                    "first_value(val) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 100 PRECEDING AND CURRENT ROW) AS fv " +
                    "FROM base WHERE val > 0");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO base (sym, val, ts) VALUES " +
                        "('a', 10, '2026-01-01T00:00:01.000000Z'), " +
                        "('a', 20, '2026-01-01T00:00:02.000000Z'), " +
                        "('a', 30, '2026-01-01T00:00:03.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();

                // Replace the lowest row ts=01: val 10 -> -5. It now fails WHERE val>0,
                // so the recompute drops it and the view must too.
                setCurrentMicros(2_000_000L);
                execute("INSERT INTO base (sym, val, ts) VALUES ('a', -5, '2026-01-01T00:00:01.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();
            }
            assertQuery("SELECT sym, val, ts, fv FROM lv ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("sym\tval\tts\tfv\n" +
                            "a\t20\t2026-01-01T00:00:02.000000Z\t20\n" +
                            "a\t30\t2026-01-01T00:00:03.000000Z\t20\n");
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testFrontierTimestampReplacementReflectedNoDuplicate() throws Exception {
        // A dedup UPSERT replaces the most-recent row at exactly the frontier ts. The
        // raw-WAL cross-commit trigger (txnMinTs < latestSeen, strict) would miss this
        // equality case and append a duplicate; the applied-reader path routes it to a
        // replay that rewrites the row in place. Assert the replaced value with no
        // duplicate row.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, val INT, ts TIMESTAMP, g SYMBOL) " +
                    "TIMESTAMP(ts) PARTITION BY HOUR WAL DEDUP UPSERT KEYS(ts, sym)");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS " +
                    "SELECT sym, val, ts, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1_000_000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO base (sym, val, ts) VALUES " +
                        "('a', 10, '2026-01-01T00:00:01.000000Z'), " +
                        "('a', 20, '2026-01-01T00:00:02.000000Z'), " +
                        "('a', 30, '2026-01-01T00:00:03.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();

                setCurrentMicros(2_000_000L);
                execute("INSERT INTO base (sym, val, ts) VALUES ('a', 99, '2026-01-01T00:00:03.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();
            }
            assertQuery("SELECT sym, val, ts, rn FROM lv ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("sym\tval\tts\trn\n" +
                            "a\t10\t2026-01-01T00:00:01.000000Z\t1\n" +
                            "a\t20\t2026-01-01T00:00:02.000000Z\t2\n" +
                            "a\t99\t2026-01-01T00:00:03.000000Z\t3\n");
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testFusedSymbolJoinMatchesOrdinaryJoinAfterLeadTextReplayedAway() throws Exception {
        // An upsert replays away a lead-only text, so the view's symbol cache keeps the id it
        // interned for that text, and the next new text takes the id after it while the view's
        // table commits that text at the id before it. The in-memory tier then holds that text
        // under two keys, and its rows carry the key that keyOf() does not return. A fused
        // SYMBOL-key join that probes the view must still match those rows by text, as the
        // ordinary join does.
        assertMemoryLeak(() -> {
            replayLeadTextAway();
            // dim holds one text against the view's eleven keys, the shape that fills the
            // translation cache from the build side, were the view's dictionary eligible. The
            // queries return no SYMBOL column: the view's keyOf() gives y's other key, which the
            // query assertion's symbol table checks would report on their own.
            execute("CREATE TABLE dim (sym SYMBOL, w INT)");
            execute("INSERT INTO dim VALUES ('y', 1)");
            final String innerSql = "SELECT d.w, count(*) n, sum(l.val) s FROM lv l JOIN dim d ON l.sym = d.sym ORDER BY d.w";
            final String innerExpected = """
                    w\tn\ts
                    1\t1\t4
                    """;
            final String leftSql = "SELECT l.val, count(d.w) m, count(*) n FROM lv l LEFT JOIN dim d ON l.sym = d.sym ORDER BY l.val";
            final String leftExpected = """
                    val\tm\tn
                    1\t0\t9
                    3\t0\t1
                    4\t1\t1
                    """;
            for (boolean isFused : new boolean[]{false, true}) {
                try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 4)
                        .with(AllowAllSecurityContext.INSTANCE, null, null, -1, null)) {
                    // The fused-plan assertions below target the legacy hash join group by.
                    context.setQueryEngine(QueryEngine.LEGACY);
                    context.setParallelGroupByEnabled(true);
                    context.setParallelHashJoinGroupByEnabled(isFused);
                    for (String[] query : new String[][]{{innerSql, innerExpected}, {leftSql, leftExpected}}) {
                        final QueryAssertion assertion = assertQuery(query[0])
                                .withContext(context)
                                .noLeakCheck()
                                .expectSize();
                        if (isFused) {
                            // The view probes, through the in-memory tier.
                            assertion.withPlanContaining("Async Hash Join Group By", "symbolKeyJoin: true", "inMemory: true");
                        } else {
                            assertion.withPlanNotContaining("Hash Join Group By");
                        }
                        assertion
                                .withBatchPlanContaining("Group By", "Table Scan", "lv", "in memory: true")
                                .returns(query[1]);
                    }
                }
            }
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testFusedSymbolJoinMatchesOrdinaryJoinWhenViewBuildsAfterLeadTextReplayedAway() throws Exception {
        // The view's in-memory tier holds y under two keys, see replayLeadTextAway(), and its y
        // row carries the key that keyOf() does not return. A fused SYMBOL-key join that builds
        // the view would keep that key and look y up through keyOf(), so it would miss the row.
        // The planner keeps the ordinary join for such a build, which matches the view's keys by
        // their texts. A LEFT join builds its right input, and so does an INNER join with the view
        // on either side, since the view's table does not bound the rows the view returns: the
        // fused plan of lv JOIN dim2 probes the view, and reads the text of each of its keys.
        assertMemoryLeak(() -> {
            replayLeadTextAway();
            execute("CREATE TABLE dim (sym SYMBOL, v INT, w INT)");
            execute("INSERT INTO dim VALUES ('y', 4, 1)");
            execute("CREATE TABLE dim2 (sym SYMBOL, w INT)");
            execute("""
                    INSERT INTO dim2
                    SELECT CASE WHEN x = 1 THEN 'y' ELSE 'z' || x END, CASE WHEN x = 1 THEN 1 ELSE 2 END
                    FROM long_sequence(30)
                    """);
            final String matchOnly = """
                    w\tm\ts
                    1\t1\t4
                    """;
            final String matchAndMiss = """
                    w\tm\ts
                    1\t1\t4
                    2\t0\tnull
                    """;
            final String[][] symbolKeyQueries = {
                    {"SELECT d.w, count(l.val) m, sum(l.val) s FROM dim d LEFT JOIN lv l ON d.sym = l.sym ORDER BY d.w", matchOnly},
                    // A composite key stages the SYMBOL pair through the key sinks instead.
                    {"SELECT d.w, count(l.val) m, sum(l.val) s FROM dim d LEFT JOIN lv l ON d.sym = l.sym AND d.v = l.val ORDER BY d.w", matchOnly},
                    // A filter over the view stays the build's input, with the view beneath it.
                    {"SELECT d.w, count(l.val) m, sum(l.val) s FROM dim d LEFT JOIN (SELECT sym, val FROM lv WHERE val > 0) l ON d.sym = l.sym ORDER BY d.w", matchOnly},
                    {"SELECT d.w, count(l.val) m, sum(l.val) s FROM dim2 d LEFT JOIN lv l ON d.sym = l.sym ORDER BY d.w", matchAndMiss},
                    {"SELECT d.w, count(l.val) m, sum(l.val) s FROM dim2 d JOIN lv l ON d.sym = l.sym ORDER BY d.w", matchOnly}
            };
            final String probedViewSql = "SELECT d.w, count(l.val) m, sum(l.val) s FROM lv l JOIN dim2 d ON l.sym = d.sym ORDER BY d.w";
            // An INT key compares no dictionary keys, so the fused plan still builds the view.
            final String intKeySql = "SELECT d.w, count(l.val) m, sum(l.val) s FROM dim d LEFT JOIN lv l ON d.w = l.val ORDER BY d.w";
            final String intKeyExpected = """
                    w\tm\ts
                    1\t9\t9
                    """;
            for (boolean isFused : new boolean[]{false, true}) {
                for (int workerCount : new int[]{1, 4}) {
                    try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, workerCount)
                            .with(AllowAllSecurityContext.INSTANCE, null, null, -1, null)) {
                        // The fused-plan assertions below target the legacy hash join group by.
                        context.setQueryEngine(QueryEngine.LEGACY);
                        context.setParallelGroupByEnabled(true);
                        context.setParallelHashJoinGroupByEnabled(isFused);
                        for (String[] query : symbolKeyQueries) {
                            // The view builds through the in-memory tier, and the join stays ordinary.
                            assertQuery(query[0])
                                    .withContext(context)
                                    .noLeakCheck()
                                    .expectSize()
                                    .withPlanContaining("LiveView", "inMemory: true")
                                    .withPlanNotContaining("Hash Join Group By")
                                    .withBatchPlanContaining("Group By", "Table Scan", "lv", "in memory: true")
                                    .returns(query[1]);
                        }
                        final QueryAssertion probed = assertQuery(probedViewSql)
                                .withContext(context)
                                .noLeakCheck()
                                .expectSize();
                        if (isFused) {
                            probed.withPlanContaining("Async Hash Join Group By", "Probe\n            LiveView", "inMemory: true");
                        } else {
                            probed.withPlanNotContaining("Hash Join Group By");
                        }
                        probed
                                .withBatchPlanContaining("Group By", "Hash Join", "Table Scan", "lv", "in memory: true")
                                .returns(matchOnly);
                        final QueryAssertion assertion = assertQuery(intKeySql)
                                .withContext(context)
                                .noLeakCheck()
                                .expectSize();
                        if (isFused) {
                            assertion.withPlanContaining("Async Hash Join Group By", "Build\n            LiveView", "inMemory: true");
                        } else {
                            assertion.withPlanNotContaining("Hash Join Group By");
                        }
                        assertion
                                .withBatchPlanContaining("Group By", "Hash Left Join", "Hash Build", "Table Scan", "lv", "in memory: true")
                                .returns(intKeyExpected);
                    }
                }
            }
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testIntraCommitEqualTimestampCollapse() throws Exception {
        // A single commit carries two rows with identical (ts, keys) at a brand-new ts
        // strictly above the frontier. The raw-WAL path would append both (equal ts
        // does not set the intra-commit out-of-order flag); the applied-reader path
        // sees the collapsed single row. One output row with the last value proves the
        // forward path reads the post-dedup base, not raw WAL.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, val INT, ts TIMESTAMP, g SYMBOL) " +
                    "TIMESTAMP(ts) PARTITION BY HOUR WAL DEDUP UPSERT KEYS(ts, sym)");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS " +
                    "SELECT sym, val, ts, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1_000_000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO base (sym, val, ts) VALUES " +
                        "('a', 10, '2026-01-01T00:00:01.000000Z'), " +
                        "('a', 20, '2026-01-01T00:00:02.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();

                setCurrentMicros(2_000_000L);
                execute("INSERT INTO base (sym, val, ts) VALUES " +
                        "('a', 30, '2026-01-01T00:00:03.000000Z'), " +
                        "('a', 40, '2026-01-01T00:00:03.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();
            }
            assertQuery("SELECT sym, val, ts, rn FROM lv ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("sym\tval\tts\trn\n" +
                            "a\t10\t2026-01-01T00:00:01.000000Z\t1\n" +
                            "a\t20\t2026-01-01T00:00:02.000000Z\t2\n" +
                            "a\t40\t2026-01-01T00:00:03.000000Z\t3\n");
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testRealDedupFallsBackToAppliedReplay() throws Exception {
        // Phase 2a routing discriminator. A forward (additive) commit over a warm signal
        // takes the cheap raw-WAL path; the next commit is a real dedup replacement, which
        // advances the divergence watermark so the gate fails and that cycle falls back to
        // the applied-reader replay. Assert the clean-cycle counter advances on the forward
        // commit but NOT on the dedup commit, and that the replaced value is reflected.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, val INT, ts TIMESTAMP, g SYMBOL) " +
                    "TIMESTAMP(ts) PARTITION BY HOUR WAL DEDUP UPSERT KEYS(ts, sym)");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS " +
                    "SELECT sym, val, ts, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1_000_000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // Batch 1: initial rows (the first cycle warms the signal).
                execute("INSERT INTO base (sym, val, ts) VALUES " +
                        "('a', 10, '2026-01-01T00:00:01.000000Z'), " +
                        "('a', 20, '2026-01-01T00:00:02.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();

                // Batch 2: a forward row strictly above the frontier, no dedup. The signal
                // is warm and the range is clean -> cheap raw-WAL append.
                setCurrentMicros(2_000_000L);
                execute("INSERT INTO base (sym, val, ts) VALUES ('a', 30, '2026-01-01T00:00:03.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();

                LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(instance);
                long cleanAfterForward = instance.getDedupRawWalCleanCycles();
                Assert.assertTrue(
                        "forward additive commit must take the cheap raw-WAL path",
                        cleanAfterForward > 0
                );

                // Batch 3: a dedup replacement at existing ts=02 (val 20 -> 99). The batch
                // dedups, so the divergence watermark advances past the range's lower bound
                // and the gate fails -> fall back to the applied-reader replay. The clean-
                // cycle counter must not move.
                setCurrentMicros(4_000_000L);
                execute("INSERT INTO base (sym, val, ts) VALUES ('a', 99, '2026-01-01T00:00:02.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();

                Assert.assertEquals(
                        "dedup commit must fall back to the applied-reader path, not raw-WAL",
                        cleanAfterForward,
                        instance.getDedupRawWalCleanCycles()
                );
            }
            assertQuery("SELECT sym, val, ts, rn FROM lv ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("sym\tval\tts\trn\n" +
                            "a\t10\t2026-01-01T00:00:01.000000Z\t1\n" +
                            "a\t99\t2026-01-01T00:00:02.000000Z\t2\n" +
                            "a\t30\t2026-01-01T00:00:03.000000Z\t3\n");
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testRestartRebuildOverTtlEvictedDedupBase() throws Exception {
        // A dedup base denies the raw-WAL insert-only proof, and a TTL base evicts
        // whole partitions at apply time. When the checkpoint gap holds both a
        // below-frontier dedup replacement and a TTL eviction, the restart-restore
        // rebuild incorporates the gap from the applied base as it now stands: the
        // replacement's value (in a surviving partition) is reflected post-dedup, and
        // the surviving region matches a complete recomputation of the view SELECT
        // over the surviving base rows. Rows the view already derived from the
        // TTL-evicted partition are retained - eviction retires settled base data
        // below the view's floor and never retracts derived rows, restart or not.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG) " +
                    "TIMESTAMP(ts) PARTITION BY DAY TTL 1 DAY WAL DEDUP UPSERT KEYS(ts, sym)");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS " +
                    "SELECT ts, sym, i, sum(i) OVER (PARTITION BY sym ORDER BY ts " +
                    "RANGE BETWEEN '9' MINUTE PRECEDING AND CURRENT ROW) AS v FROM base WHERE i > 0");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // Day-1 and day-2 rows, applied and refreshed. The pinned clock sits
                // far below the data max, so TTL's min(maxTimestamp, wallClock)
                // reference keeps every partition alive.
                execute("INSERT INTO base (ts, sym, i) VALUES " +
                        "('2026-01-01T00:01:00.000000Z', 'a', 100), " +
                        "('2026-01-02T00:01:00.000000Z', 'a', 10), " +
                        "('2026-01-02T00:05:00.000000Z', 'a', 20)");
                drainWalQueue();
                driveRefreshToQuiescence(job);

                // A below-frontier dedup replacement (10 -> 555), refreshed, so the
                // head checkpoint covers a correction that was never provably
                // insert-only.
                setCurrentMicros(currentMicros + 2_000_000L);
                execute("INSERT INTO base (ts, sym, i) VALUES ('2026-01-02T00:01:00.000000Z', 'a', 555)");
                drainWalQueue();
                driveRefreshToQuiescence(job);

                // A zero-row cycle that advances the applied watermark PAST the head
                // checkpoint, so a later restart takes the checkpoint-lags-applied
                // branch: a filtered-out row (i <= 0) in an old partition the low
                // clock keeps TTL away from.
                setCurrentMicros(currentMicros + 2_000_000L);
                execute("INSERT INTO base (ts, sym, i) VALUES ('2025-12-31T00:00:00.000000Z', 'z', -1)");
                drainWalQueue();
                driveRefreshToQuiescence(job);

                // The gap, applied to the base but never refreshed into the LV, so the
                // restart-restore is what must incorporate it:
                // - an intra-commit equal-ts collapse at day-2 00:07: the base keeps
                //   the last row (999), and with no out-of-order commit behind it,
                //   only the post-dedup applied base names the survivor - a raw
                //   pre-dedup replay would derive both rows;
                // - a day-3 row whose apply advances the TTL reference and evicts the
                //   day-1 (and 2025-12-31) partitions.
                setCurrentMicros(currentMicros + 2_000_000L);
                execute("INSERT INTO base (ts, sym, i) VALUES " +
                        "('2026-01-02T00:07:00.000000Z', 'a', 30), " +
                        "('2026-01-02T00:07:00.000000Z', 'a', 999)");
                drainWalQueue();
                setCurrentMicros(MicrosTimestampDriver.floor("2026-01-05T00:00:00.000000Z"));
                execute("INSERT INTO base (ts, sym, i) VALUES ('2026-01-03T00:01:00.000000Z', 'a', 400)");
                drainWalQueue();
            }

            // TTL kept only day-2 and day-3, and the collapse kept one 00:07 row.
            assertQuery("SELECT ts, sym, i FROM base ORDER BY ts").noLeakCheck().timestamp("ts").expectSize().returns("""
                    ts\tsym\ti
                    2026-01-02T00:01:00.000000Z\ta\t555
                    2026-01-02T00:05:00.000000Z\ta\t20
                    2026-01-02T00:07:00.000000Z\ta\t999
                    2026-01-03T00:01:00.000000Z\ta\t400
                    """);

            // Restart: drop the in-memory registry and rebuild from on-disk state, then
            // refresh. The rebuild recomputes the whole view from the applied base.
            engine.getLiveViewRegistry().clear();
            engine.buildViewGraphs();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }
            assertNoRefreshFaults("lv");

            // The view retains the day-1 row it derived before the eviction, reflects
            // the below-frontier replacement post-dedup (555, not 10, no duplicate),
            // derives exactly one row from the collapsed 00:07 commit (999, never 30),
            // and appends the day-3 row.
            assertQuery("SELECT ts, sym, i, v FROM lv ORDER BY ts").noLeakCheck().timestamp("ts").expectSize().returns("""
                    ts\tsym\ti\tv
                    2026-01-01T00:01:00.000000Z\ta\t100\t100.0
                    2026-01-02T00:01:00.000000Z\ta\t555\t555.0
                    2026-01-02T00:05:00.000000Z\ta\t20\t575.0
                    2026-01-02T00:07:00.000000Z\ta\t999\t1574.0
                    2026-01-03T00:01:00.000000Z\ta\t400\t400.0
                    """);
            // The surviving region equals a complete recomputation of the view SELECT
            // over the base as it now stands (the 9-minute frame never crosses a day
            // boundary, so the retained day-1 row influences no surviving value).
            assertQuery("SELECT ts, sym, i, sum(i) OVER (PARTITION BY sym ORDER BY ts " +
                    "RANGE BETWEEN '9' MINUTE PRECEDING AND CURRENT ROW) AS v FROM base WHERE i > 0")
                    .noLeakCheck().timestamp("ts").noRandomAccess().returns("""
                            ts\tsym\ti\tv
                            2026-01-02T00:01:00.000000Z\ta\t555\t555.0
                            2026-01-02T00:05:00.000000Z\ta\t20\t575.0
                            2026-01-02T00:07:00.000000Z\ta\t999\t1574.0
                            2026-01-03T00:01:00.000000Z\ta\t400\t400.0
                            """);

            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testRestartRebuildPurgesBelowFrontierDedupReplacement() throws Exception {
        // A below-frontier dedup replacement that pushes a row out of the view's WHERE
        // filter, incorporated by the restart-restore rebuild (not the incremental drain).
        // The rebuild recomputes the whole view from the applied base, so it must delete
        // the stale pre-replacement LV row even though the recompute's lowest surviving
        // row sits above it. Regression for LiveViewFuzzTest#testFuzzDedup
        // (seed 661975787194049L/1784178587678L, RANGE_SUM variant).
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG) " +
                    "TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, sym)");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS " +
                    "SELECT ts, sym, i, sum(i) OVER (PARTITION BY sym ORDER BY ts " +
                    "RANGE BETWEEN '9' MINUTE PRECEDING AND CURRENT ROW) AS v FROM base WHERE i > 0");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // Emit ts=00:01 (i=297) below the frontier, plus higher-ts rows. The refresh
                // seals a head checkpoint at this applied point.
                execute("INSERT INTO base (ts, sym, i) VALUES " +
                        "('2026-01-01T00:01:00.000000Z', 'a', 297), " +
                        "('2026-01-01T00:05:00.000000Z', 'a', 500), " +
                        "('2026-01-01T00:09:00.000000Z', 'a', 900)");
                drainWalQueue();
                driveRefreshToQuiescence(job);

                // A zero-row cycle that advances the applied watermark PAST the head
                // checkpoint, so a later restart takes the checkpoint-lags-applied rebuild
                // branch: insert a future band and drop it (the LV never emits it).
                setCurrentMicros(currentMicros + 2_000_000L);
                execute("INSERT INTO base (ts, sym, i) VALUES ('2030-01-01T00:00:00.000000Z', 'z', 1)");
                drainWalQueue();
                execute("ALTER TABLE base DROP PARTITION LIST '2030-01-01'");
                drainWalQueue();
                driveRefreshToQuiescence(job);

                // Below-frontier dedup replacement of ts=00:01: i 297 -> -108, which now
                // fails WHERE i > 0. Apply it to the base but DON'T refresh the LV, so the
                // restart-restore rebuild is what must incorporate it.
                setCurrentMicros(currentMicros + 2_000_000L);
                execute("INSERT INTO base (ts, sym, i) VALUES ('2026-01-01T00:01:00.000000Z', 'a', -108)");
                drainWalQueue();
            }

            // Restart: drop the in-memory registry and rebuild from on-disk state, then
            // refresh. The restore rebuilds the whole view from the applied base (which now
            // holds i=-108 at 00:01) and must purge the stale i=297 row.
            engine.getLiveViewRegistry().clear();
            engine.buildViewGraphs();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }

            assertQuery("SELECT ts, sym, i FROM lv ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("ts\tsym\ti\n" +
                            "2026-01-01T00:05:00.000000Z\ta\t500\n" +
                            "2026-01-01T00:09:00.000000Z\ta\t900\n");
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testRestartWithDedupCollapseInCheckpointGap() throws Exception {
        // The head checkpoint is written on a cadence, so it can lag the applied point. When
        // the gap holds an intra-commit equal-ts collapse (Gap B), a raw-WAL
        // replay-to-applied would advance the restored accumulators over BOTH pre-dedup
        // rows, diverging from the post-dedup disk. The dedup restart path must instead
        // rebuild from the applied base. The discriminating assertion is the cumulative
        // sum of a row appended AFTER restart: 120 if reconciled correctly, 150 if the
        // accumulators drifted over the pre-dedup stream.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, val DOUBLE, ts TIMESTAMP) " +
                    "TIMESTAMP(ts) PARTITION BY HOUR WAL DEDUP UPSERT KEYS(ts, sym)");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM NOW AS SELECT sym, val, ts, " +
                    "sum(val) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 100 PRECEDING AND CURRENT ROW) AS cum FROM base");

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // Batch 1 -> applied + first head checkpoint (at the applied point).
                execute("INSERT INTO base (sym, val, ts) VALUES " +
                        "('a', 10.0, '2026-01-01T00:00:01.000000Z'), " +
                        "('a', 20.0, '2026-01-01T00:00:02.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();

                // Batch 2 (the gap): a single commit with two equal-ts rows above the
                // frontier collapses to one (val 40). Applied advances; the checkpoint does
                // not (neither row nor duration cadence is met), so head < applied.
                setCurrentMicros(200_000L);
                execute("INSERT INTO base (sym, val, ts) VALUES " +
                        "('a', 30.0, '2026-01-01T00:00:03.000000Z'), " +
                        "('a', 40.0, '2026-01-01T00:00:03.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();
            }

            LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);
            Assert.assertTrue(
                    "test must create a checkpoint-cadence gap (head < applied)",
                    instance.getHeadCheckpointLvSeqTxn() < instance.getAppliedWatermark()
            );

            // Simulated restart: drop the in-memory registry and rebuild it from disk.
            engine.getLiveViewRegistry().clear();
            engine.buildViewGraphs();
            LiveViewInstance restored = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(restored);

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // Restore closes the checkpoint-to-applied gap over the applied base, then a
                // forward row at ts=04 appends. cum(04) = 10 + 20 + 40 + 50 = 120.
                setCurrentMicros(1_000_000L);
                drainJob(job); // restore-from-head (dedup gap) rebuild
                drainWalQueue();
                setCurrentMicros(2_000_000L);
                execute("INSERT INTO base (sym, val, ts) VALUES ('a', 50.0, '2026-01-01T00:00:04.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();
            }

            assertQuery("SELECT sym, val, ts, cum FROM lv ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("sym\tval\tts\tcum\n" +
                            "a\t10.0\t2026-01-01T00:00:01.000000Z\t10.0\n" +
                            "a\t20.0\t2026-01-01T00:00:02.000000Z\t30.0\n" +
                            "a\t40.0\t2026-01-01T00:00:03.000000Z\t70.0\n" +
                            "a\t50.0\t2026-01-01T00:00:04.000000Z\t120.0\n");
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testSymbolOutputServedOverDedupBase() throws Exception {
        // A SYMBOL output column over a dedup base still refreshes correctly: the
        // coupled forward append eager-interns symbols into the tier's LV-space id
        // set, and a frontier replacement collapses in place.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, tag SYMBOL, ts TIMESTAMP, g SYMBOL) " +
                    "TIMESTAMP(ts) PARTITION BY HOUR WAL DEDUP UPSERT KEYS(ts, sym)");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s IN MEMORY 30m START FROM NOW AS " +
                    "SELECT sym, tag, ts, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1_000_000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO base (sym, tag, ts) VALUES " +
                        "('a', 'x', '2026-01-01T00:00:01.000000Z'), " +
                        "('a', 'y', '2026-01-01T00:00:02.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();

                // Replace the frontier row's tag: 'y' -> 'z'.
                setCurrentMicros(2_000_000L);
                execute("INSERT INTO base (sym, tag, ts) VALUES ('a', 'z', '2026-01-01T00:00:02.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();
            }
            assertQuery("SELECT sym, tag, ts, rn FROM lv ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("sym\ttag\tts\trn\n" +
                            "a\tx\t2026-01-01T00:00:01.000000Z\t1\n" +
                            "a\tz\t2026-01-01T00:00:02.000000Z\t2\n");
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testTransientBaseMetadataFaultKeepsTheDedupRoute() throws Exception {
        // isDedupBase decides the routing for a whole refresh cycle, so a metadata read that
        // FAILS must not be answered "not a dedup base". A wrong "no" routes the cycle down the
        // raw-WAL path, whose cross-commit trigger (txnMinTs < latestSeen, strict) misses an
        // equality-at-the-frontier replacement - the exact case
        // testFrontierTimestampReplacementReflectedNoDuplicate pins - so the replacement lands as
        // an additive duplicate row and gets committed with recordRefreshSuccess().
        //
        // The fault is one-shot and lands on the base's _meta open that isDedupBase makes:
        // releaseAllReaders() empties the metadata pool, so the borrow rebuilds the tenant from
        // the file rather than reusing a pooled one. That models the transient metadata read
        // failures TableReaderMetadataTenantImpl raises over a perfectly healthy base
        // ("Transaction read timeout" / "Metadata read timeout" under metadata churn), which is
        // why the following cycle - reading the same healthy base - then succeeds.
        //
        // errno 13 (EACCES) is deliberately not one of Files.isErrnoFileCannotRead()'s errnos:
        // one of those would make TableUtils.handleMetadataLoadException spin to the deadline
        // instead of throwing, and this suite runs on a simulated-year spin timeout.
        final AtomicBoolean metaOpenFaultArmed = new AtomicBoolean();
        final AtomicBoolean metaOpenFaultServed = new AtomicBoolean();
        final AtomicReference<String> baseMetaPathTail = new AtomicReference<>();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public int errno() {
                return metaOpenFaultServed.compareAndSet(true, false) ? 13 : super.errno();
            }

            @Override
            public long openRO(LPSZ name) {
                return serveFault(name) ? -1 : super.openRO(name);
            }

            @Override
            public long openRONoCache(LPSZ name) {
                return serveFault(name) ? -1 : super.openRONoCache(name);
            }

            private boolean serveFault(LPSZ name) {
                final String tail = baseMetaPathTail.get();
                if (tail != null && metaOpenFaultArmed.get() && Utf8s.endsWithAscii(name, tail)) {
                    metaOpenFaultArmed.set(false);
                    metaOpenFaultServed.set(true);
                    return true;
                }
                return false;
            }
        };
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE base (sym SYMBOL, val INT, ts TIMESTAMP, g SYMBOL) " +
                    "TIMESTAMP(ts) PARTITION BY HOUR WAL DEDUP UPSERT KEYS(ts, sym)");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS " +
                    "SELECT sym, val, ts, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1_000_000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            final LiveViewInstance instance;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO base (sym, val, ts) VALUES " +
                        "('a', 10, '2026-01-01T00:00:01.000000Z'), " +
                        "('a', 20, '2026-01-01T00:00:02.000000Z'), " +
                        "('a', 30, '2026-01-01T00:00:03.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();

                instance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(instance);
                final TableToken baseToken = instance.getDefinition().getBaseTableToken();

                // The dedup UPSERT replaces the row sitting at exactly the frontier ts.
                setCurrentMicros(2_000_000L);
                execute("INSERT INTO base (sym, val, ts) VALUES ('a', 99, '2026-01-01T00:00:03.000000Z')");
                drainWalQueue();

                baseMetaPathTail.set(baseToken.getDirName() + Files.SEPARATOR + TableUtils.META_FILE_NAME);
                engine.releaseAllReaders();
                metaOpenFaultArmed.set(true);
                drainJob(job);
                Assert.assertFalse(
                        "the one-shot base metadata fault was never served, so this case tests nothing",
                        metaOpenFaultArmed.get()
                );

                // Fault gone. The retry reads the same healthy base and must converge on it.
                driveRefreshToQuiescence(job);
            }
            assertQuery("SELECT sym, val, ts, rn FROM lv ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("sym\tval\tts\trn\n" +
                            "a\t10\t2026-01-01T00:00:01.000000Z\t1\n" +
                            "a\t20\t2026-01-01T00:00:02.000000Z\t2\n" +
                            "a\t99\t2026-01-01T00:00:03.000000Z\t3\n");
            Assert.assertTrue(
                    "an unreadable base metadata must reach handleRefreshFailure, not be answered"
                            + " \"not a dedup base\" and route the cycle down the raw-WAL path",
                    instance.getRefreshFaultCount() > 0
            );
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testTruncateInRangeFallsBackToAppliedReader() throws Exception {
        // A data-shaped non-DATA op (TRUNCATE) diverges the applied base from the raw WAL,
        // so its seqTxn advances the divergence watermark and any range covering it fails
        // the clean gate -> applied-reader fallback. Warm the signal with forward commits
        // (clean-cycle counter grows), then TRUNCATE and assert the counter does not move
        // across that cycle, and that the derived prefix stays frozen (no history rewrite).
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, val INT, ts TIMESTAMP, g SYMBOL) " +
                    "TIMESTAMP(ts) PARTITION BY HOUR WAL DEDUP UPSERT KEYS(ts, sym)");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS " +
                    "SELECT sym, val, ts, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1_000_000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO base (sym, val, ts) VALUES ('a', 10, '2026-01-01T00:00:01.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();

                // Forward row above the frontier: clean cycle, cheap raw-WAL append.
                setCurrentMicros(2_000_000L);
                execute("INSERT INTO base (sym, val, ts) VALUES ('a', 20, '2026-01-01T00:00:02.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();

                LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(instance);
                long cleanBeforeTruncate = instance.getDedupRawWalCleanCycles();
                Assert.assertTrue(
                        "forward commit must take the cheap raw-WAL path",
                        cleanBeforeTruncate > 0
                );

                // TRUNCATE removes applied history the raw append would keep -> divergence.
                setCurrentMicros(4_000_000L);
                execute("TRUNCATE TABLE base");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();

                Assert.assertEquals(
                        "TRUNCATE must fall back to the applied-reader path, not raw-WAL",
                        cleanBeforeTruncate,
                        instance.getDedupRawWalCleanCycles()
                );
            }
            assertQuery("SELECT sym, val, ts FROM lv ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("sym\tval\tts\n" +
                            "a\t10\t2026-01-01T00:00:01.000000Z\n" +
                            "a\t20\t2026-01-01T00:00:02.000000Z\n");
            execute("DROP LIVE VIEW lv");
        });
    }

    private static Path crashImageDir() {
        return new Path().of(configuration.getDbRoot()).concat("zero_row_resume_crash_image").slash();
    }

    // The minute fixture's rows moved to the epoch's day.
    private static String atTheEpoch(String rows) {
        return rows.replace("2026-01-01", "1970-01-01");
    }

    // Rows of the minute fixture printed as a TIMESTAMP_NS view prints them.
    private static String inNanos(String rows) {
        return rows.replace(".000000Z", ".000000000Z");
    }

    private static long lastBaseSeqTxn() {
        return engine.getTableSequencerAPI().lastTxn(engine.verifyTableName("base"));
    }

    private static Path departureCheckpointsDir() {
        return new Path().of(configuration.getDbRoot())
                .concat(departureView().getLiveViewToken())
                .concat(LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME);
    }

    private static LiveViewInstance departureView() {
        final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
        Assert.assertNotNull("live view 'lv' must be registered", instance);
        return instance;
    }

    // The rows the single-departure shape leaves the view holding, with the window values the
    // view's own function gives them.
    private static String singleDepartureRows(String s1, String s2, String s3) {
        return "ts\tsym\tx\ts\n"
                + "2025-12-31T12:00:00.000000Z\ta\t0.5\t" + s1 + "\n"
                + "2026-01-01T00:01:00.000000Z\ta\t1.5\t" + s2 + "\n"
                + "2026-01-01T00:02:00.000000Z\ta\t2.5\t" + s3 + "\n";
    }

    private void assertHeadMissDepartureMatchesRecompute() throws Exception {
        TestUtils.assertSqlCursors(
                engine,
                sqlExecutionContext,
                "(" + HEAD_MISS_DEPARTURE_VIEW_SQL + ") ORDER BY ts, sym",
                "(lv) ORDER BY ts, sym",
                LOG,
                true
        );
        assertNoRefreshFaults("lv");
    }

    private void assertDepartureLadder(String expected) {
        assertCheckpointLadder(departureView(), false, expected);
    }

    /**
     * The minute shape over the lost day: the three newest rows go in one upsert, the oldest of
     * them to a new value and the two others to {@code departedValue}, which the filter rejects.
     * The rebuild splices [00:57, +inf) and emits the kept row, below the root the cadence sealed
     * at 00:59: the repair truncates at the new frontier 00:57 and seals a root there, and each
     * restart restores from it, over the day a rebuild would drop.
     */
    private void assertNewestRowsLeavingTheFilterRestore(String departedValue) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1_000_000);
        assertMemoryLeak(() -> {
            createHeadMissDepartureView("TIMESTAMP");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                commitMinuteBatchesOverTheLostDay(job);
                final long generationBefore = departureGeneration();
                final long headMissRepairsBefore = countHeadMissRepairs(job);
                commitDeparture(
                        job,
                        "('2026-01-01T00:57:00.000000Z', 'a', 5.0), ('2026-01-01T00:58:00.000000Z', 'a', " + departedValue
                                + "), ('2026-01-01T00:59:00.000000Z', 'a', " + departedValue + ")"
                );
                Assert.assertEquals("the head-miss rebuild repairs the departure", headMissRepairsBefore + 1, countHeadMissRepairs(job));
                Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.HEAD_MISS_SPLICE_FRONTIER_TRUNCATE_COUNT));
                Assert.assertEquals("the splice, the truncate and the seal", generationBefore + 3, departureGeneration());
                assertDepartureLadder("""
                        2025-12-31T23:55:00.000000Z -> 1
                        2026-01-01T00:57:00.000000Z -> 59
                        """);
            }
            final String rows = headMissDepartureRows(true, 56) + "2026-01-01T00:57:00.000000Z\ta\t5.0\t6.0\n";
            assertDepartureRows(rows);
            assertNoRefreshFaults("lv");
            for (int restart = 0; restart < 2; restart++) {
                restartLiveViewsAndRecover();
                assertDepartureRestored(rows);
            }
        });
    }

    /**
     * The newest two rows sit one step apart at the top of the designated timestamp range, the
     * newer of them at its largest value, above a row a minute from 23:00 to 23:58 and a root a
     * day below. One upsert gives the older of the two a new value and moves the newer out of
     * the filter. The rebuild's output ends one step below the root the cadence sealed at the
     * largest timestamp, so the repair truncates the timeline at that timestamp and seals a root
     * one step below it, which each restart restores from.
     * <p>
     * With {@link AfterLargestTimestampDeparture#CYCLE_WITHOUT_ROWS}, the base then drops the day
     * below, a commit the view puts no row through, past the duration cadence: the head stays on
     * the root at the new frontier, moves its base coordinate to that commit, and no root seals
     * the timestamp above the frontier the view has seen.
     * <p>
     * With {@link AfterLargestTimestampDeparture#FAILED_PUBLICATIONS}, three commits of rows the
     * filter drops at the departed timestamp fail their publications, which pauses the seal over
     * the intact timeline, and the first such commit after the pause fails too, which retires the
     * timeline and clears the head. Past the seal cooldown, each such commit asks for a first root
     * at the departed timestamp, one step above the newest row the view holds, and the seal
     * declines it.
     * A row the filter keeps at that timestamp then opens a fresh history there, which each
     * restart restores from.
     *
     * @param hourPrefix   the last hour of the range, up to its minute
     * @param minuteSuffix what follows the minute of a row at a whole minute
     */
    private void assertRowAtTheLargestTimestampLeavingTheFilterRestores(
            String timestampType,
            String dayBelowTs,
            String hourPrefix,
            String minuteSuffix,
            String frontierTs,
            String largestTs,
            AfterLargestTimestampDeparture after
    ) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1_000_000);
        assertMemoryLeak(() -> {
            createHeadMissDepartureView(timestampType);
            final boolean isNanos = "TIMESTAMP_NS".equals(timestampType);
            final StringBuilder firstBatch = new StringBuilder();
            final StringBuilder secondBatch = new StringBuilder();
            final StringBuilder minuteRows = new StringBuilder();
            for (int minute = 0; minute <= 58; minute++) {
                final String ts = hourPrefix + (minute < 10 ? "0" : "") + minute + minuteSuffix;
                final StringBuilder batch = minute <= 30 ? firstBatch : secondBatch;
                batch.append(batch.length() > 0 ? ", " : "").append("('").append(ts).append("', 'a', 1.0)");
                minuteRows.append(ts).append("\ta\t1.0\t").append(minute == 0 ? "1.0" : "2.0").append('\n');
            }
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                commitDeparture(job, "('" + dayBelowTs + "', 'a', 0.5)");
                commitDeparture(job, firstBatch.toString());
                setCurrentMicros(currentMicros + DURATION_CADENCE_ELAPSED_MICROS);
                commitDeparture(job, secondBatch + ", ('" + frontierTs + "', 'a', 1.0), ('" + largestTs + "', 'a', 1.0)");
                assertCheckpointLadder(departureView(), isNanos, dayBelowTs + " -> 1\n" + largestTs + " -> 62\n");
                final long generationBefore = departureGeneration();
                final long headMissRepairsBefore = countHeadMissRepairs(job);
                commitDeparture(job, "('" + frontierTs + "', 'a', 5.0), ('" + largestTs + "', 'a', -1.0)");
                Assert.assertEquals("the head-miss rebuild repairs the departure", headMissRepairsBefore + 1, countHeadMissRepairs(job));
                Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.HEAD_MISS_SPLICE_FRONTIER_TRUNCATE_COUNT));
                Assert.assertEquals("the splice, the truncate and the seal", generationBefore + 3, departureGeneration());
                assertCheckpointLadder(departureView(), isNanos, dayBelowTs + " -> 1\n" + frontierTs + " -> 61\n");
                if (after == AfterLargestTimestampDeparture.FAILED_PUBLICATIONS) {
                    final LiveViewInstance instance = departureView();
                    Assert.assertEquals(instance.getHeadCheckpointMaxTs() + 1, instance.getLatestSeenTs());
                    final long resetsBefore = instance.getCheckpointTimelineResets();
                    // Each row ties the departed timestamp on a symbol of its own, so the drain
                    // takes it in order and the dedup keys collapse nothing.
                    job.setCheckpointTimelineTestFailureStage(LiveViewCheckpointTimelineStoreWriter.TEST_FAIL_AFTER_METADATA_PUBLISH);
                    setCurrentMicros(currentMicros + DURATION_CADENCE_ELAPSED_MICROS);
                    final long headMaxTs = instance.getHeadCheckpointMaxTs();
                    for (int i = 0; i < 3; i++) {
                        commitDeparture(job, "('" + largestTs + "', 'r" + i + "', -1.0)");
                    }
                    Assert.assertEquals(3, instance.getCheckpointSealFailures());
                    Assert.assertEquals("the third failure pauses", resetsBefore, instance.getCheckpointTimelineResets());
                    Assert.assertEquals(headMaxTs, instance.getHeadCheckpointMaxTs());
                    Assert.assertTrue(instance.isSealOnCooldown(currentMicros));

                    // The fault outlasts the pause: the first publication after it fails, which
                    // retires the timeline and clears the head.
                    setCurrentMicros(currentMicros + Micros.MINUTE_MICROS + Micros.SECOND_MICROS);
                    commitDeparture(job, "('" + largestTs + "', 'r3', -1.0)");
                    job.setCheckpointTimelineTestFailureStage(0);
                    Assert.assertEquals(4, instance.getCheckpointSealFailures());
                    Assert.assertEquals("the fourth failure retires", resetsBefore + 1, instance.getCheckpointTimelineResets());
                    Assert.assertEquals(Numbers.LONG_NULL, instance.getHeadCheckpointMaxTs());
                    Assert.assertTrue(instance.isSealOnCooldown(currentMicros));
                    assertNoDepartureTimeline();

                    setCurrentMicros(currentMicros + 2 * Micros.MINUTE_MICROS);
                    final long declinesBefore = job.getStatsForTest().get(LiveViewRefreshStats.SEAL_ABOVE_DURABLE_FRONTIER_DECLINE_COUNT);
                    for (int i = 4; i < 7; i++) {
                        commitDeparture(job, "('" + largestTs + "', 'r" + i + "', -1.0)");
                        Assert.assertEquals(
                                "one declined first root per cycle",
                                i - 3,
                                job.getStatsForTest().get(LiveViewRefreshStats.SEAL_ABOVE_DURABLE_FRONTIER_DECLINE_COUNT) - declinesBefore
                        );
                    }
                    Assert.assertEquals(4, instance.getCheckpointSealFailures());
                    Assert.assertEquals(Numbers.LONG_NULL, instance.getHeadCheckpointMaxTs());
                    assertNoDepartureTimeline();

                    // A kept row at the departed timestamp: the newest row the view holds, so
                    // the seal at it goes through.
                    commitDeparture(job, "('" + largestTs + "', 'r7', 2.0)");
                    Assert.assertEquals(
                            "the seal at the newest row goes through",
                            3,
                            job.getStatsForTest().get(LiveViewRefreshStats.SEAL_ABOVE_DURABLE_FRONTIER_DECLINE_COUNT) - declinesBefore
                    );
                    assertCheckpointLadder(instance, isNanos, largestTs + " -> 62\n");
                } else if (after == AfterLargestTimestampDeparture.CYCLE_WITHOUT_ROWS) {
                    final LiveViewInstance instance = departureView();
                    final long frontier = instance.getHeadCheckpointMaxTs();
                    Assert.assertEquals(frontier + 1, instance.getLatestSeenTs());
                    Assert.assertEquals(4, instance.getHeadCheckpointBaseSeqTxn());
                    setCurrentMicros(currentMicros + DURATION_CADENCE_ELAPSED_MICROS);
                    execute("ALTER TABLE base DROP PARTITION LIST '" + dayBelowTs.substring(0, 10) + "'");
                    drainWalQueue();
                    driveRefreshToQuiescence(job);
                    Assert.assertEquals(5, instance.getHeadCheckpointBaseSeqTxn());
                    Assert.assertEquals(frontier, instance.getHeadCheckpointMaxTs());
                    Assert.assertEquals(0, instance.getCheckpointSealFailures());
                    assertCheckpointLadder(instance, isNanos, dayBelowTs + " -> 1\n" + frontierTs + " -> 61\n");
                }
            }
            // The row a day below sits outside every one-minute frame above it, and the kept row's
            // frame holds itself alone: 23:58 sits more than a minute below it. The kept row at the
            // departed timestamp is the one row of its symbol.
            final String rows = "ts\tsym\tx\ts\n"
                    + dayBelowTs + "\ta\t0.5\t0.5\n"
                    + minuteRows
                    + frontierTs + "\ta\t5.0\t5.0\n"
                    + (after == AfterLargestTimestampDeparture.FAILED_PUBLICATIONS ? largestTs + "\tr7\t2.0\t2.0\n" : "");
            assertDepartureRows(rows);
            assertNoRefreshFaults("lv");
            for (int restart = 0; restart < 2; restart++) {
                restartLiveViewsAndRecover();
                assertDepartureRestored(rows);
            }
        });
    }

    /**
     * The item's trigger with the checkpoint chain declined, over {@code inMemoryClause}: see
     * {@link #departTheNewestRowWithTheChainDeclined}. A restart right after the departure
     * restores the view from the root at its new frontier, over the day the base lost, and so
     * does the one after a forward row.
     */
    /**
     * The item's trigger at the given timestamps, with the checkpoint chain declined: the row of
     * {@code lostDay}, which the base then drops, when not null, a root at {@code frontierTs} with
     * x 1.5 and one at {@code departedTs} with x 2.5, then the upsert that moves the newer one out
     * of the filter. The resume truncates at its anchor, the view's new frontier, and publishes
     * it at its commit. Each restart restores {@code rows}, and the forward row 4.5 at
     * {@code forwardTs} between the two adds {@code forwardS}.
     */
    private void assertDepartedNewestRootWithTheChainDeclinedKeepsItsTimeline(
            @Nullable String lostDay,
            String frontierTs,
            String departedTs,
            String forwardTs,
            String rows,
            String forwardS
    ) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
        assertMemoryLeak(() -> {
            createDepartureView("TIMESTAMP", DEPARTURE_SUM + " s FROM base WHERE x > 0", "");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                final String lostDayLadder = lostDay != null ? lostDay + "T12:00:00.000000Z -> 1\n" : "";
                if (lostDay != null) {
                    commitDeparture(job, "('" + lostDay + "T12:00:00.000000Z', 'a', 0.5)");
                    execute("ALTER TABLE base DROP PARTITION LIST '" + lostDay + "'");
                    drainWalQueue();
                    driveRefreshToQuiescence(job);
                }
                final int frontierPosition = lostDay != null ? 2 : 1;
                commitDeparture(job, "('" + frontierTs + "', 'a', 1.5)");
                commitDeparture(job, "('" + departedTs + "', 'a', 2.5)");
                assertDepartureLadder(lostDayLadder
                        + frontierTs + " -> " + frontierPosition + "\n"
                        + departedTs + " -> " + (frontierPosition + 1) + "\n");
                final LiveViewInstance instance = departureView();
                final long resetsBefore = instance.getCheckpointTimelineResets();
                final long generationBefore = departureGeneration();
                commitDeparture(job, "('" + departedTs + "', 'a', -2.5)");
                Assert.assertEquals("the zero-row resume keeps its timeline", resetsBefore, instance.getCheckpointTimelineResets());
                Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.TRUNCATE_ZERO_ROW_KEEP_COUNT));
                assertDepartureLadder(lostDayLadder + frontierTs + " -> " + frontierPosition + "\n");
                Assert.assertEquals("the truncate and the watermark", generationBefore + 2, departureGeneration());
                Assert.assertEquals(ts(frontierTs), instance.getHeadCheckpointMaxTs());
                Assert.assertEquals("at the repair commit", lastBaseSeqTxn(), instance.getHeadCheckpointBaseSeqTxn());
                assertNoDepartureRepairMarker();
            }
            assertDepartureRows(rows);
            assertNoRefreshFaults("lv");
            assertDepartureRestoresTwice(rows, "('" + forwardTs + "', 'a', 4.5)", forwardTs + "\ta\t4.5\t" + forwardS + "\n");
        });
    }

    private void assertDepartedNewestRowWithTheChainDeclinedKeepsItsTimeline(String inMemoryClause, String departedValue) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
        assertMemoryLeak(() -> assertDepartedNewestRowWithTheChainDeclinedKeepsItsTimeline(inMemoryClause, departedValue, false));
    }

    private void assertDepartedNewestRowWithTheChainDeclinedKeepsItsTimeline(
            String inMemoryClause,
            String departedValue,
            boolean isDurationCadence
    ) throws Exception {
        createDepartureView("TIMESTAMP", DEPARTURE_SUM + " s FROM base WHERE x > 0", inMemoryClause);
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            driveSeedToCompletion(job, "lv");
            departTheNewestRowWithTheChainDeclined(job, departedValue, isDurationCadence);
        }
        assertDepartureRows(CHAIN_DECLINED_DEPARTURE_ROWS);
        assertNoRefreshFaults("lv");
        assertDepartureRestoresTwice(CHAIN_DECLINED_DEPARTURE_ROWS, SINGLE_DEPARTURE_FORWARD_ROW, """
                2026-01-01T00:05:00.000000Z\ta\t4.5\t6.5
                """);
    }

    /**
     * {@link #departTheNewestRowWithTheChainDeclined} over the view {@code selectTail} describes,
     * then a forward row at 00:05 in the same process. The watermark carried the runtime's
     * incremental baseline over the root at the frontier, so the seal of that row builds on it.
     * Each restart then restores the root that seal wrote, and the row at 00:06 between the two
     * folds onto it: {@code s1} to {@code s4} are the window values of the rows at 2025-12-31,
     * 00:01, 00:05 and 00:06.
     */
    private void assertDepartedNewestRowWithTheChainDeclinedThenAForwardRowRestores(
            String selectTail,
            String s1,
            String s2,
            String s3,
            String s4
    ) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
        assertMemoryLeak(() -> {
            createDepartureView("TIMESTAMP", selectTail, "");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                departTheNewestRowWithTheChainDeclined(job, "-2.5");
                commitDeparture(job, SINGLE_DEPARTURE_FORWARD_ROW);
                assertDepartureLadder(CHAIN_DECLINED_DEPARTURE_LADDER + "2026-01-01T00:05:00.000000Z -> 3\n");
            }
            final String rows = "ts\tsym\tx\ts\n"
                    + "2025-12-31T12:00:00.000000Z\ta\t0.5\t" + s1 + "\n"
                    + "2026-01-01T00:01:00.000000Z\ta\t1.5\t" + s2 + "\n"
                    + "2026-01-01T00:05:00.000000Z\ta\t4.5\t" + s3 + "\n";
            assertDepartureRows(rows);
            assertNoRefreshFaults("lv");
            assertDepartureRestoresTwice(rows, "('2026-01-01T00:06:00.000000Z', 'a', 1.0)", "2026-01-01T00:06:00.000000Z\ta\t1.0\t" + s4 + "\n");
        });
    }

    /**
     * Over the day the base loses, a root at the row that becomes the frontier, one at the anchor
     * and one at 00:03. A chained correction moves the anchor's row out of the filter while 00:03
     * stays, so its splice re-versions the anchor's root with the row below it: a root that holds
     * no row of its own. With the chain declined, 00:03 then departs: the resume anchors on the
     * rowless root and replays nothing, so the view's frontier sits below the anchor. A second
     * truncate drops the anchor, which leaves the root at the frontier the head, and a watermark
     * publishes it at the repair commit: truncate, frontier truncate and watermark are three
     * generations, and no checkpoint id is minted. When {@code isNanos}, the anchor sits one
     * nanosecond above the frontier.
     */
    private void assertDepartureAboveARowlessAnchorWithTheChainDeclinedPublishesTheRootAtTheFrontier(boolean isNanos) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final String dayTs = isNanos ? "2025-12-31T12:00:00.000000000Z" : "2025-12-31T12:00:00.000000Z";
        final String frontierTs = isNanos ? "2026-01-01T00:01:00.000000000Z" : "2026-01-01T00:01:00.000000Z";
        final String anchorTs = isNanos ? "2026-01-01T00:01:00.000000001Z" : "2026-01-01T00:02:00.000000Z";
        final String departedTs = isNanos ? "2026-01-01T00:03:00.000000000Z" : "2026-01-01T00:03:00.000000Z";
        final LiveViewEventRecorder events = new LiveViewEventRecorder();
        try {
            assertMemoryLeak(() -> {
                createDepartureView(isNanos ? "TIMESTAMP_NS" : "TIMESTAMP", DEPARTURE_SUM + " s FROM base WHERE x > 0", "");
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    driveSeedToCompletion(job, "lv");
                    commitTheDayTheBaseLoses(job);
                    commitDeparture(job, "('" + frontierTs + "', 'a', 1.5)");
                    commitDeparture(job, "('" + anchorTs + "', 'a', 2.5)");
                    commitDeparture(job, "('" + departedTs + "', 'a', 3.5)");
                    commitDeparture(job, "('" + anchorTs + "', 'a', -2.5)");
                    final LiveViewInstance instance = departureView();
                    assertCheckpointLadder(
                            instance,
                            isNanos,
                            dayTs + " -> 1\n" + frontierTs + " -> 2\n" + anchorTs + " -> 2\n" + departedTs + " -> 3\n"
                    );
                    setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
                    final long resetsBefore = instance.getCheckpointTimelineResets();
                    final long generationBefore = departureGeneration();
                    final long nextCheckpointIdBefore = departureNextCheckpointId();
                    final long scanRowsBefore = instance.getO3ReplayScanRows();
                    events.start();
                    commitDeparture(job, "('" + departedTs + "', 'a', -3.5)");
                    events.stop();
                    Assert.assertEquals("the zero-row resume keeps its timeline", resetsBefore, instance.getCheckpointTimelineResets());
                    Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.TRUNCATE_ZERO_ROW_KEEP_COUNT));
                    // The anchor sits above the frontier, so the resume restores the root at the
                    // frontier, which needs no fold, and the truncate keeps it.
                    Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.RESUME_FRONTIER_STATE_RESTORE_COUNT));
                    Assert.assertEquals(0, job.getStatsForTest().get(LiveViewRefreshStats.RESUME_FRONTIER_STATE_WARM_UP_COUNT));
                    Assert.assertEquals("the replay's base row alone", 1, instance.getO3ReplayScanRows() - scanRowsBefore);
                    assertCheckpointLadder(instance, isNanos, dayTs + " -> 1\n" + frontierTs + " -> 2\n");
                    Assert.assertEquals(
                            "the truncate, the frontier truncate and the watermark",
                            generationBefore + 3,
                            departureGeneration()
                    );
                    Assert.assertEquals("the watermark mints no checkpoint id", nextCheckpointIdBefore, departureNextCheckpointId());
                    Assert.assertEquals(snapshotCheckpointLadder(instance).getQuick(2), instance.getHeadCheckpointMaxTs());
                    Assert.assertEquals("at the repair commit", lastBaseSeqTxn(), instance.getHeadCheckpointBaseSeqTxn());
                    assertNoDepartureRepairMarker();
                    events.assertLogged(LiveViewEvent.O3_RESUME_NO_ROW_BELOW_ROOT_TRUNCATED, "[view=lv, frontier="
                            + frontierTs + ", anchorMaxTs=" + anchorTs + "]");
                }
                final String rows = "ts\tsym\tx\ts\n"
                        + dayTs + "\ta\t0.5\t0.5\n"
                        + frontierTs + "\ta\t1.5\t2.0\n";
                assertDepartureRows(rows);
                assertNoRefreshFaults("lv");
                final String forwardTs = isNanos ? "2026-01-01T00:05:00.000000000Z" : "2026-01-01T00:05:00.000000Z";
                assertDepartureRestoresTwice(rows, "('" + forwardTs + "', 'a', 4.5)", forwardTs + "\ta\t4.5\t6.5\n");
            });
        } finally {
            events.stop();
        }
    }

    /**
     * B1's two-corrections shape, with the chain declined for the second departure: over the day
     * the base loses, a root at 00:01, rows 00:02 and 00:03 under one root at 00:03, and a root at
     * 00:04. A chained correction moves 00:03 out of the filter: its splice re-versions the root
     * at 00:03 with the row below it, which holds no row of its own. With the chain declined,
     * 00:04 then departs: the resume anchors on the rowless root and replays nothing, so the
     * view's frontier 00:02 sits below the anchor, and no root sits there. The frontier truncate
     * keeps the root at 00:01, and the seal at the frontier puts a root at 00:02 on it: truncate,
     * frontier truncate and seal are three generations, and the seal mints one checkpoint id.
     */
    private void assertDepartureAboveARowlessAnchorWithTheChainDeclinedSealsTheFrontier(
            String selectTail,
            String s1,
            String s2,
            String s3,
            String forwardS
    ) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> {
            createDepartureView("TIMESTAMP", selectTail, "");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                final LiveViewInstance instance = commitARowlessRootUnderTheNewestRoot(job);
                setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
                final long resetsBefore = instance.getCheckpointTimelineResets();
                final long generationBefore = departureGeneration();
                final long nextCheckpointIdBefore = departureNextCheckpointId();
                final long scanRowsBefore = instance.getO3ReplayScanRows();
                commitDeparture(job, "('2026-01-01T00:04:00.000000Z', 'a', -8.5)");
                Assert.assertEquals("the zero-row resume keeps its timeline", resetsBefore, instance.getCheckpointTimelineResets());
                Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.TRUNCATE_ZERO_ROW_KEEP_COUNT));
                Assert.assertEquals(0, job.getStatsForTest().get(LiveViewRefreshStats.SPLICE_FRONTIER_TRUNCATE_COUNT));
                // The anchor sits above the frontier 00:02, so the resume restores the newest root
                // below it, at 00:01, and folds the base row of 00:02 onto it.
                Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.RESUME_FRONTIER_STATE_RESTORE_COUNT));
                Assert.assertEquals(0, job.getStatsForTest().get(LiveViewRefreshStats.RESUME_FRONTIER_STATE_WARM_UP_COUNT));
                Assert.assertEquals("the replay's base row and the fold's", 2, instance.getO3ReplayScanRows() - scanRowsBefore);
                assertDepartureLadder(SINGLE_DEPARTURE_LADDER);
                Assert.assertEquals("the truncate, the frontier truncate and the seal", generationBefore + 3, departureGeneration());
                Assert.assertEquals("the seal mints one checkpoint id", nextCheckpointIdBefore + 1, departureNextCheckpointId());
                Assert.assertEquals(ts("2026-01-01T00:02:00.000000Z"), instance.getHeadCheckpointMaxTs());
                Assert.assertEquals("at the repair commit", lastBaseSeqTxn(), instance.getHeadCheckpointBaseSeqTxn());
                assertNoDepartureRepairMarker();
            }
            final String rows = singleDepartureRows(s1, s2, s3);
            assertDepartureRows(rows);
            assertNoRefreshFaults("lv");
            assertDepartureRestoresTwice(rows, SINGLE_DEPARTURE_FORWARD_ROW, "2026-01-01T00:05:00.000000Z\ta\t4.5\t" + forwardS + "\n");
        });
    }

    private void assertNoDepartureRepairMarker() {
        Assert.assertFalse("no repair marker stays", isDepartureRepairMarkerOnDisk());
    }

    private void assertMatchesRecompute(String recomputeSql) throws Exception {
        TestUtils.assertSqlCursors(engine, sqlExecutionContext, recomputeSql, "(lv) ORDER BY ts, sym", LOG, true);
    }

    /**
     * {@link #departTheNewestDayInTwoCorrections} over the base and the view {@code c} describes,
     * then the late row of the day before at 23:59 1.0 - after a restart, which restores the root
     * the second correction sealed at 23:58 and folds the row over it in order, when
     * {@link NewestDay#isRestartBeforeTheLateRow} - and the next day's row at 00:03 3.0. The view
     * must hold {@link NewestDay#s}, match the recompute, and restore them twice.
     */
    private void assertNewestDayDeparture(NewestDay c) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, c.isDefaultCadence ? 1_000_000 : 1);
        final LiveViewEventRecorder events = new LiveViewEventRecorder();
        try {
            assertMemoryLeak(() -> {
                execute(c.createTable);
                execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms " + c.inMemoryClause + "START FROM BEGINNING AS SELECT ts, sym, x, " + c.selectTail);
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    driveSeedToCompletion(job, "lv");
                    departTheNewestDayInTwoCorrections(job, c, events);
                    if (!c.isRestartBeforeTheLateRow) {
                        commitNewestDayRows(job, c, c.row(c.before(59), "1.0"), DURATION_CADENCE_ELAPSED_MICROS);
                        commitNewestDayRows(job, c, c.row(c.after(3), "3.0"), DURATION_CADENCE_ELAPSED_MICROS);
                    }
                }
                if (c.isRestartBeforeTheLateRow) {
                    restartLiveViewsAndRecover();
                    assertRestoredFromTimeline("lv");
                    assertDepartureRows(c.rows(2));
                    try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                        commitNewestDayRows(job, c, c.row(c.before(59), "1.0"), DURATION_CADENCE_ELAPSED_MICROS);
                        Assert.assertEquals("the late row folds in order: no resume", 0, countAnchorResumes(job));
                        Assert.assertEquals("the late row folds in order: no head miss", 0, countHeadMissRepairs(job));
                        commitNewestDayRows(job, c, c.row(c.after(3), "3.0"), DURATION_CADENCE_ELAPSED_MICROS);
                    }
                }
                assertDepartureRows(c.rows(4));
                if (c.recomputeSql != null) {
                    assertMatchesRecompute(c.recomputeSql);
                }
                Assert.assertEquals(c.refreshFaults, departureView().getRefreshFaultCount());
                for (int restart = 0; restart < 2; restart++) {
                    restartLiveViewsAndRecover();
                    assertRestoredFromTimeline("lv");
                    Assert.assertFalse(departureView().isCheckpointRecoveryBlocked());
                    assertQuery("SELECT view_status FROM live_views() WHERE view_name = 'lv'")
                            .noLeakCheck()
                            .noRandomAccess()
                            .returns("view_status\nactive\n");
                    assertDepartureRows(c.rows(4));
                    assertNoRefreshFaults("lv");
                }
            });
        } finally {
            events.stop();
        }
    }

    /**
     * {@link #departTheNewestDayInTwoCorrections} with a crash image of the checkpoint directory
     * taken between the truncate at the frontier of the second correction's splice and its seal:
     * the truncate has published, under its marker, which records no seqTxn. The restart from that image reads the marker as live and rebuilds from
     * the applied base, or, over the day the base lost when {@code isDayLost}, stops as
     * rebuild_blocked with every row it holds.
     */
    private void assertACrashBetweenTheFrontierTruncateAndTheSeal(boolean isDayLost) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> {
            createDepartureView("TIMESTAMP", ANCHORED_DAILY_SUM, "");
            final NewestDay c = new NewestDay();
            if (isDayLost) {
                c.loseTheDayBelow();
            }
            final AtomicBoolean hasCrashed = new AtomicBoolean();
            final AtomicLong generationAtTheCrash = new AtomicLong();
            try (
                    LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1);
                    Path checkpoints = departureCheckpointsDir().slash();
                    Path crashImage = crashImageDir()
            ) {
                driveSeedToCompletion(job, "lv");
                c.betweenTheDepartures = j -> hooks(j).setSimulateResumeHeadSealStart(() -> {
                    generationAtTheCrash.set(departureGeneration());
                    TestUtils.copyDirectory(checkpoints, crashImage, configuration.getMkDirMode());
                    hasCrashed.set(true);
                });
                departTheNewestDayInTwoCorrections(job, c, null);
            }
            Assert.assertTrue("the resume must reach its seal", hasCrashed.get());
            try (Path crashImage = crashImageDir()) {
                Assert.assertTrue(LiveViewCheckpointRepairMarker.exists(configuration.getFilesFacade(), crashImage));
                Assert.assertEquals(
                        "the marker names the splice's generation, the one the truncate replaced",
                        generationAtTheCrash.get() - 1,
                        LiveViewCheckpointRepairMarker.readBaseGeneration(configuration, crashImage)
                );
                Assert.assertEquals(
                        "a marker written after the replacement commit records no seqTxn",
                        Numbers.LONG_NULL,
                        LiveViewCheckpointRepairMarker.readLvSeqTxn(configuration, crashImage)
                );
            }
            restoreTheCrashImage();
            final LiveViewEventRecorder events = new LiveViewEventRecorder();
            events.start();
            try {
                restartLiveViewsAndRecover();
                events.assertLogged(LiveViewEvent.RESTART_REBUILD, "[view=lv, cause=prefix preservation repair marker present");
            } finally {
                events.stop();
            }
            if (isDayLost) {
                Assert.assertEquals("rebuild_blocked", LiveViewCheckpointRecoveryPhase.routeName(departureView().getCheckpointRestoreRoute()));
                Assert.assertTrue(departureView().isCheckpointRecoveryBlocked());
                assertDepartureRows(c.rows(2));
                return;
            }
            assertRebuiltFromAppliedBase("lv");
            Assert.assertFalse(departureView().isCheckpointRecoveryBlocked());
            assertDepartureRows(c.rows(2));
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                commitDeparture(job, c.row(c.before(59), "1.0"));
                commitDeparture(job, c.row(c.after(3), "3.0"));
            }
            assertDepartureRows(c.rows(4));
            assertMatchesRecompute(ANCHORED_DAILY_SUM_RECOMPUTE);
            assertNoRefreshFaults("lv");
            restartLiveViewsAndRecover();
            assertDepartureRestored(c.rows(4));
        });
    }

    /**
     * The ten-minute RANGE frame of {@link #RANGE_FRAME_SUM}, {@code offsetMinutes} later: a root at 23:40,
     * then 23:49 a, five rows of b at 23:50, 23:57 a, 23:58 a and the next day's 00:01 a in one
     * commit, then 00:02 a. The first correction moves 00:01 out of the filter: a localized head
     * miss warms from 23:51, ten minutes below it, and re-versions the roots at 00:01 and 00:02 from
     * that runtime, which holds none of the rows of 23:49 and 23:50. The second moves 00:02 out,
     * with the chain declined when {@code isChainDeclined}, after {@code betweenTheDepartures}: the
     * resume anchors on the root at 00:01 and leaves the frontier at 23:58, whose frame reaches back
     * to 23:48, above the root at 23:40, so it folds the frame's eight base rows into an identity
     * runtime and seals 23:58 on that. The late rows of a at 23:59 and b at 23:59:30 then fold over
     * the frame's rows: 2.0 + 1.5 + 2.5 + 1.0 and 5 * 1.0 + 1.0.
     */
    private void assertTwoDeparturesBelowAHeadMissFloor(
            boolean isChainDeclined,
            int offsetMinutes,
            @Nullable BetweenTheDepartures betweenTheDepartures
    ) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final LiveViewEventRecorder events = new LiveViewEventRecorder();
        try {
            assertMemoryLeak(() -> {
                createDepartureView("TIMESTAMP", RANGE_FRAME_SUM, "");
                final String frontierTs = shifted("2026-01-01T23:58:00.000000Z", offsetMinutes);
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    driveSeedToCompletion(job, "lv");
                    commitDeparture(job, shiftedRow("2026-01-01T23:40:00.000000Z", "a", "1.0", offsetMinutes));
                    commitDeparture(job, shiftedRow("2026-01-01T23:49:00.000000Z", "a", "2.0", offsetMinutes)
                            + ", " + shiftedRow("2026-01-01T23:50:00.000000Z", "b", "1.0", offsetMinutes)
                            + ", " + shiftedRow("2026-01-01T23:50:10.000000Z", "b", "1.0", offsetMinutes)
                            + ", " + shiftedRow("2026-01-01T23:50:20.000000Z", "b", "1.0", offsetMinutes)
                            + ", " + shiftedRow("2026-01-01T23:50:30.000000Z", "b", "1.0", offsetMinutes)
                            + ", " + shiftedRow("2026-01-01T23:50:40.000000Z", "b", "1.0", offsetMinutes)
                            + ", " + shiftedRow("2026-01-01T23:57:00.000000Z", "a", "1.5", offsetMinutes)
                            + ", " + shiftedRow("2026-01-01T23:58:00.000000Z", "a", "2.5", offsetMinutes)
                            + ", " + shiftedRow("2026-01-02T00:01:00.000000Z", "a", "4.5", offsetMinutes));
                    commitDeparture(job, shiftedRow("2026-01-02T00:02:00.000000Z", "a", "8.5", offsetMinutes));
                    final String rootBelowTheFrame = shifted("2026-01-01T23:40:00.000000Z", offsetMinutes) + " -> 1\n";
                    assertDepartureLadder(rootBelowTheFrame
                            + shifted("2026-01-02T00:01:00.000000Z", offsetMinutes) + " -> 10\n"
                            + shifted("2026-01-02T00:02:00.000000Z", offsetMinutes) + " -> 11\n");
                    final long headMissRepairsBefore = countHeadMissRepairs(job);
                    commitDeparture(job, shiftedRow("2026-01-02T00:01:00.000000Z", "a", "-4.5", offsetMinutes));
                    Assert.assertEquals("the first correction takes a localized head miss", headMissRepairsBefore + 1, countHeadMissRepairs(job));
                    assertDepartureLadder(rootBelowTheFrame
                            + shifted("2026-01-02T00:01:00.000000Z", offsetMinutes) + " -> 9\n"
                            + shifted("2026-01-02T00:02:00.000000Z", offsetMinutes) + " -> 10\n");
                    if (isChainDeclined) {
                        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
                    }
                    if (betweenTheDepartures != null) {
                        betweenTheDepartures.run(job);
                    }
                    final LiveViewInstance instance = departureView();
                    final LiveViewRefreshStats stats = job.getStatsForTest();
                    final long scanRowsBefore = instance.getO3ReplayScanRows();
                    final long generationBefore = departureGeneration();
                    events.start();
                    commitDeparture(job, shiftedRow("2026-01-02T00:02:00.000000Z", "a", "-8.5", offsetMinutes));
                    events.stop();
                    events.assertLogged(LiveViewEvent.O3_RESUME_FRONTIER_STATE_DERIVED, "[view=lv, frontier=" + frontierTs
                            + ", floor=" + shifted("2026-01-01T23:48:00.000000Z", offsetMinutes)
                            + ", openBelow=false, route=warm-up, rootMaxTs=" + shifted("2026-01-01T23:40:00.000000Z", offsetMinutes) + ", rows=8]");
                    Assert.assertEquals(0, stats.get(LiveViewRefreshStats.RESUME_FRONTIER_STATE_RESTORE_COUNT));
                    Assert.assertEquals(1, stats.get(LiveViewRefreshStats.RESUME_FRONTIER_STATE_WARM_UP_COUNT));
                    Assert.assertEquals("the replay's base row and the frame's eight", 9, instance.getO3ReplayScanRows() - scanRowsBefore);
                    Assert.assertEquals(isChainDeclined ? 0 : 1, stats.get(LiveViewRefreshStats.SPLICE_FRONTIER_TRUNCATE_COUNT));
                    Assert.assertEquals(isChainDeclined ? 1 : 0, stats.get(LiveViewRefreshStats.TRUNCATE_ZERO_ROW_KEEP_COUNT));
                    Assert.assertEquals("three publications", generationBefore + 3, departureGeneration());
                    assertDepartureLadder(rootBelowTheFrame + frontierTs + " -> 9\n");
                    Assert.assertEquals(ts(frontierTs), instance.getHeadCheckpointMaxTs());
                    Assert.assertEquals("at the repair commit", lastBaseSeqTxn(), instance.getHeadCheckpointBaseSeqTxn());
                    assertNoDepartureRepairMarker();
                    commitDeparture(job, shiftedRow("2026-01-01T23:59:00.000000Z", "a", "1.0", offsetMinutes)
                            + ", " + shiftedRow("2026-01-01T23:59:30.000000Z", "b", "1.0", offsetMinutes));
                }
                final String rows = "ts\tsym\tx\ts\n"
                        + shiftedViewRow("2026-01-01T23:40:00.000000Z", "a", "1.0", "1.0", offsetMinutes)
                        + shiftedViewRow("2026-01-01T23:49:00.000000Z", "a", "2.0", "3.0", offsetMinutes)
                        + shiftedViewRow("2026-01-01T23:50:00.000000Z", "b", "1.0", "1.0", offsetMinutes)
                        + shiftedViewRow("2026-01-01T23:50:10.000000Z", "b", "1.0", "2.0", offsetMinutes)
                        + shiftedViewRow("2026-01-01T23:50:20.000000Z", "b", "1.0", "3.0", offsetMinutes)
                        + shiftedViewRow("2026-01-01T23:50:30.000000Z", "b", "1.0", "4.0", offsetMinutes)
                        + shiftedViewRow("2026-01-01T23:50:40.000000Z", "b", "1.0", "5.0", offsetMinutes)
                        + shiftedViewRow("2026-01-01T23:57:00.000000Z", "a", "1.5", "3.5", offsetMinutes)
                        + shiftedViewRow("2026-01-01T23:58:00.000000Z", "a", "2.5", "6.0", offsetMinutes)
                        + shiftedViewRow("2026-01-01T23:59:00.000000Z", "a", "1.0", "7.0", offsetMinutes)
                        + shiftedViewRow("2026-01-01T23:59:30.000000Z", "b", "1.0", "6.0", offsetMinutes);
                assertDepartureRows(rows);
                assertMatchesRecompute("SELECT * FROM (SELECT ts, sym, x, " + RANGE_FRAME_SUM + ") ORDER BY ts, sym");
                assertNoRefreshFaults("lv");
                for (int restart = 0; restart < 2; restart++) {
                    restartLiveViewsAndRecover();
                    assertDepartureRestored(rows);
                }
            });
        } finally {
            events.stop();
        }
    }

    /**
     * {@link #commitARootAtTheFrontierUnderTheNewestDay}, then the second correction, with the
     * chain declined when {@code isChainDeclined}: the resume anchors on the root at 00:01 and
     * leaves the frontier at the root at 23:58, which counts every row at or below it. It restores
     * that root with no fold, keeps it through the truncate and puts the head on it at the repair
     * commit - the splice's seal re-stamps it, the declined chain's watermark publishes it - and
     * mints no checkpoint id.
     */
    private void assertTwoDeparturesOverARootAtTheFrontier(boolean isChainDeclined) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final LiveViewEventRecorder events = new LiveViewEventRecorder();
        try {
            assertMemoryLeak(() -> {
                createDepartureView("TIMESTAMP", ANCHORED_DAILY_SUM, "");
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    driveSeedToCompletion(job, "lv");
                    final LiveViewInstance instance = commitARootAtTheFrontierUnderTheNewestDay(job);
                    if (isChainDeclined) {
                        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
                    }
                    final LiveViewRefreshStats stats = job.getStatsForTest();
                    final LongList idsBefore = departureCheckpointIds();
                    final long generationBefore = departureGeneration();
                    final long nextCheckpointIdBefore = departureNextCheckpointId();
                    final long scanRowsBefore = instance.getO3ReplayScanRows();
                    final long resetsBefore = instance.getCheckpointTimelineResets();
                    events.start();
                    commitDeparture(job, "('2026-01-02T00:02:00.000000Z', 'a', -8.5)");
                    events.stop();
                    events.assertLogged(LiveViewEvent.O3_RESUME_FRONTIER_STATE_DERIVED, "[view=lv, frontier=2026-01-01T23:58:00.000000Z, "
                            + "floor=2026-01-01T00:00:00.000000Z, openBelow=false, route=restore, rootMaxTs=2026-01-01T23:58:00.000000Z, rows=0]");
                    Assert.assertEquals(1, stats.get(LiveViewRefreshStats.RESUME_FRONTIER_STATE_RESTORE_COUNT));
                    Assert.assertEquals(0, stats.get(LiveViewRefreshStats.RESUME_FRONTIER_STATE_WARM_UP_COUNT));
                    Assert.assertEquals("the replay's base row alone", 1, instance.getO3ReplayScanRows() - scanRowsBefore);
                    Assert.assertEquals("no checkpoint id is minted", nextCheckpointIdBefore, departureNextCheckpointId());
                    Assert.assertEquals("the timeline stays", resetsBefore, instance.getCheckpointTimelineResets());
                    if (isChainDeclined) {
                        Assert.assertEquals(1, stats.get(LiveViewRefreshStats.TRUNCATE_ZERO_ROW_KEEP_COUNT));
                        Assert.assertEquals(0, stats.get(LiveViewRefreshStats.SPLICE_FRONTIER_TRUNCATE_COUNT));
                        Assert.assertEquals("the truncate, the frontier truncate and the watermark", generationBefore + 3, departureGeneration());
                    } else {
                        Assert.assertEquals(1, stats.get(LiveViewRefreshStats.SPLICE_FRONTIER_TRUNCATE_COUNT));
                        Assert.assertEquals(0, stats.get(LiveViewRefreshStats.TRUNCATE_ZERO_ROW_KEEP_COUNT));
                    }
                    assertDepartureLadder("""
                            2026-01-01T23:57:00.000000Z -> 1
                            2026-01-01T23:58:00.000000Z -> 2
                            """);
                    final LongList idsAfter = departureCheckpointIds();
                    Assert.assertEquals(2, idsAfter.size());
                    Assert.assertEquals("the root at 23:57 stays", idsBefore.getQuick(0), idsAfter.getQuick(0));
                    Assert.assertEquals("the root at the frontier stays", idsBefore.getQuick(1), idsAfter.getQuick(1));
                    Assert.assertEquals(ts("2026-01-01T23:58:00.000000Z"), instance.getHeadCheckpointMaxTs());
                    Assert.assertEquals("at the repair commit", lastBaseSeqTxn(), instance.getHeadCheckpointBaseSeqTxn());
                    assertNoDepartureRepairMarker();
                    commitDeparture(job, "('2026-01-01T23:59:00.000000Z', 'a', 1.0)");
                }
                assertTheRootAtTheFrontierFoldedTheLateRow();
            });
        } finally {
            events.stop();
        }
    }

    /**
     * {@link #assertTwoDeparturesOverARootAtTheFrontier} with the truncate at the frontier failing
     * on the fault {@code armFault} arms, over the facade {@code ff}: the timeline retires, and the
     * seal at the frontier opens a fresh history on the state the resume restored from the root
     * that was there. {@code afterTheCorrection} runs once the correction's turns are done.
     */
    private void assertTwoDeparturesOverARootAtTheFrontierWhoseTruncateFails(
            FilesFacade ff,
            boolean isChainDeclined,
            Consumer<LiveViewRefreshJob> armFault,
            Runnable afterTheCorrection
    ) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(ff, () -> {
            createDepartureView("TIMESTAMP", ANCHORED_DAILY_SUM, "");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                final LiveViewInstance instance = commitARootAtTheFrontierUnderTheNewestDay(job);
                if (isChainDeclined) {
                    setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
                }
                final LiveViewRefreshStats stats = job.getStatsForTest();
                final long resetsBefore = instance.getCheckpointTimelineResets();
                armFault.accept(job);
                commitDeparture(job, "('2026-01-02T00:02:00.000000Z', 'a', -8.5)");
                hooks(job).setSimulateResumeHeadSealStart(null);
                afterTheCorrection.run();
                Assert.assertEquals("the resume restored the root at the frontier", 1, stats.get(LiveViewRefreshStats.RESUME_FRONTIER_STATE_RESTORE_COUNT));
                Assert.assertEquals("the failed truncate retires the timeline", resetsBefore + 1, instance.getCheckpointTimelineResets());
                Assert.assertEquals(0, instance.getCheckpointSealFailures());
                Assert.assertEquals(isChainDeclined ? 1 : 0, stats.get(LiveViewRefreshStats.TRUNCATE_ZERO_ROW_KEEP_COUNT));
                Assert.assertEquals(isChainDeclined ? 0 : 1, stats.get(LiveViewRefreshStats.SPLICE_FRONTIER_TRUNCATE_COUNT));
                Assert.assertEquals("the seal opens a fresh history", 1, departureGeneration());
                assertDepartureLadder("2026-01-01T23:58:00.000000Z -> 2\n");
                Assert.assertEquals(ts("2026-01-01T23:58:00.000000Z"), instance.getHeadCheckpointMaxTs());
                assertNoDepartureRepairMarker();
                commitDeparture(job, "('2026-01-01T23:59:00.000000Z', 'a', 1.0)");
            }
            assertTheRootAtTheFrontierFoldedTheLateRow();
        });
    }

    /**
     * {@link #assertTwoDeparturesOverARootAtTheFrontier} with the {@code nthOpen}-th read of the
     * timeline after the resume reads the frontier failing: the first is the lookup of the root
     * there, the second its restore. Either way the resume folds the day from its start into an
     * identity runtime, the truncate at the frontier drops the root there, and the seal replaces it
     * on the folded state. With the chain declined when {@code isChainDeclined}, the resume holds
     * no capture, and its zero-row tail runs that truncate after the commit.
     *
     * @param rootMaxTs the root the resume's log line names: none when the lookup failed
     */
    private void assertTwoDeparturesOverARootAtTheFrontierWhoseRestoreFails(
            boolean isChainDeclined,
            int nthOpen,
            String failureLog,
            String rootMaxTs
    ) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final TimelineOpenFault fault = new TimelineOpenFault();
        final LiveViewEventRecorder events = new LiveViewEventRecorder();
        try {
            assertMemoryLeak(fault, () -> {
                createDepartureView("TIMESTAMP", ANCHORED_DAILY_SUM, "");
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    driveSeedToCompletion(job, "lv");
                    final LiveViewInstance instance = commitARootAtTheFrontierUnderTheNewestDay(job);
                    if (isChainDeclined) {
                        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
                    }
                    final LiveViewRefreshStats stats = job.getStatsForTest();
                    final LongList idsBefore = departureCheckpointIds();
                    final long generationBefore = departureGeneration();
                    final long nextCheckpointIdBefore = departureNextCheckpointId();
                    final long scanRowsBefore = instance.getO3ReplayScanRows();
                    hooks(job).setSimulateResumeFrontierStateFoldStart(() -> fault.arm(instance, nthOpen));
                    events.start();
                    commitDeparture(job, "('2026-01-02T00:02:00.000000Z', 'a', -8.5)");
                    events.stop();
                    Assert.assertTrue("the read of the timeline fails", fault.hasFired());
                    events.assertLogged(failureLog);
                    events.assertLogged(LiveViewEvent.O3_RESUME_FRONTIER_STATE_DERIVED, "[view=lv, frontier=2026-01-01T23:58:00.000000Z, "
                            + "floor=2026-01-01T00:00:00.000000Z, openBelow=false, route=warm-up, rootMaxTs=" + rootMaxTs + ", rows=2]");
                    Assert.assertEquals(0, stats.get(LiveViewRefreshStats.RESUME_FRONTIER_STATE_RESTORE_COUNT));
                    Assert.assertEquals(1, stats.get(LiveViewRefreshStats.RESUME_FRONTIER_STATE_WARM_UP_COUNT));
                    Assert.assertEquals("the replay's base row and the day's two", 3, instance.getO3ReplayScanRows() - scanRowsBefore);
                    if (isChainDeclined) {
                        Assert.assertEquals(1, stats.get(LiveViewRefreshStats.TRUNCATE_ZERO_ROW_KEEP_COUNT));
                        Assert.assertEquals(0, stats.get(LiveViewRefreshStats.SPLICE_FRONTIER_TRUNCATE_COUNT));
                        Assert.assertEquals("the truncate, the frontier truncate and the seal", generationBefore + 3, departureGeneration());
                        Assert.assertEquals("the seal mints one checkpoint id", nextCheckpointIdBefore + 1, departureNextCheckpointId());
                    } else {
                        Assert.assertEquals(1, stats.get(LiveViewRefreshStats.SPLICE_FRONTIER_TRUNCATE_COUNT));
                    }
                    assertDepartureLadder("""
                            2026-01-01T23:57:00.000000Z -> 1
                            2026-01-01T23:58:00.000000Z -> 2
                            """);
                    final LongList idsAfter = departureCheckpointIds();
                    Assert.assertEquals(2, idsAfter.size());
                    Assert.assertEquals("the root at 23:57 stays", idsBefore.getQuick(0), idsAfter.getQuick(0));
                    Assert.assertNotEquals("the seal replaces the root at the frontier", idsBefore.getQuick(1), idsAfter.getQuick(1));
                    Assert.assertEquals(ts("2026-01-01T23:58:00.000000Z"), instance.getHeadCheckpointMaxTs());
                    assertNoDepartureRepairMarker();
                    commitDeparture(job, "('2026-01-01T23:59:00.000000Z', 'a', 1.0)");
                }
                assertTheRootAtTheFrontierFoldedTheLateRow();
            });
        } finally {
            events.stop();
        }
    }

    /**
     * The view {@link #commitARootAtTheFrontierUnderTheNewestDay} and the second correction leave,
     * with the late row at 23:59 folded over the state at 23:58: it holds the recompute's rows, and
     * every restart restores them.
     */
    private void assertTheRootAtTheFrontierFoldedTheLateRow() throws Exception {
        final String rows = """
                ts\tsym\tx\ts
                2026-01-01T23:57:00.000000Z\ta\t1.5\t1.5
                2026-01-01T23:58:00.000000Z\ta\t2.5\t4.0
                2026-01-01T23:59:00.000000Z\ta\t1.0\t5.0
                """;
        assertDepartureRows(rows);
        assertMatchesRecompute(ANCHORED_DAILY_SUM_RECOMPUTE);
        assertNoRefreshFaults("lv");
        for (int restart = 0; restart < 2; restart++) {
            restartLiveViewsAndRecover();
            assertDepartureRestored(rows);
        }
    }

    /**
     * The view's only row below the anchor is the frontier 23:58: the first commit puts it and the
     * next day's 00:01 under one root there. The first correction's head miss re-versions the roots
     * at 00:01 and 00:02, and the second resumes from the root at 00:01, with the chain declined
     * when {@code isChainDeclined}. No root sits at or below the frontier, so the resume folds the
     * day from its start into an identity runtime; the truncate at the frontier keeps no root and
     * retires the timeline, and the seal opens a fresh history at the frontier on the folded state.
     */
    private void assertTwoDeparturesLeavingTheOnlyRowBelowTheAnchor(boolean isChainDeclined) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final LiveViewEventRecorder events = new LiveViewEventRecorder();
        try {
            assertMemoryLeak(() -> {
                createDepartureView("TIMESTAMP", ANCHORED_DAILY_SUM, "");
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    driveSeedToCompletion(job, "lv");
                    commitDeparture(job, "('2026-01-01T23:58:00.000000Z', 'a', 2.5), ('2026-01-02T00:01:00.000000Z', 'a', 4.5)");
                    commitDeparture(job, "('2026-01-02T00:02:00.000000Z', 'a', 8.5)");
                    assertDepartureLadder("""
                            2026-01-02T00:01:00.000000Z -> 2
                            2026-01-02T00:02:00.000000Z -> 3
                            """);
                    final long headMissRepairsBefore = countHeadMissRepairs(job);
                    commitDeparture(job, "('2026-01-02T00:01:00.000000Z', 'a', -4.5)");
                    Assert.assertEquals("the first correction takes a localized head miss", headMissRepairsBefore + 1, countHeadMissRepairs(job));
                    assertDepartureLadder("""
                            2026-01-02T00:01:00.000000Z -> 1
                            2026-01-02T00:02:00.000000Z -> 2
                            """);
                    if (isChainDeclined) {
                        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
                    }
                    final LiveViewInstance instance = departureView();
                    final LiveViewRefreshStats stats = job.getStatsForTest();
                    final long resetsBefore = instance.getCheckpointTimelineResets();
                    final long scanRowsBefore = instance.getO3ReplayScanRows();
                    events.start();
                    commitDeparture(job, "('2026-01-02T00:02:00.000000Z', 'a', -8.5)");
                    events.stop();
                    events.assertLogged(LiveViewEvent.O3_RESUME_FRONTIER_STATE_DERIVED, "[view=lv, frontier=2026-01-01T23:58:00.000000Z, "
                            + "floor=2026-01-01T00:00:00.000000Z, openBelow=false, route=warm-up, rootMaxTs=, rows=1]");
                    Assert.assertEquals(0, stats.get(LiveViewRefreshStats.RESUME_FRONTIER_STATE_RESTORE_COUNT));
                    Assert.assertEquals(1, stats.get(LiveViewRefreshStats.RESUME_FRONTIER_STATE_WARM_UP_COUNT));
                    Assert.assertEquals("the replay's base row and the warm-up's", 2, instance.getO3ReplayScanRows() - scanRowsBefore);
                    Assert.assertEquals("the truncate at the frontier keeps no root", resetsBefore + 1, instance.getCheckpointTimelineResets());
                    Assert.assertEquals("the seal opens a fresh history", 1, departureGeneration());
                    assertDepartureLadder("2026-01-01T23:58:00.000000Z -> 1\n");
                    Assert.assertEquals(ts("2026-01-01T23:58:00.000000Z"), instance.getHeadCheckpointMaxTs());
                    Assert.assertEquals("at the repair commit", lastBaseSeqTxn(), instance.getHeadCheckpointBaseSeqTxn());
                    assertNoDepartureRepairMarker();
                    commitDeparture(job, "('2026-01-01T23:59:00.000000Z', 'a', 1.0)");
                }
                final String rows = """
                        ts\tsym\tx\ts
                        2026-01-01T23:58:00.000000Z\ta\t2.5\t2.5
                        2026-01-01T23:59:00.000000Z\ta\t1.0\t3.5
                        """;
                assertDepartureRows(rows);
                assertMatchesRecompute(ANCHORED_DAILY_SUM_RECOMPUTE);
                assertNoRefreshFaults("lv");
                for (int restart = 0; restart < 2; restart++) {
                    restartLiveViewsAndRecover();
                    assertDepartureRestored(rows);
                }
            });
        } finally {
            events.stop();
        }
    }

    /**
     * {@link #departTheNewestDayInTwoCorrections} with the clear of the marker the frontier truncate
     * wrote failing once the seal at the frontier has landed, with the chain declined when
     * {@code isChainDeclined}: the marker stays, two generations behind the one the seal published,
     * so the restart reads it as stale, clears it and restores the root at 23:58, and the late row
     * folds over it in order.
     */
    private void assertTwoDeparturesWhoseMarkerClearFails(boolean isChainDeclined) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final LiveViewMarkerClearFault fault = new LiveViewMarkerClearFault();
        assertMemoryLeak(fault, () -> {
            createDepartureView("TIMESTAMP", ANCHORED_DAILY_SUM, "");
            final NewestDay c = new NewestDay();
            c.isChainDeclined = isChainDeclined;
            c.isMarkerClearRefused = true;
            c.betweenTheDepartures = job -> hooks(job).setSimulateResumeHeadSealStart(fault::arm);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                departTheNewestDayInTwoCorrections(job, c, null);
            }
            fault.disarm();
            Assert.assertTrue("the clear of the marker must fail", fault.getRefusedClears() > 0);
            restartLiveViewsAndRecover();
            assertDepartureRestored(c.rows(2));
            assertNoDepartureRepairMarker();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                commitDeparture(job, c.row(c.before(59), "1.0"));
                commitDeparture(job, c.row(c.after(3), "3.0"));
            }
            assertDepartureRows(c.rows(4));
            assertMatchesRecompute(ANCHORED_DAILY_SUM_RECOMPUTE);
            assertNoRefreshFaults("lv");
            restartLiveViewsAndRecover();
            assertDepartureRestored(c.rows(4));
        });
    }

    /**
     * The base rows the second correction leaves to the newest day's two thousand keys: a
     * thousand keys with a row of the day before at 23:56, the commit's first; a's row at 23:57,
     * which seals the root there; a thousand keys with a row at 23:57:20, a's rows at 23:58 and the
     * next day's 00:01 in the next commit; a's 00:02 in a commit of its own; and the first
     * correction, which moves 00:01 out of the filter, a localized head miss.
     */
    private LiveViewInstance commitTwoThousandKeysUnderTheNewestDay(LiveViewRefreshJob job) throws Exception {
        final StringSink belowTheRoot = new StringSink();
        final StringSink aboveTheRoot = new StringSink();
        for (int i = 0; i < 1_000; i++) {
            belowTheRoot.put("('2026-01-01T23:56:00.000000Z'::timestamp + ").put(i * 10_000L).put(", 'k").put(i).put("', 1.0), ");
            aboveTheRoot.put("('2026-01-01T23:57:20.000000Z'::timestamp + ").put(i * 10_000L).put(", 'k").put(1_000 + i).put("', 1.0), ");
        }
        commitDeparture(job, belowTheRoot + "('2026-01-01T23:57:00.000000Z', 'a', 1.5)");
        commitDeparture(job, aboveTheRoot + "('2026-01-01T23:58:00.000000Z', 'a', 2.5), ('2026-01-02T00:01:00.000000Z', 'a', 4.5)");
        commitDeparture(job, "('2026-01-02T00:02:00.000000Z', 'a', 8.5)");
        final long headMissRepairsBefore = countHeadMissRepairs(job);
        commitDeparture(job, "('2026-01-02T00:01:00.000000Z', 'a', -4.5)");
        Assert.assertEquals("the first correction takes a localized head miss", headMissRepairsBefore + 1, countHeadMissRepairs(job));
        assertDepartureLadder("""
                2026-01-01T23:57:00.000000Z -> 1001
                2026-01-02T00:01:00.000000Z -> 2002
                2026-01-02T00:02:00.000000Z -> 2003
                """);
        return departureView();
    }

    // One late row of the day before for each of the two thousand keys, from 23:59 on, 1.0 each.
    private static String lateRowsOfTwoThousandKeys() {
        final StringSink sink = new StringSink();
        for (int i = 0; i < 2_000; i++) {
            if (i > 0) {
                sink.put(", ");
            }
            sink.put("('2026-01-01T23:59:00.000000Z'::timestamp + ").put(i * 10_000L).put(", 'k").put(i).put("', 1.0)");
        }
        return sink.toString();
    }

    // Each key's late row adds to the 1.0 of its row of the day before.
    private void assertTwoThousandKeysAddedTheirLateRows() throws Exception {
        assertQuery("SELECT count() c, min(s) lo, max(s) hi FROM lv WHERE ts >= '2026-01-01T23:59:00.000000Z'")
                .noLeakCheck()
                .expectSize()
                .noRandomAccess()
                .returns("c\tlo\thi\n2000\t2.0\t2.0\n");
    }

    /**
     * The root at the frontier the second correction leaves: roots at 23:57 and 23:58, each sealed
     * by its own commit; then twenty rows of c the filter rejects above 23:58, with the next day's
     * 00:01 a; then 00:02 a. A resume from the root at 23:58 would read those rows, so the first
     * correction, which moves 00:01 out of the filter, takes the localized head miss from the next
     * day's start, which re-versions the roots at 00:01 and 00:02.
     */
    private LiveViewInstance commitARootAtTheFrontierUnderTheNewestDay(LiveViewRefreshJob job) throws Exception {
        commitDeparture(job, "('2026-01-01T23:57:00.000000Z', 'a', 1.5)");
        commitDeparture(job, "('2026-01-01T23:58:00.000000Z', 'a', 2.5)");
        final StringSink rejected = new StringSink();
        for (int i = 0; i < 20; i++) {
            rejected.put("('2026-01-01T23:58:").put(i < 10 ? "0" : "").put(i).put(".500000Z', 'c', -1.0), ");
        }
        commitDeparture(job, rejected + "('2026-01-02T00:01:00.000000Z', 'a', 4.5)");
        commitDeparture(job, "('2026-01-02T00:02:00.000000Z', 'a', 8.5)");
        assertDepartureLadder("""
                2026-01-01T23:57:00.000000Z -> 1
                2026-01-01T23:58:00.000000Z -> 2
                2026-01-02T00:01:00.000000Z -> 3
                2026-01-02T00:02:00.000000Z -> 4
                """);
        final long headMissRepairsBefore = countHeadMissRepairs(job);
        commitDeparture(job, "('2026-01-02T00:01:00.000000Z', 'a', -4.5)");
        Assert.assertEquals("the first correction takes a localized head miss", headMissRepairsBefore + 1, countHeadMissRepairs(job));
        assertDepartureLadder("""
                2026-01-01T23:57:00.000000Z -> 1
                2026-01-01T23:58:00.000000Z -> 2
                2026-01-02T00:01:00.000000Z -> 2
                2026-01-02T00:02:00.000000Z -> 3
                """);
        return departureView();
    }

    // Whole-range resumes from an anchor that published on job.
    private static long countAnchorResumes(LiveViewRefreshJob job) {
        return job.getStatsForTest().getRouteCount(LiveViewCheckpointRepairRoute.ROUTE_RESUME_FROM_ANCHOR);
    }

    private void commitNewestDayRows(LiveViewRefreshJob job, NewestDay c, String values, long cadenceElapsedMicros) throws Exception {
        if (c.isDefaultCadence) {
            setCurrentMicros(currentMicros + cadenceElapsedMicros);
        }
        commitDeparture(job, values);
    }

    /**
     * The newest day's rows as {@code c} lays them out, then its first correction: rows of the key
     * at 23:57 1.5, then 23:58 2.5 with the next day's 00:01 4.5 in one commit, then 00:02 8.5, a
     * root at the end of each commit - unless {@link NewestDay#isSparse} puts 23:58 in a commit of
     * its own that seals none. The correction moves 00:01 out of the filter: a localized head miss
     * warms its runtime from the next day's start and re-versions the roots at 00:01 and 00:02 from
     * it, so the root at 00:01 holds no state of the day before.
     */
    private LiveViewInstance commitTheNewestDayAndItsFirstCorrection(LiveViewRefreshJob job, NewestDay c) throws Exception {
        if (c.isDayBelowLost) {
            commitTheDayTheBaseLoses(job);
        }
        commitNewestDayRows(job, c, c.row(c.before(57), "1.5"), DURATION_CADENCE_ELAPSED_MICROS);
        if (c.isSparse) {
            commitNewestDayRows(job, c, c.row(c.before(58), "2.5"), Micros.MINUTE_MICROS);
            commitNewestDayRows(job, c, c.row(c.after(1), "4.5"), DURATION_CADENCE_ELAPSED_MICROS);
        } else {
            commitNewestDayRows(job, c, c.row(c.before(58), "2.5") + ", " + c.row(c.after(1), "4.5"), DURATION_CADENCE_ELAPSED_MICROS);
        }
        commitNewestDayRows(job, c, c.row(c.after(2), "8.5"), DURATION_CADENCE_ELAPSED_MICROS);
        final LiveViewInstance instance = departureView();
        assertCheckpointLadder(instance, c.isNanos, c.ladderBelow + c.root(c.before(57), 1) + c.root(c.after(1), 3) + c.root(c.after(2), 4));
        final long headMissRepairsBefore = countHeadMissRepairs(job);
        final long resumesBefore = countAnchorResumes(job);
        commitNewestDayRows(job, c, c.row(c.after(1), c.departed("-4.5")), DURATION_CADENCE_ELAPSED_MICROS);
        if (c.isFirstCorrectionHeadMiss) {
            Assert.assertEquals("the first correction takes a localized head miss", headMissRepairsBefore + 1, countHeadMissRepairs(job));
        } else {
            Assert.assertEquals("the first correction resumes", resumesBefore + 1, countAnchorResumes(job));
        }
        assertCheckpointLadder(instance, c.isNanos, c.ladderBelow + c.root(c.before(57), 1) + c.root(c.after(1), 2) + c.root(c.after(2), 3));
        return instance;
    }

    private void convertTheDayBeforeToParquet(LiveViewRefreshJob job) throws Exception {
        execute("ALTER TABLE base CONVERT PARTITION TO PARQUET LIST '2026-01-01'");
        drainWalQueue();
        driveRefreshToQuiescence(job);
        assertQuery("SELECT name, isParquet FROM table_partitions('base')")
                .noLeakCheck()
                .expectSize()
                .noRandomAccess()
                .returns("""
                        name\tisParquet
                        2026-01-01\ttrue
                        2026-01-02\tfalse
                        """);
    }

    /**
     * The anchored frontier trigger: {@link #commitTheNewestDayAndItsFirstCorrection}, then
     * {@link NewestDay#betweenTheDepartures}, then the second correction in a separate commit,
     * which moves 00:02 out of the filter, with the chain declined when
     * {@link NewestDay#isChainDeclined}. The resume anchors on the root at 00:01 and replays
     * nothing, which leaves the view's frontier at 23:58, below the anchor. It derives the state at
     * 23:58 ahead of its commit: it restores the root at 23:57 and folds the base rows above it, and
     * the seal puts the root at 23:58 on that state, at the repair commit, in three publications.
     */
    private void departTheNewestDayInTwoCorrections(LiveViewRefreshJob job, NewestDay c, @Nullable LiveViewEventRecorder events) throws Exception {
        final LiveViewInstance instance = commitTheNewestDayAndItsFirstCorrection(job, c);
        if (c.isChainDeclined) {
            setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
        }
        if (c.betweenTheDepartures != null) {
            c.betweenTheDepartures.run(job);
        }
        final LiveViewRefreshStats stats = job.getStatsForTest();
        final long restoresBefore = stats.get(LiveViewRefreshStats.RESUME_FRONTIER_STATE_RESTORE_COUNT);
        final long warmUpsBefore = stats.get(LiveViewRefreshStats.RESUME_FRONTIER_STATE_WARM_UP_COUNT);
        final long spliceTruncatesBefore = stats.get(LiveViewRefreshStats.SPLICE_FRONTIER_TRUNCATE_COUNT);
        final long zeroRowKeepsBefore = stats.get(LiveViewRefreshStats.TRUNCATE_ZERO_ROW_KEEP_COUNT);
        final long scanRowsBefore = instance.getO3ReplayScanRows();
        final long resumesBefore = countAnchorResumes(job);
        final long resetsBefore = instance.getCheckpointTimelineResets();
        final long generationBefore = departureGeneration();
        final long nextCheckpointIdBefore = departureNextCheckpointId();
        final boolean isLogged = events != null && c.expectedLog != null;
        if (isLogged) {
            events.start();
        }
        commitNewestDayRows(job, c, c.row(c.after(2), c.departed("-8.5")), DURATION_CADENCE_ELAPSED_MICROS);
        if (isLogged) {
            events.stop();
            events.assertLogged(c.expectedLog);
        }
        Assert.assertEquals("the second correction resumes from an anchor", resumesBefore + 1, countAnchorResumes(job));
        Assert.assertEquals("the resume restores the root at 23:57", restoresBefore + 1, stats.get(LiveViewRefreshStats.RESUME_FRONTIER_STATE_RESTORE_COUNT));
        Assert.assertEquals(warmUpsBefore, stats.get(LiveViewRefreshStats.RESUME_FRONTIER_STATE_WARM_UP_COUNT));
        Assert.assertEquals("the replay's base row and the fold's", 1 + c.foldRows, instance.getO3ReplayScanRows() - scanRowsBefore);
        if (c.isChainDeclined) {
            Assert.assertEquals(zeroRowKeepsBefore + 1, stats.get(LiveViewRefreshStats.TRUNCATE_ZERO_ROW_KEEP_COUNT));
            Assert.assertEquals(spliceTruncatesBefore, stats.get(LiveViewRefreshStats.SPLICE_FRONTIER_TRUNCATE_COUNT));
            Assert.assertEquals("the seal mints one checkpoint id", nextCheckpointIdBefore + 1, departureNextCheckpointId());
            Assert.assertEquals("the truncate, the frontier truncate and the seal", generationBefore + 3, departureGeneration());
        } else {
            Assert.assertEquals(spliceTruncatesBefore + 1, stats.get(LiveViewRefreshStats.SPLICE_FRONTIER_TRUNCATE_COUNT));
            Assert.assertEquals(zeroRowKeepsBefore, stats.get(LiveViewRefreshStats.TRUNCATE_ZERO_ROW_KEEP_COUNT));
            Assert.assertEquals("the splice, the frontier truncate and the seal", generationBefore + 3, departureGeneration());
        }
        Assert.assertEquals("the timeline stays", resetsBefore, instance.getCheckpointTimelineResets());
        assertCheckpointLadder(instance, c.isNanos, c.ladderBelow + c.root(c.before(57), 1) + c.root(c.before(58), 2));
        Assert.assertEquals(c.viewTs(c.before(58)), instance.getHeadCheckpointMaxTs());
        Assert.assertEquals("at the repair commit", lastBaseSeqTxn(), instance.getHeadCheckpointBaseSeqTxn());
        try (Path dir = departureCheckpointsDir()) {
            Assert.assertEquals(
                    c.isMarkerClearRefused ? "the marker whose clear failed stays" : "no repair marker stays",
                    c.isMarkerClearRefused,
                    LiveViewCheckpointRepairMarker.exists(configuration.getFilesFacade(), dir)
            );
        }
        assertDepartureRows(c.rows(2));
    }

    // Takes the checkpoint directory back to the crash image crashImageDir holds, as a process
    // that died where the image was taken leaves it.
    private void restoreTheCrashImage() {
        final TableToken viewToken = engine.verifyTableName("lv");
        engine.getLiveViewRegistry().clear();
        engine.releaseAllReaders();
        engine.releaseAllWriters();
        engine.releaseInactive();
        try (
                Path checkpoints = new Path().of(configuration.getDbRoot()).concat(viewToken).concat(LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME).slash();
                Path crashImage = crashImageDir()
        ) {
            final FilesFacade ff = configuration.getFilesFacade();
            Assert.assertTrue(ff.rmdir(checkpoints));
            TestUtils.copyDirectory(crashImage, checkpoints, configuration.getMkDirMode());
            Assert.assertTrue(ff.rmdir(crashImage));
        }
    }

    // ts moved minutes on, in the same format.
    private static String shifted(String ts, int minutes) {
        final StringSink sink = new StringSink();
        MicrosFormatUtils.appendDateTimeUSec(sink, ts(ts) + minutes * Micros.MINUTE_MICROS);
        return sink.toString();
    }

    private static String shiftedRow(String ts, String sym, String x, int minutes) {
        return "('" + shifted(ts, minutes) + "', '" + sym + "', " + x + ")";
    }

    private static String shiftedViewRow(String ts, String sym, String x, String s, int minutes) {
        return shifted(ts, minutes) + '\t' + sym + '\t' + x + '\t' + s + '\n';
    }

    /**
     * Each restart after a zero-row resume that retired its truncated timeline and a forward
     * row at 00:05 that opened a fresh history: the view restores from that row's root.
     */
    private void assertDepartureRestoresTwiceAfterARetiredZeroRowResume() throws Exception {
        final String rows = CHAIN_DECLINED_DEPARTURE_ROWS + "2026-01-01T00:05:00.000000Z\ta\t4.5\t6.5\n";
        assertDepartureRows(rows);
        assertDepartureRestoresTwice(rows, "('2026-01-01T00:06:00.000000Z', 'a', 1.0)", """
                2026-01-01T00:06:00.000000Z\ta\t1.0\t7.0
                """);
    }

    // A zero-row resume that held no capture and retired its truncated timeline, as every such
    // resume did before it could keep it: the timeline and the marker are gone.
    private void assertZeroRowResumeRetired(LiveViewRefreshJob job, LiveViewInstance instance, long resetsBefore, long sealFailures) {
        Assert.assertEquals("the truncated timeline retires", resetsBefore + 1, instance.getCheckpointTimelineResets());
        Assert.assertEquals(sealFailures, instance.getCheckpointSealFailures());
        Assert.assertEquals(0, job.getStatsForTest().get(LiveViewRefreshStats.TRUNCATE_ZERO_ROW_KEEP_COUNT));
        assertNoDepartureTimeline();
        assertNoDepartureRepairMarker();
    }

    /**
     * The item's trigger with the chain declined, over the day the base loses when
     * {@code isDayLost}, and a crash image of the checkpoint directory taken where the zero-row
     * resume starts its publication: after the replacement commit, under the truncate's marker.
     * The restart from that image finds the marker live and rebuilds from the applied base.
     */
    private void assertCrashAfterAZeroRowResumeCommits(boolean isDayLost) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
        assertMemoryLeak(() -> {
            createDepartureView("TIMESTAMP", DEPARTURE_SUM + " s FROM base WHERE x > 0", "");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                if (isDayLost) {
                    commitTheDayTheBaseLoses(job);
                }
                commitDeparture(job, "('2026-01-01T00:01:00.000000Z', 'a', 1.5)");
                commitDeparture(job, "('2026-01-01T00:02:00.000000Z', 'a', 2.5)");
                final long generationBefore = departureGeneration();
                final AtomicBoolean hasCrashed = new AtomicBoolean();
                try (Path checkpoints = departureCheckpointsDir().slash(); Path crashImage = crashImageDir()) {
                    hooks(job).setSimulateResumeHeadSealStart(() -> {
                        TestUtils.copyDirectory(checkpoints, crashImage, configuration.getMkDirMode());
                        hasCrashed.set(true);
                    });
                    commitDeparture(job, "('2026-01-01T00:02:00.000000Z', 'a', -2.5)");
                    hooks(job).setSimulateResumeHeadSealStart(null);
                }
                Assert.assertTrue("the zero-row resume must reach its publication", hasCrashed.get());
                try (Path crashImage = crashImageDir()) {
                    Assert.assertTrue(LiveViewCheckpointRepairMarker.exists(configuration.getFilesFacade(), crashImage));
                    Assert.assertEquals(generationBefore, LiveViewCheckpointRepairMarker.readBaseGeneration(configuration, crashImage));
                }
            }
            final String rows = isDayLost ? CHAIN_DECLINED_DEPARTURE_ROWS : """
                    ts\tsym\tx\ts
                    2026-01-01T00:01:00.000000Z\ta\t1.5\t1.5
                    """;
            assertDepartureRows(rows);
            final TableToken viewToken = engine.verifyTableName("lv");
            engine.getLiveViewRegistry().clear();
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            engine.releaseInactive();
            try (
                    Path checkpoints = new Path().of(configuration.getDbRoot()).concat(viewToken).concat(LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME).slash();
                    Path crashImage = crashImageDir()
            ) {
                final FilesFacade ff = configuration.getFilesFacade();
                Assert.assertTrue(ff.rmdir(checkpoints));
                TestUtils.copyDirectory(crashImage, checkpoints, configuration.getMkDirMode());
                Assert.assertTrue(ff.rmdir(crashImage));
            }
            final LiveViewEventRecorder events = new LiveViewEventRecorder();
            events.start();
            try {
                restartLiveViewsAndRecover();
                events.assertLogged(LiveViewEvent.RESTART_REBUILD, "[view=lv, cause=prefix preservation repair marker present");
            } finally {
                events.stop();
            }
            if (isDayLost) {
                Assert.assertEquals("rebuild_blocked", LiveViewCheckpointRecoveryPhase.routeName(departureView().getCheckpointRestoreRoute()));
                Assert.assertTrue(departureView().isCheckpointRecoveryBlocked());
                assertDepartureRows(rows);
            } else {
                assertRebuiltFromAppliedBase("lv");
                Assert.assertFalse(departureView().isCheckpointRecoveryBlocked());
                assertDepartureRows(rows);
                assertDepartureMatchesRecompute();
            }
        });
    }

    private void assertDepartureLadderNanos(String expected) {
        assertCheckpointLadder(departureView(), true, expected);
    }

    private void assertDepartureMatchesRecompute() throws Exception {
        TestUtils.assertSqlCursors(
                engine,
                sqlExecutionContext,
                "SELECT ts, sym, x, " + DEPARTURE_SUM + " s FROM base WHERE x > 0 ORDER BY ts, sym",
                "(lv) ORDER BY ts, sym",
                LOG,
                true
        );
        assertNoRefreshFaults("lv");
    }

    /**
     * After a restart: the view came back on its timeline, active, holding {@code expectedRows}.
     */
    private void assertDepartureRestored(String expectedRows) throws Exception {
        assertRestoredFromTimeline("lv");
        Assert.assertFalse(departureView().isCheckpointRecoveryBlocked());
        assertQuery("SELECT view_status FROM live_views() WHERE view_name = 'lv'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("view_status\nactive\n");
        assertDepartureRows(expectedRows);
        assertNoRefreshFaults("lv");
    }

    /**
     * Restarts twice, and asserts each restart restores the view from its timeline with its
     * rows. Between the two, {@code forwardRow} folds onto the state the restore put back, and
     * the view must add {@code forwardRowOutput} for it.
     */
    private void assertDepartureRestoresTwice(String rows, String forwardRow, String forwardRowOutput) throws Exception {
        restartLiveViewsAndRecover();
        assertDepartureRestored(rows);
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            commitDeparture(job, forwardRow);
        }
        final String grownRows = rows + forwardRowOutput;
        assertDepartureRows(grownRows);
        assertNoRefreshFaults("lv");
        restartLiveViewsAndRecover();
        assertDepartureRestored(grownRows);
    }

    /**
     * The minute fixture over a deduplicating base, with {@code b}'s row at 00:55, the floor of
     * the one-minute frame of the frontier 00:56 the upsert of 00:57 to 00:59 out of the filter
     * leaves, over the day the base lost when {@code isDayLost}. The rebuild warms the frontier's
     * state from that floor - three rows - and seals it there. After the restart, a row of
     * {@code b} at exactly the frontier collides with nothing, so the raw-WAL drain reads it in
     * order, with no repair, and it folds over the restored root: {@code b}'s frame holds its rows
     * at 00:55 and 00:56.
     */
    private void assertANewKeyAtTheFrontierFoldsOntoTheSealedFrontierState(boolean isDayLost) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1_000_000);
        assertMemoryLeak(() -> {
            createHeadMissDepartureView("TIMESTAMP");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                commitDeparture(job, "('2025-12-31T23:55:00.000000Z', 'a', 0.5)");
                if (isDayLost) {
                    execute("ALTER TABLE base DROP PARTITION LIST '2025-12-31'");
                    drainWalQueue();
                    driveRefreshToQuiescence(job);
                }
                commitDeparture(job, minuteRowsOfA(0, 30, "1.0"));
                setCurrentMicros(currentMicros + DURATION_CADENCE_ELAPSED_MICROS);
                commitDeparture(job, minuteRowsOfA(31, 55, "1.0") + ", ('2026-01-01T00:55:00.000000Z', 'b', 1.0), " + minuteRowsOfA(56, 59, "1.0"));
                assertZeroRowDepartureSealsTheFrontier(
                        job,
                        () -> execute("INSERT INTO base VALUES " + minuteRowsOfA(57, 59, "-1.0")),
                        "2026-01-01T00:56:00.000000Z",
                        FRONTIER_STATE_WARM_UP,
                        1,
                        // The replay reads 00:56 and the three upserted rows, the warm-up both rows
                        // at 00:55 and the one at 00:56.
                        7,
                        3,
                        false,
                        """
                                2025-12-31T23:55:00.000000Z -> 1
                                2026-01-01T00:56:00.000000Z -> 59
                                """
                );
            }
            final String rows = headMissDepartureRows(true, 55) + """
                    2026-01-01T00:55:00.000000Z\tb\t1.0\t1.0
                    2026-01-01T00:56:00.000000Z\ta\t1.0\t2.0
                    """;
            assertDepartureRows(rows);
            restartLiveViewsAndRecover();
            assertRestoredFromTimeline("lv");
            assertDepartureRows(rows);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final long headMissRepairsBefore = countHeadMissRepairs(job);
                final long resumesBefore = departureView().getCheckpointRepairResumes();
                commitDeparture(job, "('2026-01-01T00:56:00.000000Z', 'b', 1.0)");
                Assert.assertEquals("no repair", headMissRepairsBefore, countHeadMissRepairs(job));
                Assert.assertEquals("no resume", resumesBefore, departureView().getCheckpointRepairResumes());
            }
            final String rowsWithTie = rows + "2026-01-01T00:56:00.000000Z\tb\t1.0\t2.0\n";
            assertDepartureRows(rowsWithTie);
            restartLiveViewsAndRecover();
            assertRestoredFromTimeline("lv");
            Assert.assertFalse(departureView().isCheckpointRecoveryBlocked());
            assertDepartureRows(rowsWithTie);
            assertNoRefreshFaults("lv");
        });
    }

    /**
     * The minute fixture over a deduplicating base that lost the 2025-12-31 day: the three newest
     * rows move out of the filter to {@code departedX} and nothing is emitted in their place. The
     * rebuild warmed its state from one minute below them, which is not the state at the new
     * frontier 00:56, so it derives that state ahead of its commit from the frame floor 00:55,
     * truncates the root the splice kept at 00:59 and seals 00:56. Every restart restores from it
     * over the day the base lost, where the repair once retired the timeline and the restatement
     * guard stopped the view. An upsert of the row at the frontier after the first restart repairs
     * it over the restored root.
     */
    private void assertAnUpsertMovingEveryNewestRowOutOfTheFilterOverALostDayRestoresRetainedRows(String departedX) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1_000_000);
        assertMemoryLeak(() -> {
            createHeadMissDepartureView("TIMESTAMP");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                commitMinuteBatchesOverTheLostDay(job);
                assertZeroRowDepartureSealsTheFrontier(
                        job,
                        () -> execute("INSERT INTO base VALUES " + minuteRowsOfA(57, 59, departedX)),
                        "2026-01-01T00:56:00.000000Z",
                        FRONTIER_STATE_WARM_UP,
                        1,
                        // The replay reads 00:56 and the three upserted rows, the warm-up 00:55 and 00:56.
                        6,
                        3,
                        false,
                        """
                                2025-12-31T23:55:00.000000Z -> 1
                                2026-01-01T00:56:00.000000Z -> 58
                                """
                );
            }
            final String rows = headMissDepartureRows(true, 56);
            assertDepartureRows(rows);
            assertTieAtTheFrontierFoldsOntoTheRestoredRoot(
                    rows,
                    "('2026-01-01T00:56:00.000000Z', 'a', 2.0)",
                    headMissDepartureRows(true, 55) + "2026-01-01T00:56:00.000000Z\ta\t2.0\t3.0\n"
            );
        });
    }

    private void assertDepartureRows(String expected) throws Exception {
        assertQuery("SELECT ts, sym, x, s FROM lv")
                .noLeakCheck()
                .timestamp("ts")
                .expectSize()
                .returns(expected);
    }

    private void assertNoDepartureTimeline() {
        Assert.assertFalse("the view keeps no timeline", isDepartureTimelineOnDisk());
    }

    /**
     * The item's own sequence: two roots above the day the base loses, the newest one's row
     * upserted out of the filter, then a late row between the two roots. {@code departedValue}
     * is what the upsert writes; every value the filter rejects departs the row alike.
     */
    private void assertDepartedNewestRowThenALateRowRestore(
            String departedValue,
            String inMemoryClause,
            boolean isDurationCadence
    ) throws Exception {
        createDepartureView("TIMESTAMP", DEPARTURE_SUM + " s FROM base WHERE x > 0", inMemoryClause);
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            driveSeedToCompletion(job, "lv");
            commitTheDayTheBaseLoses(job);
            if (isDurationCadence) {
                setCurrentMicros(currentMicros + 6 * Micros.MINUTE_MICROS);
            }
            commitDeparture(job, "('2026-01-01T00:01:00.000000Z', 'a', 1.5)");
            if (isDurationCadence) {
                setCurrentMicros(currentMicros + 6 * Micros.MINUTE_MICROS);
            }
            commitDeparture(job, "('2026-01-01T00:02:00.000000Z', 'a', 2.5)");
            assertDepartureLadder("""
                    2025-12-31T12:00:00.000000Z -> 1
                    2026-01-01T00:01:00.000000Z -> 2
                    2026-01-01T00:02:00.000000Z -> 3
                    """);
            // The newest row leaves the view. The resume replays nothing, and the root its splice
            // kept at the departed row holds the state below it: the truncate drops that root.
            commitDeparture(job, "('2026-01-01T00:02:00.000000Z', 'a', " + departedValue + ")");
            assertDepartureLadder("""
                    2025-12-31T12:00:00.000000Z -> 1
                    2026-01-01T00:01:00.000000Z -> 2
                    """);
            Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.SPLICE_FRONTIER_TRUNCATE_COUNT));
            // The anchor sits at the view's new frontier, and its state is the frontier's.
            Assert.assertEquals(0, job.getStatsForTest().get(LiveViewRefreshStats.RESUME_FRONTIER_STATE_RESTORE_COUNT));
            Assert.assertEquals(0, job.getStatsForTest().get(LiveViewRefreshStats.RESUME_FRONTIER_STATE_WARM_UP_COUNT));
            Assert.assertEquals(ts("2026-01-01T00:01:00.000000Z"), departureView().getHeadCheckpointMaxTs());
            // A late row between the two roots resumes from the root at the frontier, with
            // nothing above it.
            commitDeparture(job, "('2026-01-01T00:01:30.000000Z', 'a', 3.0)");
            assertDepartureLadder("""
                    2025-12-31T12:00:00.000000Z -> 1
                    2026-01-01T00:01:00.000000Z -> 2
                    2026-01-01T00:01:30.000000Z -> 3
                    """);
            Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.SPLICE_FRONTIER_TRUNCATE_COUNT));
        }
        assertDepartureRows(DEPARTED_ROW_THEN_LATE_ROW);
        assertNoRefreshFaults("lv");
        assertDepartureRestoresTwice(DEPARTED_ROW_THEN_LATE_ROW, "('2026-01-01T00:03:00.000000Z', 'a', 4.0)", """
                2026-01-01T00:03:00.000000Z\ta\t4.0\t8.5
                """);
    }

    /**
     * Runs {@link #commitSingleDeparture} over the view {@code selectTail} describes, whose
     * window gives the three rows left {@code s1}, {@code s2} and {@code s3}, and the forward row
     * after the first restart {@code forwardS}.
     */
    private void assertSingleDepartureRestores(String selectTail, String s1, String s2, String s3, String forwardS) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> {
            createDepartureView("TIMESTAMP", selectTail, "");
            assertSingleDepartureOfTheViewRestores(s1, s2, s3, forwardS);
        });
    }

    private void assertSingleDepartureOfTheViewRestores(String s1, String s2, String s3, String forwardS) throws Exception {
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            driveSeedToCompletion(job, "lv");
            commitSingleDeparture(job);
            Assert.assertEquals(1, job.getStatsForTest().get(LiveViewRefreshStats.SPLICE_FRONTIER_TRUNCATE_COUNT));
        }
        final String rows = singleDepartureRows(s1, s2, s3);
        assertDepartureRows(rows);
        assertNoRefreshFaults("lv");
        assertDepartureRestoresTwice(rows, SINGLE_DEPARTURE_FORWARD_ROW, "2026-01-01T00:05:00.000000Z\ta\t4.5\t" + forwardS + "\n");
    }

    /**
     * B1's first correction: over the day the base loses, a root at 00:01, rows 00:02 and 00:03
     * under one root at 00:03, and a root at 00:04, then the chained correction that moves 00:03
     * out of the filter. Its splice re-versions the root at 00:03 with the row below it, a root
     * that holds no row of its own, under the root at 00:04.
     */
    private LiveViewInstance commitARowlessRootUnderTheNewestRoot(LiveViewRefreshJob job) throws Exception {
        commitTheDayTheBaseLoses(job);
        commitDeparture(job, "('2026-01-01T00:01:00.000000Z', 'a', 1.5)");
        commitDeparture(job, "('2026-01-01T00:02:00.000000Z', 'a', 2.5), ('2026-01-01T00:03:00.000000Z', 'a', 4.5)");
        commitDeparture(job, "('2026-01-01T00:04:00.000000Z', 'a', 8.5)");
        commitDeparture(job, "('2026-01-01T00:03:00.000000Z', 'a', -4.5)");
        assertDepartureLadder("""
                2025-12-31T12:00:00.000000Z -> 1
                2026-01-01T00:01:00.000000Z -> 2
                2026-01-01T00:03:00.000000Z -> 3
                2026-01-01T00:04:00.000000Z -> 4
                """);
        return departureView();
    }

    // The day the base loses, then a root at 00:01 and one at 00:02, each sealed by its own
    // commit: at one row per seal, or past the duration cadence when isDurationCadence.
    private LiveViewInstance commitTwoRootsAboveTheLostDay(LiveViewRefreshJob job, boolean isDurationCadence) throws Exception {
        commitTheDayTheBaseLoses(job);
        if (isDurationCadence) {
            setCurrentMicros(currentMicros + 6 * Micros.MINUTE_MICROS);
        }
        commitDeparture(job, "('2026-01-01T00:01:00.000000Z', 'a', 1.5)");
        if (isDurationCadence) {
            setCurrentMicros(currentMicros + 6 * Micros.MINUTE_MICROS);
        }
        commitDeparture(job, "('2026-01-01T00:02:00.000000Z', 'a', 2.5)");
        assertDepartureLadder("""
                2025-12-31T12:00:00.000000Z -> 1
                2026-01-01T00:01:00.000000Z -> 2
                2026-01-01T00:02:00.000000Z -> 3
                """);
        return departureView();
    }

    private void commitDeparture(LiveViewRefreshJob job, String values) throws Exception {
        execute("INSERT INTO base VALUES " + values);
        drainWalQueue();
        driveRefreshToQuiescence(job);
    }

    private void departTheNewestRowWithTheChainDeclined(LiveViewRefreshJob job, String departedValue) throws Exception {
        departTheNewestRowWithTheChainDeclined(job, departedValue, false);
    }

    /**
     * The item's trigger, under a checkpoint chain the configuration declines: the day the base
     * loses and a root each at 00:01 and 00:02 ({@link #commitTwoRootsAboveTheLostDay}), then the
     * upsert of 00:02 to {@code departedValue}, which the filter rejects. The resume truncates the
     * timeline at its anchor 00:01 ahead of its replacement commit and replays no row, which leaves
     * the view's frontier on the anchor: a watermark publishes the truncated generation at the
     * repair commit, and mints no root.
     */
    private void departTheNewestRowWithTheChainDeclined(LiveViewRefreshJob job, String departedValue, boolean isDurationCadence) throws Exception {
        final LiveViewInstance instance = commitTwoRootsAboveTheLostDay(job, isDurationCadence);
        final long generationBefore = departureGeneration();
        final long nextCheckpointIdBefore = departureNextCheckpointId();
        final long resetsBefore = instance.getCheckpointTimelineResets();
        final long sealFailuresBefore = instance.getCheckpointSealFailures();
        final long keepsBefore = job.getStatsForTest().get(LiveViewRefreshStats.TRUNCATE_ZERO_ROW_KEEP_COUNT);
        final long derivationsBefore = job.getStatsForTest().get(LiveViewRefreshStats.RESUME_FRONTIER_STATE_RESTORE_COUNT)
                + job.getStatsForTest().get(LiveViewRefreshStats.RESUME_FRONTIER_STATE_WARM_UP_COUNT);
        commitDeparture(job, "('2026-01-01T00:02:00.000000Z', 'a', " + departedValue + ")");
        Assert.assertEquals("the zero-row resume keeps its timeline", resetsBefore, instance.getCheckpointTimelineResets());
        Assert.assertEquals(keepsBefore + 1, job.getStatsForTest().get(LiveViewRefreshStats.TRUNCATE_ZERO_ROW_KEEP_COUNT));
        Assert.assertEquals(
                "the anchor sits at the frontier, so the resume derives no state there",
                derivationsBefore,
                job.getStatsForTest().get(LiveViewRefreshStats.RESUME_FRONTIER_STATE_RESTORE_COUNT)
                        + job.getStatsForTest().get(LiveViewRefreshStats.RESUME_FRONTIER_STATE_WARM_UP_COUNT)
        );
        Assert.assertEquals(0, job.getStatsForTest().get(LiveViewRefreshStats.SPLICE_FRONTIER_TRUNCATE_COUNT));
        Assert.assertEquals(0, job.getStatsForTest().get(LiveViewRefreshStats.SPLICE_ZERO_ROW_KEEP_COUNT));
        assertDepartureLadder(CHAIN_DECLINED_DEPARTURE_LADDER);
        Assert.assertEquals("the truncate and the watermark", generationBefore + 2, departureGeneration());
        Assert.assertEquals("the watermark mints no checkpoint id", nextCheckpointIdBefore, departureNextCheckpointId());
        Assert.assertEquals(ts("2026-01-01T00:01:00.000000Z"), instance.getHeadCheckpointMaxTs());
        Assert.assertEquals("at the repair commit", lastBaseSeqTxn(), instance.getHeadCheckpointBaseSeqTxn());
        Assert.assertEquals(sealFailuresBefore, instance.getCheckpointSealFailures());
        assertNoDepartureRepairMarker();
    }

    // One refresh pass, the way one worker turn takes the notifications waiting for it.
    private void runOneDeparturePass(LiveViewRefreshJob job) {
        advanceClockToNextRefreshPass();
        drainWalQueue();
        job.run();
        drainWalQueue();
    }

    /**
     * The single-departure shape: the day the base loses, a root per commit above it, then one
     * commit that seals two rows under one root, at the newer of them, whose row an upsert then
     * moves out of the filter. The departed row held the key's largest value.
     */
    private void commitSingleDeparture(LiveViewRefreshJob job) throws Exception {
        commitTheDayTheBaseLoses(job);
        commitDeparture(job, "('2026-01-01T00:01:00.000000Z', 'a', 1.5)");
        commitDeparture(job, "('2026-01-01T00:02:00.000000Z', 'a', 2.5), ('2026-01-01T00:03:00.000000Z', 'a', 9.5)");
        assertDepartureLadder("""
                2025-12-31T12:00:00.000000Z -> 1
                2026-01-01T00:01:00.000000Z -> 2
                2026-01-01T00:03:00.000000Z -> 4
                """);
        commitDeparture(job, "('2026-01-01T00:03:00.000000Z', 'a', -9.5)");
        assertDepartureLadder(SINGLE_DEPARTURE_LADDER);
    }

    /**
     * The head-miss departure fixture: the row 2025-12-31T23:55 of a day the base then drops, a
     * row a minute from 00:00 to 00:30 the cadence leaves unsealed, then one from 00:31 to 00:59,
     * which seals a root at 00:59.
     */
    // commitMinuteBatchesOverTheLostDay over a base with nanosecond timestamps, with secondBatchTail
    // appended to the second batch.
    private void commitNanosMinuteBatchesOverTheLostDay(LiveViewRefreshJob job, String secondBatchTail) throws Exception {
        commitDeparture(job, "('2025-12-31T23:55:00.000000Z', 'a', 0.5)");
        execute("ALTER TABLE base DROP PARTITION LIST '2025-12-31'");
        drainWalQueue();
        driveRefreshToQuiescence(job);
        commitDeparture(job, minuteRowsOfA(0, 30, "1.0"));
        setCurrentMicros(currentMicros + DURATION_CADENCE_ELAPSED_MICROS);
        commitDeparture(job, minuteRowsOfA(31, 59, "1.0") + secondBatchTail);
        assertDepartureLadderNanos("2025-12-31T23:55:00.000000000Z -> 1\n"
                + "2026-01-01T00:59:00.000000000Z -> " + (secondBatchTail.isEmpty() ? 61 : 62) + "\n");
    }

    private void commitMinuteBatchesOverTheLostDay(LiveViewRefreshJob job) throws Exception {
        commitDeparture(job, "('2025-12-31T23:55:00.000000Z', 'a', 0.5)");
        execute("ALTER TABLE base DROP PARTITION LIST '2025-12-31'");
        drainWalQueue();
        driveRefreshToQuiescence(job);
        commitDeparture(job, minuteRowsOfA(0, 30, "1.0"));
        setCurrentMicros(currentMicros + DURATION_CADENCE_ELAPSED_MICROS);
        commitDeparture(job, minuteRowsOfA(31, 59, "1.0"));
        assertDepartureLadder("""
                2025-12-31T23:55:00.000000Z -> 1
                2026-01-01T00:59:00.000000Z -> 61
                """);
    }

    /**
     * Commits the one row of a day the base then drops, which the view walks past and keeps:
     * from here on a rebuild from the applied base would lose it.
     */
    private void commitTheDayTheBaseLoses(LiveViewRefreshJob job) throws Exception {
        commitDeparture(job, "('2025-12-31T12:00:00.000000Z', 'a', 0.5)");
        execute("ALTER TABLE base DROP PARTITION LIST '2025-12-31'");
        drainWalQueue();
        driveRefreshToQuiescence(job);
    }

    /**
     * A view over a deduplicating base that keeps the rows {@code WHERE x > 0}, so an upsert of a
     * value the filter rejects moves a row out of it.
     */
    private void createHeadMissDepartureView(String timestampType) throws Exception {
        execute("CREATE TABLE base (ts " + timestampType + ", sym SYMBOL, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, sym)");
        execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + HEAD_MISS_DEPARTURE_VIEW_SQL);
    }

    private void createDepartureView(String timestampType, String selectTail, String inMemoryClause) throws Exception {
        execute("CREATE TABLE base (ts " + timestampType + ", sym SYMBOL, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, sym)");
        execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms " + inMemoryClause + "START FROM BEGINNING AS SELECT ts, sym, x, " + selectTail);
    }

    private LongList departureCheckpointIds() {
        final LongList ids = new LongList();
        try (
                Path dir = departureCheckpointsDir();
                LiveViewCheckpointMetaStore store = new LiveViewCheckpointMetaStore(configuration);
                LiveViewCheckpointTimelineReader reader = new LiveViewCheckpointTimelineReader(configuration)
        ) {
            store.of(dir);
            reader.of(dir);
            try (LiveViewCheckpointGenerationPin pin = store.pin()) {
                reader.iterateAll(pin.getTimelineRootRef(), entry -> ids.add(entry.checkpointId));
            }
        }
        return ids;
    }

    private long departureGeneration() {
        try (Path dir = departureCheckpointsDir(); LiveViewCheckpointMetaStore store = new LiveViewCheckpointMetaStore(configuration)) {
            store.of(dir);
            return store.getSuperblock().generation;
        }
    }

    private long departureNextCheckpointId() {
        try (Path dir = departureCheckpointsDir(); LiveViewCheckpointMetaStore store = new LiveViewCheckpointMetaStore(configuration)) {
            store.of(dir);
            return store.getSuperblock().nextCheckpointId;
        }
    }

    private boolean isDepartureRepairMarkerOnDisk() {
        try (Path dir = departureCheckpointsDir()) {
            return LiveViewCheckpointRepairMarker.exists(configuration.getFilesFacade(), dir);
        }
    }

    private boolean isDepartureTimelineOnDisk() {
        try (Path dir = departureCheckpointsDir(); Path timelinePath = new Path()) {
            LiveViewCheckpointLayout.timelinePath(timelinePath, dir);
            return configuration.getFilesFacade().exists(timelinePath.$());
        }
    }

    // Leaves the view's in-memory tier holding the text y under two keys: an upsert replays away
    // the lead-only text x, so the view's symbol cache keeps the id it interned for x, and y takes
    // the id after it while the view's table commits y at the id before it. The view holds eleven
    // rows: k0 to k8 with val 1, k0 with val 3, and y with val 4.
    private void replayLeadTextAway() throws Exception {
        execute("CREATE TABLE base (sym SYMBOL, val INT, ts TIMESTAMP, g SYMBOL) TIMESTAMP(ts) PARTITION BY HOUR WAL");
        execute("CREATE LIVE VIEW lv FLUSH EVERY 1s IN MEMORY 30m START FROM NOW AS " +
                "SELECT sym, val, ts, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1_000_000 PRECEDING AND CURRENT ROW) AS rn FROM base");
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            // Nine texts, flushed to the view's table.
            execute("""
                    INSERT INTO base (sym, val, ts) VALUES
                        ('k0', 1, '2026-01-01T00:00:01.000000Z'), ('k1', 1, '2026-01-01T00:00:02.000000Z'),
                        ('k2', 1, '2026-01-01T00:00:03.000000Z'), ('k3', 1, '2026-01-01T00:00:04.000000Z'),
                        ('k4', 1, '2026-01-01T00:00:05.000000Z'), ('k5', 1, '2026-01-01T00:00:06.000000Z'),
                        ('k6', 1, '2026-01-01T00:00:07.000000Z'), ('k7', 1, '2026-01-01T00:00:08.000000Z'),
                        ('k8', 1, '2026-01-01T00:00:09.000000Z')
                    """);
            drainWalQueue();
            drainJob(job);
            drainWalQueue();

            // Within FLUSH EVERY (clock still 0): an un-flushed lead with the new text x.
            execute("INSERT INTO base (sym, val, ts) VALUES ('x', 2, '2026-01-01T00:00:10.000000Z')");
            drainWalQueue();
            drainJob(job);

            // Enable dedup and upsert the x row away with a flushed text: the replay commits
            // no x, while the symbol cache keeps the id it gave x.
            execute("ALTER TABLE base DEDUP ENABLE UPSERT KEYS(ts)");
            drainWalQueue();
            setCurrentMicros(2_000_000L);
            execute("INSERT INTO base (sym, val, ts) VALUES ('k0', 3, '2026-01-01T00:00:10.000000Z')");
            drainWalQueue();
            drainJob(job);
            drainWalQueue();

            // The new text y: the in-memory tier serves its row.
            setCurrentMicros(4_000_000L);
            execute("INSERT INTO base (sym, val, ts) VALUES ('y', 4, '2026-01-01T00:00:11.000000Z')");
            drainWalQueue();
            drainJob(job);
            drainWalQueue();
        }
    }

    // What departTheNewestDayInTwoCorrections runs between its two corrections, with the refresh job.
    @FunctionalInterface
    private interface BetweenTheDepartures {
        void run(LiveViewRefreshJob job) throws Exception;
    }

    /**
     * The base, the view and the commits of {@link #departTheNewestDayInTwoCorrections}, and the
     * window values the view must hold: the defaults are the anchored frontier trigger.
     */
    private static final class NewestDay {
        BetweenTheDepartures betweenTheDepartures;
        String createTable = "CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, sym)";
        // The x both corrections upsert, which the filter rejects; null upserts each row's negation.
        String departedX;
        // The line the resume's derivation must log; null asserts none.
        String expectedLog;
        // The base rows the derivation folds above the root at 23:57 it restores.
        long foldRows = 1;
        // The hours either side of the anchor boundary, up to their minutes: the key's rows sit at
        // minutes 57 to 59 of the first and 1 to 3 of the second.
        String hourAfter = "2026-01-02T00";
        String hourBefore = "2026-01-01T23";
        String inMemoryClause = "";
        boolean isChainDeclined;
        // Over the day the base loses below the trigger: see commitTheDayTheBaseLoses.
        boolean isDayBelowLost;
        // Rows cadence 1M, with the clock past the duration cadence before each commit.
        boolean isDefaultCadence;
        boolean isFirstCorrectionHeadMiss = true;
        // The clear of the marker the second correction's truncate at the frontier wrote fails.
        boolean isMarkerClearRefused;
        boolean isNanos;
        boolean isRestartBeforeTheLateRow;
        // At the default cadence, 23:58 lands in a commit of its own a minute after 23:57, which
        // seals no root.
        boolean isSparse;
        String key = "'a'";
        // The roots and rows below the trigger's, and their count.
        String ladderBelow = "";
        String printedKey = "a";
        String recomputeSql = ANCHORED_DAILY_SUM_RECOMPUTE;
        long refreshFaults;
        int rowsBelow;
        String rowsBelowText = "";
        String selectTail = ANCHORED_DAILY_SUM;
        // s of the rows at 23:57, 23:58, 23:59 and 00:03.
        String[] s = {"1.5", "4.0", "5.0", "3.0"};

        String after(int minute) {
            return hourAfter + ":0" + minute + ":00.000000Z";
        }

        String before(int minute) {
            return hourBefore + ":" + minute + ":00.000000Z";
        }

        String departed(String negation) {
            return departedX != null ? departedX : negation;
        }

        void loseTheDayBelow() {
            isDayBelowLost = true;
            ladderBelow = "2025-12-31T12:00:00.000000Z -> 1\n";
            rowsBelow = 1;
            rowsBelowText = "2025-12-31T12:00:00.000000Z\ta\t0.5\t0.5\n";
            recomputeSql = null;
        }

        String printed(String ts) {
            return isNanos ? inNanos(ts) : ts;
        }

        // A line of the ladder: the root at ts, at its position counted over the rows below the trigger's too.
        String root(String ts, int position) {
            return printed(ts) + " -> " + (rowsBelow + position) + "\n";
        }

        String row(String ts, String x) {
            return "('" + ts + "', " + key + ", " + x + ")";
        }

        // The view's rows below the trigger's, then the first count of its rows at 23:57, 23:58, 23:59 and 00:03.
        String rows(int count) {
            final String[] ts = {before(57), before(58), before(59), after(3)};
            final String[] x = {"1.5", "2.5", "1.0", "3.0"};
            final StringSink sink = new StringSink();
            sink.put("ts\tsym\tx\ts\n").put(rowsBelowText);
            for (int i = 0; i < count; i++) {
                sink.put(printed(ts[i])).put('\t').put(printedKey).put('\t').put(x[i]).put('\t').put(s[i]).put('\n');
            }
            return sink.toString();
        }

        // ts in the view's own unit.
        long viewTs(String ts) {
            return isNanos ? ts(ts) * 1_000 : ts(ts);
        }
    }

    /**
     * Fails the {@code nthOpen}-th open of a view's {@code _timeline} once armed, with the errno of
     * a file that is gone: a failure no retry gets past.
     */
    private static class TimelineOpenFault extends TestFilesFacadeImpl {
        private final AtomicReference<String> armedDirName = new AtomicReference<>();
        private final AtomicBoolean hasFired = new AtomicBoolean();
        private final AtomicBoolean isErrnoPending = new AtomicBoolean();
        private final AtomicInteger opensToFail = new AtomicInteger();

        @Override
        public int errno() {
            return isErrnoPending.compareAndSet(true, false) ? CairoException.ERRNO_FILE_DOES_NOT_EXIST : super.errno();
        }

        @Override
        public long openRW(LPSZ name, int opts) {
            final String dirName = armedDirName.get();
            if (dirName != null
                    && Utf8s.containsAscii(name, Files.SEPARATOR + dirName + Files.SEPARATOR)
                    && Utf8s.endsWithAscii(name, Files.SEPARATOR + LiveViewCheckpointLayout.TIMELINE_FILE_NAME)
                    && opensToFail.decrementAndGet() == 0) {
                armedDirName.set(null);
                hasFired.set(true);
                isErrnoPending.set(true);
                return -1;
            }
            return super.openRW(name, opts);
        }

        void arm(LiveViewInstance instance, int nthOpen) {
            opensToFail.set(nthOpen);
            armedDirName.set(instance.getLiveViewToken().getDirName());
        }

        boolean hasFired() {
            return hasFired.get();
        }
    }

    // What assertRowAtTheLargestTimestampLeavingTheFilterRestores commits after the departure.
    private enum AfterLargestTimestampDeparture {
        // Three failed publications of cycles without rows, which pause the seal, a fourth past
        // the pause, which retires the timeline, then cycles without rows past the seal cooldown,
        // then a kept row at the departed timestamp.
        FAILED_PUBLICATIONS,
        // One cycle without rows past the duration cadence.
        CYCLE_WITHOUT_ROWS,
        // Nothing: the restarts follow the departure.
        NOTHING
    }
}
