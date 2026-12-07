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
import io.questdb.cairo.lv.LiveViewCheckpointLayout;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.lv.LiveViewState;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.griffin.SqlException;
import io.questdb.std.Files;
import io.questdb.std.Misc;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicBoolean;

import static io.questdb.cairo.lv.LiveViewRefreshStats.SEGMENT_CLASSIFY_WALKED_ROWS;
import static io.questdb.cairo.lv.LiveViewRefreshStats.SEGMENT_REPAIR_COUNT;

/**
 * Base row removals - DROP / DETACH PARTITION, TRUNCATE and TTL eviction - that a live view's
 * refresh meets while it lags WAL apply. Each test applies an out-of-order commit (the trigger)
 * and the commits after it before a single refresh, so the refresh replays the trigger against a
 * base that already holds every later commit, and commits its repair at that snapshot.
 * <p>
 * A removal is transparent to a live view: the rows the view emitted for the removed base rows
 * keep their emitted values (LiveViewSmokeTest#testDropPartitionOnBaseIsTransparentToLiveView and
 * its siblings). The repair keeps that contract when it lags. Every view row below the lower of
 * the lowest row the repair re-derives and the trigger's own timestamp keeps its emitted value;
 * the rows from there up equal the view's query recomputed over the repaired base from START FROM.
 * The trigger's timestamp is that of its lowest row at or above START FROM: the view reads no row
 * below its boundary, so a trigger row there changes no view row, and a trigger with no row at or
 * above it is no trigger at all. A DATA commit applied ahead of the trigger does not lower that
 * floor, whichever order it and the removal came in, and whether or not the refresh walked past
 * the removal before the trigger. A row such a commit carries into a removed day, below START
 * FROM or outside the view's filter has no view row to replace, and a replace commit over a
 * removed day deletes no base row, so a floor taken from either would only reach rows the removal
 * froze.
 * <p>
 * The rows the view emitted include an un-flushed lead that readers have seen: a repair keeps it
 * as it keeps the rows on disk. A restart loses such a lead, and the view keeps only what it
 * serves again before the trigger.
 * <p>
 * The same holds when the removed partition shares the view's open anchor segment with partitions
 * that survive it: an hourly TTL base under a daily anchor, or a daily one under an anchor offset
 * from midnight. Those tests evict hour 0 behind a view that holds its rows, then lag over an
 * out-of-order row in hour 1 (the trigger), a late row into the evicted hour, which the apply
 * evicts again, and an in-order row.
 */
public class LiveViewApplyAheadRemovalTest extends AbstractLiveViewTest {

    private static final String ANCHOR_VIEW = "SELECT ts, x, sum(x) OVER w AS rn FROM base " +
            "WINDOW w AS (PARTITION BY g ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d', ts))";
    private static final String BASE_DAY2 = """
            ts\tx
            2026-01-02T00:00:01.000000Z\t11
            2026-01-02T00:00:02.000000Z\t12
            2026-01-02T00:00:03.000000Z\t13
            """;
    // BASE_DAY2 without the trigger: day 2 at 01/03.
    private static final String BASE_DAY2_WITHOUT_TRIGGER = """
            ts\tx
            2026-01-02T00:00:01.000000Z\t11
            2026-01-02T00:00:03.000000Z\t13
            """;
    private static final String BASE_DDL = "CREATE TABLE base (ts TIMESTAMP, x LONG, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL";
    private static final String COUNT_VIEW = "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts " +
            "ROWS BETWEEN 1_000_000 PRECEDING AND CURRENT ROW) AS rn FROM base";
    // A daily sum per key, so the open anchor segment spans every hour partition of its day. The
    // view keeps its indexed key, so a repair's walk places each row of the change set.
    private static final String DAILY_ANCHOR_VIEW = "SELECT ts, g, x, sum(x) OVER w AS rn FROM base " +
            "WINDOW w AS (PARTITION BY g ORDER BY ts ANCHOR DAILY '00:00')";
    // An in-order row above every row of EMITTED_ROWS.
    private static final String DAY2_IN_ORDER_INSERT = "INSERT INTO base (ts, x) VALUES ('2026-01-02T00:00:04.000000Z', 14)";
    // The base rows insertThreeAndFailTheThirdRead adds.
    private static final String DAY2_IN_ORDER_ROWS = """
            2026-01-02T00:00:04.000000Z\t14
            2026-01-02T00:00:05.000000Z\t15
            2026-01-02T00:00:06.000000Z\t16
            """;
    // A day-4 row whose apply evicts day 1 of a TTL_BASE_DDL base, once the clock passes day 4.
    private static final String DAY4_ROW_EVICTING_DAY1_INSERT = "INSERT INTO base (ts, x) VALUES ('2026-01-04T00:00:01.000000Z', 41)";
    private static final String DEDUP_ENABLE = "ALTER TABLE base DEDUP ENABLE UPSERT KEYS(ts)";
    private static final String DROP_DAY1 = "ALTER TABLE base DROP PARTITION LIST '2026-01-01'";
    // COUNT_VIEW after a removal of day 1 behind a lead that a restart lost: the view keeps the
    // day-1 row it flushed and re-derives day 2 from the base.
    private static final String DURABLE_ROW_REDERIVED_DAY2 = """
            ts\tx\trn
            2026-01-01T00:00:00.000000Z\t7\t1
            2026-01-02T00:00:01.000000Z\t11\t1
            2026-01-02T00:00:02.000000Z\t12\t2
            2026-01-02T00:00:03.000000Z\t13\t3
            """;
    // COUNT_VIEW over EMITTED_ROWS.
    private static final String EMITTED_COUNT = """
            ts\tx\trn
            2026-01-01T00:00:01.000000Z\t1\t1
            2026-01-01T00:00:03.000000Z\t3\t2
            2026-01-01T00:00:05.000000Z\t5\t3
            2026-01-02T00:00:01.000000Z\t11\t4
            2026-01-02T00:00:03.000000Z\t13\t5
            """;
    // The rows the view emits before it lags: day 1 at 01/03/05, day 2 at 01/03.
    private static final String EMITTED_ROWS = """
            INSERT INTO base (ts, x) VALUES
            ('2026-01-01T00:00:01.000000Z', 1),
            ('2026-01-01T00:00:03.000000Z', 3),
            ('2026-01-01T00:00:05.000000Z', 5),
            ('2026-01-02T00:00:01.000000Z', 11),
            ('2026-01-02T00:00:03.000000Z', 13)""";
    // A row in day 1 that a view with WHERE x < 100 filters out.
    private static final String FILTERED_DAY1_INSERT = "INSERT INTO base (ts, x) VALUES ('2026-01-01T00:00:02.000000Z', 100)";
    // COUNT_VIEW after the repair: the day-1 rows keep their emitted values, and day 2 is
    // re-derived from the base, which no longer holds day 1.
    private static final String FROZEN_DAY1_REDERIVED_DAY2 = """
            ts\tx\trn
            2026-01-01T00:00:01.000000Z\t1\t1
            2026-01-01T00:00:03.000000Z\t3\t2
            2026-01-01T00:00:05.000000Z\t5\t3
            2026-01-02T00:00:01.000000Z\t11\t1
            2026-01-02T00:00:02.000000Z\t12\t2
            2026-01-02T00:00:03.000000Z\t13\t3
            """;
    // The rows of hour 0, hour 1 and hour 2 the view emits over HOUR_TTL_BASE_DDL before it lags.
    private static final String HOUR0_INSERT = """
            INSERT INTO base (ts, x, g) VALUES
            ('2026-01-01T00:10:00.000000Z', 1, 'a'),
            ('2026-01-01T00:20:00.000000Z', 2, 'a'),
            ('2026-01-01T00:30:00.000000Z', 3, 'a')""";
    private static final String HOUR1_INSERT = """
            INSERT INTO base (ts, x, g) VALUES
            ('2026-01-01T01:10:00.000000Z', 10, 'a'),
            ('2026-01-01T01:20:00.000000Z', 20, 'a')""";
    // An out-of-order row in hour 1, below the view's frontier at 02:10: the repair's trigger.
    private static final String HOUR1_TRIGGER = "INSERT INTO base (ts, x, g) VALUES ('2026-01-01T01:15:00.000000Z', 15, 'a')";
    private static final String HOUR2_INSERT = "INSERT INTO base (ts, x, g) VALUES ('2026-01-01T02:10:00.000000Z', 100, 'a')";
    // The in-order row of the lagging pass.
    private static final String HOUR2_IN_ORDER_INSERT = "INSERT INTO base (ts, x, g) VALUES ('2026-01-01T02:30:00.000000Z', 1000, 'a')";
    // The base after the lagging pass: hour 0 is gone, the late row with it.
    private static final String HOUR_TTL_BASE_AFTER = """
            ts\tx
            2026-01-01T01:10:00.000000Z\t10
            2026-01-01T01:15:00.000000Z\t15
            2026-01-01T01:20:00.000000Z\t20
            2026-01-01T02:10:00.000000Z\t100
            2026-01-01T02:30:00.000000Z\t1000
            """;
    // TTL measures retention against the lower of the newest row and the wall clock, which these
    // tests move with the data, so the apply of the 02:10 row evicts hour 0 and keeps hour 1.
    private static final String HOUR_TTL_BASE_DDL = "CREATE TABLE base (ts TIMESTAMP, x LONG, g SYMBOL INDEX) TIMESTAMP(ts) PARTITION BY HOUR TTL 1 HOUR WAL";
    // DAILY_ANCHOR_VIEW over the rows of hours 0 to 2.
    private static final String HOUR_TTL_EMITTED = """
            ts\tx\trn
            2026-01-01T00:10:00.000000Z\t1\t1.0
            2026-01-01T00:20:00.000000Z\t2\t3.0
            2026-01-01T00:30:00.000000Z\t3\t6.0
            2026-01-01T01:10:00.000000Z\t10\t16.0
            2026-01-01T01:20:00.000000Z\t20\t36.0
            2026-01-01T02:10:00.000000Z\t100\t136.0
            """;
    // DAILY_ANCHOR_VIEW START FROM 00:12 over the rows of hours 0 to 2.
    private static final String HOUR_TTL_EMITTED_FROM_0012 = """
            ts\tx\trn
            2026-01-01T00:20:00.000000Z\t2\t2.0
            2026-01-01T00:30:00.000000Z\t3\t5.0
            2026-01-01T01:10:00.000000Z\t10\t15.0
            2026-01-01T01:20:00.000000Z\t20\t35.0
            2026-01-01T02:10:00.000000Z\t100\t135.0
            """;
    // DAILY_ANCHOR_VIEW after the lagging pass. The rows below the lower of the trigger (01:15) and
    // the lowest row the repair re-derives (01:10) keep their emitted values, and the daily sum is
    // recomputed from 01:10 over the base, which no longer holds hour 0.
    private static final String HOUR_TTL_KEPT = """
            ts\tx\trn
            2026-01-01T00:10:00.000000Z\t1\t1.0
            2026-01-01T00:20:00.000000Z\t2\t3.0
            2026-01-01T00:30:00.000000Z\t3\t6.0
            2026-01-01T01:10:00.000000Z\t10\t10.0
            2026-01-01T01:15:00.000000Z\t15\t25.0
            2026-01-01T01:20:00.000000Z\t20\t45.0
            2026-01-01T02:10:00.000000Z\t100\t145.0
            2026-01-01T02:30:00.000000Z\t1000\t1145.0
            """;
    private static final String LATE_DAY1_INSERT = "INSERT INTO base (ts, x) VALUES ('2026-01-01T00:00:02.000000Z', 2)";
    // A late row into the evicted hour 0, between the rows the eviction froze.
    private static final String LATE_HOUR0_INSERT = "INSERT INTO base (ts, x, g) VALUES ('2026-01-01T00:15:00.000000Z', 5, 'a')";
    // RANGE_VIEW over EMITTED_ROWS.
    private static final String RANGE_EMITTED = """
            ts\tx\trn
            2026-01-01T00:00:01.000000Z\t1\t1.0
            2026-01-01T00:00:03.000000Z\t3\t3.0
            2026-01-01T00:00:05.000000Z\t5\t5.0
            2026-01-02T00:00:01.000000Z\t11\t11.0
            2026-01-02T00:00:03.000000Z\t13\t13.0
            """;
    // RANGE_VIEW after the repair: the day-1 rows keep their emitted values, and day 2 is
    // re-derived from the base, which no longer holds day 1.
    private static final String RANGE_FROZEN_DAY1_REDERIVED_DAY2 = """
            ts\tx\trn
            2026-01-01T00:00:01.000000Z\t1\t1.0
            2026-01-01T00:00:03.000000Z\t3\t3.0
            2026-01-01T00:00:05.000000Z\t5\t5.0
            2026-01-02T00:00:01.000000Z\t11\t11.0
            2026-01-02T00:00:02.000000Z\t12\t23.0
            2026-01-02T00:00:03.000000Z\t13\t25.0
            """;
    private static final String RANGE_VIEW = "SELECT ts, x, sum(x) OVER (PARTITION BY g ORDER BY ts " +
            "RANGE BETWEEN '1' SECOND PRECEDING AND CURRENT ROW) AS rn FROM base";
    // COUNT_VIEW over the 00:00 row and EMITTED_ROWS, as a lead or flushed.
    // COUNT_VIEW over the 2025-12-31 row serveLeadAboveADay0Row stores and EMITTED_ROWS.
    private static final String SERVED_ABOVE_DAY0 = """
            ts\tx\trn
            2025-12-31T00:00:00.000000Z\t7\t1
            2026-01-01T00:00:01.000000Z\t1\t2
            2026-01-01T00:00:03.000000Z\t3\t3
            2026-01-01T00:00:05.000000Z\t5\t4
            2026-01-02T00:00:01.000000Z\t11\t5
            2026-01-02T00:00:03.000000Z\t13\t6
            """;
    private static final String SERVED_COUNT = """
            ts\tx\trn
            2026-01-01T00:00:00.000000Z\t7\t1
            2026-01-01T00:00:01.000000Z\t1\t2
            2026-01-01T00:00:03.000000Z\t3\t3
            2026-01-01T00:00:05.000000Z\t5\t4
            2026-01-02T00:00:01.000000Z\t11\t5
            2026-01-02T00:00:03.000000Z\t13\t6
            """;
    // COUNT_VIEW after a removal of day 1 around the trigger: the day-1 rows keep the values the
    // view served, and day 2 is re-derived from the base, which no longer holds day 1.
    private static final String SERVED_DAY1_REDERIVED_DAY2 = """
            ts\tx\trn
            2026-01-01T00:00:00.000000Z\t7\t1
            2026-01-01T00:00:01.000000Z\t1\t2
            2026-01-01T00:00:03.000000Z\t3\t3
            2026-01-01T00:00:05.000000Z\t5\t4
            2026-01-02T00:00:01.000000Z\t11\t1
            2026-01-02T00:00:02.000000Z\t12\t2
            2026-01-02T00:00:03.000000Z\t13\t3
            """;
    // A trigger holding a row at 00:05, below START FROM 00:12, and one at 00:25, under the first
    // root, both in the evicted hour 0.
    private static final String STRADDLING_TRIGGER = """
            INSERT INTO base (ts, x, g) VALUES
            ('2026-01-01T00:05:00.000000Z', 5, 'a'),
            ('2026-01-01T00:25:00.000000Z', 15, 'a')""";
    // DAILY_ANCHOR_VIEW from START FROM 00:12 after STRADDLING_TRIGGER: the row at 00:20 sits below
    // the trigger's lowest view row and keeps its emitted value, the base no longer holds 00:30, and
    // the rest is the running daily sum over hours 1 and 2.
    private static final String STRADDLING_TRIGGER_LV = """
            ts\tx\trn
            2026-01-01T00:20:00.000000Z\t2\t2.0
            2026-01-01T01:10:00.000000Z\t10\t10.0
            2026-01-01T01:20:00.000000Z\t20\t30.0
            2026-01-01T02:10:00.000000Z\t100\t130.0
            2026-01-01T02:20:00.000000Z\t200\t330.0
            2026-01-01T02:30:00.000000Z\t1000\t1330.0
            """;
    // A trigger whose only row sits below START FROM 00:12.
    private static final String SUB_START_FROM_TRIGGER = "INSERT INTO base (ts, x, g) VALUES ('2026-01-01T00:05:00.000000Z', 5, 'a')";
    // DAILY_ANCHOR_VIEW from START FROM 00:12 after SUB_START_FROM_TRIGGER: the view never reads the
    // trigger, keeps every row it emitted, and the in-order row at 02:30 continues its running sum.
    private static final String SUB_START_FROM_TRIGGER_LV = """
            ts\tx\trn
            2026-01-01T00:20:00.000000Z\t2\t2.0
            2026-01-01T00:30:00.000000Z\t3\t5.0
            2026-01-01T01:10:00.000000Z\t10\t15.0
            2026-01-01T01:20:00.000000Z\t20\t35.0
            2026-01-01T02:10:00.000000Z\t100\t135.0
            2026-01-01T02:20:00.000000Z\t200\t335.0
            2026-01-01T02:30:00.000000Z\t1000\t1335.0
            """;
    // An out-of-order row below the view's frontier (day-2 00:00:03): the repair's trigger.
    private static final String TRIGGER = "INSERT INTO base (ts, x) VALUES ('2026-01-02T00:00:02.000000Z', 12)";
    private static final String TTL_BASE_DDL = "CREATE TABLE base (ts TIMESTAMP, x LONG, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY TTL 2 DAYS WAL";
    // The schema change cases. The base carries a column z no view reads; the shadow takes every
    // insert and no removal, so the view's query over it gives the values incremental refresh
    // keeps after a removal.
    private static final String SCHEMA_CHANGE_BASE_DDL = "CREATE TABLE %s (ts TIMESTAMP, sym SYMBOL, x LONG, z INT) TIMESTAMP(ts) PARTITION BY DAY WAL";
    // Three rows on 2026-01-01, nine on 2026-01-02.
    private static final String SCHEMA_CHANGE_ROWS = """
            ('2026-01-01T00:00:10.000000Z', 'a', 1),
            ('2026-01-01T00:00:20.000000Z', 'b', 2),
            ('2026-01-01T00:00:30.000000Z', 'a', 3),
            ('2026-01-02T00:00:10.000000Z', 'b', 4),
            ('2026-01-02T00:00:20.000000Z', 'a', 5),
            ('2026-01-02T00:00:30.000000Z', 'b', 6),
            ('2026-01-02T00:00:40.000000Z', 'a', 7),
            ('2026-01-02T00:00:50.000000Z', 'b', 8),
            ('2026-01-02T00:01:00.000000Z', 'a', 9),
            ('2026-01-02T00:01:10.000000Z', 'b', 10),
            ('2026-01-02T00:01:20.000000Z', 'a', 11),
            ('2026-01-02T00:01:30.000000Z', 'b', 12)""";
    private static final String SCHEMA_CHANGE_SELECT = "SELECT ts, sym, x, sum(x) OVER (PARTITION BY sym ORDER BY ts "
            + "ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS v FROM ";
    private final LogCapture capture = new LogCapture();

    @After
    public void stopCapture() {
        capture.stop();
    }

    @Before
    public void pinClockBelowTestData() {
        // START FROM NOW resolves the clock at CREATE, so it must sit below the data.
        setCurrentMicros(0L);
    }

    @Test
    public void testCommitsWhollyBelowStartFromAheadOfTheFirstViewRowRepairNothing() throws Exception {
        // Neither commit below START FROM is late, as the view holds no row yet: the in-order one
        // counts below the lower bound, and the one out of order within itself as an O3 rejection.
        assertMemoryLeak(() -> {
            createBaseAndView(BASE_DDL, "'2026-01-01T00:00:02.000000Z'", COUNT_VIEW);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO base (ts, x) VALUES ('2026-01-01T00:00:00.000000Z', 7)");
                execute("""
                        INSERT INTO base (ts, x) VALUES
                        ('2026-01-01T00:00:01.000000Z', 1),
                        ('2026-01-01T00:00:00.500000Z', 6)""");
                execute("""
                        INSERT INTO base (ts, x) VALUES
                        ('2026-01-01T00:00:03.000000Z', 3),
                        ('2026-01-01T00:00:05.000000Z', 5)""");
                refreshAll(job);
            }
            assertLv("""
                    ts\tx\trn
                    2026-01-01T00:00:03.000000Z\t3\t1
                    2026-01-01T00:00:05.000000Z\t5\t2
                    """);
            assertQuery("SELECT o3_rejected_count, below_lower_bound_count FROM live_views() WHERE view_name = 'lv'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("o3_rejected_count\tbelow_lower_bound_count\n2\t1\n");
            assertViewActive();
        });
    }

    @Test
    public void testDedupFlipBehindALeadFlushesItBeforeADroppedDay() throws Exception {
        // The coupled path re-derives the view from the applied base, which no longer holds day 1,
        // so the view flushes the lead first, and every row keeps the value the view served.
        assertDedupFlipBehindALead(
                BASE_DDL,
                job -> {
                    execute(DROP_DAY1);
                    execute(DEDUP_ENABLE);
                },
                SERVED_COUNT,
                BASE_DAY2_WITHOUT_TRIGGER,
                SERVED_COUNT,
                null
        );
    }

    @Test
    public void testDedupFlipBehindALeadFlushesItBeforeADroppedDayAndALateCommit() throws Exception {
        // The flushed lead keeps day 1 as served, and the late row re-derives day 2 from the base.
        assertDedupFlipBehindALead(
                BASE_DDL,
                job -> {
                    execute(DROP_DAY1);
                    execute(TRIGGER);
                    execute(DEDUP_ENABLE);
                },
                SERVED_COUNT,
                BASE_DAY2,
                SERVED_DAY1_REDERIVED_DAY2,
                "2026-01-02T00:00:01.000000Z"
        );
    }

    @Test
    public void testDedupFlipBehindALeadFlushesItBeforeAnEvictedDay() throws Exception {
        // The day-4 row evicts day 1 under TTL. The flushed lead keeps day 1 as served, and the
        // day-4 row continues the count.
        assertDedupFlipBehindALead(
                TTL_BASE_DDL,
                job -> {
                    insertRowEvictingDay1();
                    execute(DEDUP_ENABLE);
                },
                SERVED_COUNT,
                """
                        ts\tx
                        2026-01-02T00:00:01.000000Z\t11
                        2026-01-02T00:00:03.000000Z\t13
                        2026-01-04T00:00:01.000000Z\t41
                        """,
                SERVED_COUNT + "2026-01-04T00:00:01.000000Z\t41\t7\n",
                null
        );
    }

    @Test
    public void testDedupFlipAfterARestoreDiscardedALeadKeepsItsRowsOverADroppedDay() throws Exception {
        assertDedupFlipAfterARestoreDiscardedALeadKeepsItsRows(64);
    }

    @Test
    public void testDedupFlipAfterARestoreDiscardedALeadKeepsItsRowsOverTurnsOfOneCommit() throws Exception {
        // The drain that derives the discarded lead again takes one of its two commits a turn, and
        // the coupled refresh stores what it derived before it stops for the turn.
        assertDedupFlipAfterARestoreDiscardedALeadKeepsItsRows(1);
    }

    @Test
    public void testDedupFlipBehindALeadOverADroppedDayRetriesAFlushThatFailed() throws Exception {
        // The refresh on the coupled path waits for FLUSH EVERY, then stores the lead, which holds
        // rows of the day the base dropped, and the open of the view's WAL writer for that flush
        // fails. The lead stays published, and the retry stores it, faults on DEDUP ENABLE, as in
        // assertDedupFlipBehindALead, and the view ends as when the flush does not fail.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault("ts", "x", "g");
        assertMemoryLeak(fault.facade(), () -> {
            createBaseAndView(BASE_DDL, "10m", "NOW", COUNT_VIEW);
            setCurrentMicros(ts("2026-01-05T00:00:00.000000Z"));
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                serveEmittedRows(job, true);
                execute(DROP_DAY1);
                execute(TRIGGER);
                execute(DEDUP_ENABLE);
                refreshAll(job);
                assertLv(SERVED_COUNT);
                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertEquals(5, instance.getLeadRowCount());
                engine.clearWalWriterPool();
                fault.armViewWalOpen(instance.getLiveViewToken().getDirName());
                setCurrentMicros(ts("2026-01-05T00:11:00.000000Z"));
                drainJob(job);
                Assert.assertTrue(fault.hasViewWalOpenFired());
                Assert.assertEquals(1, instance.getRefreshFaultCount());
                Assert.assertEquals(5, instance.getLeadRowCount());
                assertLv(SERVED_COUNT);
                refreshAll(job);
            }
            assertBase(BASE_DAY2);
            assertLv(SERVED_DAY1_REDERIVED_DAY2);
            assertSqlCursors(
                    "SELECT * FROM (" + COUNT_VIEW + ") WHERE ts >= '2026-01-02T00:00:01.000000Z'",
                    "lv WHERE ts >= '2026-01-02T00:00:01.000000Z'"
            );
            assertViewActiveAfterFaults(2);
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testDedupFlipBehindALeadRederivesItFromTheDeduplicatedBase() throws Exception {
        // The lead drains a row at its own frontier before the base applies DEDUP ENABLE, and the
        // apply then replaces the row it duplicates. Nothing removed a row the lead served, and a
        // structural change removes none, so the view discards the lead and re-derives it from
        // the applied base, which holds one row at 00:00:03 of day 2.
        assertDedupFlipBehindALead(
                BASE_DDL,
                job -> {
                    execute(DEDUP_ENABLE);
                    execute("INSERT INTO base (ts, x) VALUES ('2026-01-02T00:00:03.000000Z', 133)");
                    drainJob(job);
                    Assert.assertEquals(6, engine.getLiveViewRegistry().getViewInstance("lv").getLeadRowCount());
                },
                SERVED_COUNT + "2026-01-02T00:00:03.000000Z\t133\t7\n",
                """
                        ts\tx
                        2026-01-01T00:00:00.000000Z\t7
                        2026-01-01T00:00:01.000000Z\t1
                        2026-01-01T00:00:03.000000Z\t3
                        2026-01-01T00:00:05.000000Z\t5
                        2026-01-02T00:00:01.000000Z\t11
                        2026-01-02T00:00:03.000000Z\t133
                        """,
                """
                        ts\tx\trn
                        2026-01-01T00:00:00.000000Z\t7\t1
                        2026-01-01T00:00:01.000000Z\t1\t2
                        2026-01-01T00:00:03.000000Z\t3\t3
                        2026-01-01T00:00:05.000000Z\t5\t4
                        2026-01-02T00:00:01.000000Z\t11\t5
                        2026-01-02T00:00:03.000000Z\t133\t6
                        """,
                "2026-01-01T00:00:00.000000Z"
        );
    }

    @Test
    public void testDedupFlipBehindALeadOverAnUnchangedBaseRederivesIt() throws Exception {
        // Nothing removed or replaced a row: the in-order row after the flip extends the view.
        assertDedupFlipBehindALead(
                BASE_DDL,
                job -> {
                    execute(DEDUP_ENABLE);
                    execute(DAY2_IN_ORDER_INSERT);
                },
                SERVED_COUNT,
                """
                        ts\tx
                        2026-01-01T00:00:00.000000Z\t7
                        2026-01-01T00:00:01.000000Z\t1
                        2026-01-01T00:00:03.000000Z\t3
                        2026-01-01T00:00:05.000000Z\t5
                        2026-01-02T00:00:01.000000Z\t11
                        2026-01-02T00:00:03.000000Z\t13
                        2026-01-02T00:00:04.000000Z\t14
                        """,
                SERVED_COUNT + "2026-01-02T00:00:04.000000Z\t14\t7\n",
                "2026-01-01T00:00:00.000000Z"
        );
    }

    @Test
    public void testDedupFlipBehindALeadOverAnUnchangedTtlBaseRederivesIt() throws Exception {
        // The recovery from the flip's metadata change asks whether the TTL took the lead's rows
        // after it freed the view's compiled plan. The TTL evicted nothing, so the lead goes and
        // the in-order row after the flip extends the view.
        assertDedupFlipBehindALead(
                TTL_BASE_DDL,
                job -> {
                    execute(DEDUP_ENABLE);
                    execute(DAY2_IN_ORDER_INSERT);
                },
                SERVED_COUNT,
                """
                        ts\tx
                        2026-01-01T00:00:00.000000Z\t7
                        2026-01-01T00:00:01.000000Z\t1
                        2026-01-01T00:00:03.000000Z\t3
                        2026-01-01T00:00:05.000000Z\t5
                        2026-01-02T00:00:01.000000Z\t11
                        2026-01-02T00:00:03.000000Z\t13
                        2026-01-02T00:00:04.000000Z\t14
                        """,
                SERVED_COUNT + "2026-01-02T00:00:04.000000Z\t14\t7\n",
                "2026-01-01T00:00:00.000000Z"
        );
    }

    @Test
    public void testDetachPartitionAheadOfTheTriggerKeepsServedRows() throws Exception {
        assertRemovalAroundTheTriggerKeepsServedRows(
                BASE_DDL,
                job -> {
                    execute(TRIGGER);
                    execute("ALTER TABLE base DETACH PARTITION LIST '2026-01-01'");
                },
                BASE_DAY2,
                SERVED_DAY1_REDERIVED_DAY2,
                DURABLE_ROW_REDERIVED_DAY2,
                "2026-01-02"
        );
    }

    @Test
    public void testDropPartitionAfterAFaultedFirstDrainFollowsTheBaseCount() throws Exception {
        assertDropPartitionAfterAFaultedFirstDrainFollowsTheBase(COUNT_VIEW, """
                ts\tx\trn
                2026-01-02T00:00:01.000000Z\t11\t1
                2026-01-02T00:00:02.000000Z\t12\t2
                2026-01-02T00:00:03.000000Z\t13\t3
                """);
    }

    @Test
    public void testDropPartitionAfterAFaultedFirstDrainFollowsTheBaseRange() throws Exception {
        assertDropPartitionAfterAFaultedFirstDrainFollowsTheBase(RANGE_VIEW, """
                ts\tx\trn
                2026-01-02T00:00:01.000000Z\t11\t11.0
                2026-01-02T00:00:02.000000Z\t12\t23.0
                2026-01-02T00:00:03.000000Z\t13\t25.0
                """);
    }

    @Test
    public void testDropPartitionAfterTheRebuildSettledTheLeadKeepsItsRows() throws Exception {
        assertRemovalAfterTheRebuildSettledTheLeadKeepsItsRows(
                BASE_DDL,
                DROP_DAY1,
                """
                        ts\tx
                        2025-12-31T00:00:00.000000Z\t7
                        2026-01-02T00:00:01.000000Z\t11
                        2026-01-02T00:00:03.000000Z\t13
                        """ + DAY2_IN_ORDER_ROWS,
                ""
        );
    }

    @Test
    public void testDropPartitionAheadOfTheTriggerKeepsServedRows() throws Exception {
        assertRemovalAroundTheTriggerKeepsServedRows(
                BASE_DDL,
                job -> {
                    execute(TRIGGER);
                    execute(DROP_DAY1);
                },
                BASE_DAY2,
                SERVED_DAY1_REDERIVED_DAY2,
                DURABLE_ROW_REDERIVED_DAY2,
                "2026-01-02"
        );
    }

    @Test
    public void testDropPartitionBehindAnUnflushedLeadKeepsItsRowsRange() throws Exception {
        assertDropPartitionBehindAnUnflushedLeadKeepsItsRows(
                RANGE_VIEW,
                """
                        ts\tx\trn
                        2026-01-01T00:00:00.000000Z\t7\t7.0
                        2026-01-01T00:00:01.000000Z\t1\t8.0
                        2026-01-01T00:00:03.000000Z\t3\t3.0
                        2026-01-01T00:00:05.000000Z\t5\t5.0
                        2026-01-02T00:00:01.000000Z\t11\t11.0
                        2026-01-02T00:00:03.000000Z\t13\t13.0
                        """,
                """
                        ts\tx\trn
                        2026-01-01T00:00:00.000000Z\t7\t7.0
                        2026-01-01T00:00:01.000000Z\t1\t8.0
                        2026-01-01T00:00:03.000000Z\t3\t3.0
                        2026-01-01T00:00:05.000000Z\t5\t5.0
                        2026-01-02T00:00:01.000000Z\t11\t11.0
                        2026-01-02T00:00:02.000000Z\t12\t23.0
                        2026-01-02T00:00:03.000000Z\t13\t25.0
                        """
        );
    }

    @Test
    public void testDropPartitionRefreshedThenFilteredLateInsertKeepsEmittedRows() throws Exception {
        // The refresh walks past the drop before the trigger, so the apply-ahead range holds
        // only the late row, which re-creates day 1 and fails the view's filter. A view whose
        // repair localizes (RANGE, or ROWS with a finite frame) takes another path that loses
        // these rows as well; this test covers the unlocalized repair.
        assertMemoryLeak(() -> {
            createBaseAndView(BASE_DDL, "NOW", COUNT_VIEW + " WHERE x < 100");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                emit(job, EMITTED_ROWS, EMITTED_COUNT);
                execute(DROP_DAY1);
                refreshAll(job);
                assertLv(EMITTED_COUNT);

                execute(TRIGGER);
                execute(FILTERED_DAY1_INSERT);
                refreshAll(job);
            }
            assertBase("""
                    ts\tx
                    2026-01-01T00:00:02.000000Z\t100
                    2026-01-02T00:00:01.000000Z\t11
                    2026-01-02T00:00:02.000000Z\t12
                    2026-01-02T00:00:03.000000Z\t13
                    """);
            assertLv(FROZEN_DAY1_REDERIVED_DAY2);
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testDropPartitionRefreshedThenReplaceCommitKeepsEmittedRows() throws Exception {
        // The refresh walks past the drop before the trigger, so the apply-ahead range holds
        // only the replace commit, whose range covers the dropped day and deletes no base row.
        assertMemoryLeak(() -> {
            createBaseAndView(BASE_DDL, "NOW", COUNT_VIEW);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                emit(job, EMITTED_ROWS, EMITTED_COUNT);
                execute(DROP_DAY1);
                refreshAll(job);
                assertLv(EMITTED_COUNT);

                execute(TRIGGER);
                pureDelete("2026-01-01T00:00:02.000000Z", "2026-01-02T00:00:00.500000Z");
                refreshAll(job);
            }
            assertBase(BASE_DAY2);
            assertLv(FROZEN_DAY1_REDERIVED_DAY2);
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testDropPartitionRefreshedThenStructuralChangeAheadKeepsEmittedRows() throws Exception {
        // A structural change ahead of the trigger that rewrites rows - a column type change -
        // leaves the apply-ahead range unclassified whatever the commits after it hold, so the
        // RANGE view's repair does not localize: it rebuilds from START FROM and keeps the rows
        // the drop froze. The column added before it changes no row and leaves the range as it
        // finds it. The restart recompiles the view against the changed columns first. Without it
        // the view's plan, compiled before they changed, would not match the base the repair pins,
        // and the refresh would recover through a full rebuild rather than this repair.
        assertMemoryLeak(() -> {
            createBaseAndView(BASE_DDL, "NOW", RANGE_VIEW + " WHERE x < 100");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                emit(job, EMITTED_ROWS, RANGE_EMITTED);
                execute(DROP_DAY1);
                refreshAll(job);
                assertLv(RANGE_EMITTED);

                execute(TRIGGER);
                execute("ALTER TABLE base ADD COLUMN y INT");
                execute("ALTER TABLE base ALTER COLUMN y TYPE LONG");
                execute(FILTERED_DAY1_INSERT);
                drainWalQueue();
            }
            engine.getLiveViewRegistry().clear();
            engine.buildViewGraphs();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                refreshAll(job);
            }
            assertBase("""
                    ts\tx
                    2026-01-01T00:00:02.000000Z\t100
                    2026-01-02T00:00:01.000000Z\t11
                    2026-01-02T00:00:02.000000Z\t12
                    2026-01-02T00:00:03.000000Z\t13
                    """);
            assertLv(RANGE_FROZEN_DAY1_REDERIVED_DAY2);
            assertQuery("SELECT checkpoint_repair_last_disposition, checkpoint_repair_last_denial FROM live_views() WHERE view_name = 'lv'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            checkpoint_repair_last_disposition\tcheckpoint_repair_last_denial
                            boundary rebuild\tunclassified apply ahead
                            """);
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testDropThenLateRowThenColumnAddedAheadResumesOverTheDroppedDay() throws Exception {
        // A column added to the base behind the late row changes no row, so the repair resumes
        // from the root below the late row, as it does without the column. The root's state still
        // holds the dropped day, so every row after it keeps counting it, and the view equals its
        // SELECT over a table that kept the day.
        assertSchemaChangeBehindALateRowKeepsTheDroppedDay("ALTER TABLE base ADD COLUMN note INT", false);
    }

    @Test
    public void testDropThenLateRowThenColumnAddedAheadOfASeedingViewResumesOverTheDroppedDay() throws Exception {
        // The same over a view that is still seeding when the base drops the day: its sweep reads
        // the day off the snapshot it pinned, and the repair after the seed resumes from the root
        // the seed sealed.
        assertSchemaChangeBehindALateRowKeepsTheDroppedDay("ALTER TABLE base ADD COLUMN note INT", true);
    }

    @Test
    public void testDropThenLateRowThenColumnDroppedAheadResumesOverTheDroppedDay() throws Exception {
        // The view does not read z, so dropping it leaves the view valid and changes no row.
        assertSchemaChangeBehindALateRowKeepsTheDroppedDay("ALTER TABLE base DROP COLUMN z", false);
    }

    @Test
    public void testDropThenLateRowThenColumnRenamedAheadResumesOverTheDroppedDay() throws Exception {
        assertSchemaChangeBehindALateRowKeepsTheDroppedDay("ALTER TABLE base RENAME COLUMN z TO w", false);
    }

    @Test
    public void testDropThenLateRowThenColumnTypeChangedAheadRecomputesOverTheBase() throws Exception {
        // A column type change rewrites the values of every row, so the range ahead of the late
        // row stays unclassified and the repair rebuilds the view from START FROM over the base,
        // which no longer holds the dropped day. The view keeps that day's rows, and recomputes
        // every row above them from the rows the base holds, which the repair reports.
        assertSchemaChangeBehindALateRowRecomputesOverTheBase("ALTER TABLE base ALTER COLUMN z TYPE LONG", null);
        capture.assertNotLogged("live view could not read a base schema change");
    }

    @Test
    public void testDropThenLateRowThenUnreadableColumnAddAheadRecomputesOverTheBase() throws Exception {
        // A column added behind the late row whose record the repair cannot read off the base's
        // change log may be any schema change, so the repair takes the rebuild from START FROM, as
        // for a column type change.
        final MetadataChangeLogFault fault = new MetadataChangeLogFault();
        assertSchemaChangeBehindALateRowRecomputesOverTheBase("ALTER TABLE base ADD COLUMN note INT", fault);
        Assert.assertTrue(fault.getFailedOpens() > 0);
        capture.assertLogged("live view could not read a base schema change, an out-of-order repair rebuilds from the view's boundary [table=base");
    }

    @Test
    public void testDropPartitionThenFilteredLateInsertKeepsEmittedRows() throws Exception {
        // The late row re-creates the dropped day after the drop, but the view's filter
        // rejects it, so the lowest row the repair re-derives is on day 2.
        assertMemoryLeak(() -> {
            createBaseAndView(BASE_DDL, "NOW", COUNT_VIEW + " WHERE x < 100");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                emit(job, EMITTED_ROWS, EMITTED_COUNT);
                execute(TRIGGER);
                execute(DROP_DAY1);
                execute(FILTERED_DAY1_INSERT);
                refreshAll(job);
            }
            assertBase("""
                    ts\tx
                    2026-01-01T00:00:02.000000Z\t100
                    2026-01-02T00:00:01.000000Z\t11
                    2026-01-02T00:00:02.000000Z\t12
                    2026-01-02T00:00:03.000000Z\t13
                    """);
            assertLv(FROZEN_DAY1_REDERIVED_DAY2);
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testDropPartitionAndALateCommitOverADedupBaseKeepStoredRows() throws Exception {
        // The base deduplicates, so the view refreshes on the coupled path, which reads the applied
        // base. The view stores day 1 and day 2, then the base drops day 1 and takes a late row in
        // day 2. An upsert keeps its row's timestamp, so the base minimum above the repair's floor
        // says the drop retired day 1: the view keeps the day-1 rows it stored, and re-derives day 2
        // from the base, as over a base without dedup keys.
        assertMemoryLeak(() -> {
            createBaseAndView(BASE_DDL + " DEDUP UPSERT KEYS(ts)", "10m", "NOW", COUNT_VIEW);
            setCurrentMicros(ts("2026-01-05T00:00:00.000000Z"));
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                serveEmittedRows(job, false);
                execute(DROP_DAY1);
                execute(TRIGGER);
                setCurrentMicros(ts("2026-01-05T00:22:00.000000Z"));
                refreshAll(job);
            }
            assertBase(BASE_DAY2);
            assertLv(SERVED_DAY1_REDERIVED_DAY2);
            assertSqlCursors(
                    "SELECT * FROM (" + COUNT_VIEW + ") WHERE ts >= '2026-01-02T00:00:01.000000Z'",
                    "lv WHERE ts >= '2026-01-02T00:00:01.000000Z'"
            );
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testDropPartitionThenLateInsertBelowStartFromKeepsEmittedRows() throws Exception {
        // The late row re-creates the dropped day below the view's START FROM, so the view
        // never holds it.
        assertMemoryLeak(() -> {
            createBaseAndView(BASE_DDL, "'2026-01-01T00:00:00.500000Z'", COUNT_VIEW);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                emit(job, EMITTED_ROWS, EMITTED_COUNT);
                execute(TRIGGER);
                execute(DROP_DAY1);
                execute("INSERT INTO base (ts, x) VALUES ('2026-01-01T00:00:00.100000Z', 0)");
                refreshAll(job);
            }
            assertBase("""
                    ts\tx
                    2026-01-01T00:00:00.100000Z\t0
                    2026-01-02T00:00:01.000000Z\t11
                    2026-01-02T00:00:02.000000Z\t12
                    2026-01-02T00:00:03.000000Z\t13
                    """);
            assertLv(FROZEN_DAY1_REDERIVED_DAY2);
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testDropPartitionThenReplaceCommitAboveFilteredPartitionKeepsEmittedRows() throws Exception {
        // An older partition survives the drop, but the view filters out its only row, so the
        // base's oldest partition sits below the rows the drop froze.
        assertMemoryLeak(() -> {
            createBaseAndView(BASE_DDL, "NOW", COUNT_VIEW + " WHERE x < 100");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO base (ts, x) VALUES ('2025-12-31T00:00:05.000000Z', 100)");
                emit(job, EMITTED_ROWS, EMITTED_COUNT);
                execute(TRIGGER);
                execute(DROP_DAY1);
                pureDelete("2026-01-01T00:00:02.000000Z", "2026-01-02T00:00:00.500000Z");
                refreshAll(job);
            }
            assertBase("""
                    ts\tx
                    2025-12-31T00:00:05.000000Z\t100
                    2026-01-02T00:00:01.000000Z\t11
                    2026-01-02T00:00:02.000000Z\t12
                    2026-01-02T00:00:03.000000Z\t13
                    """);
            assertLv(FROZEN_DAY1_REDERIVED_DAY2);
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testDropPartitionThenReplaceCommitKeepsEmittedRows() throws Exception {
        // The replace commit's range covers the dropped day and the start of day 2, and deletes
        // no base row: day 1 is gone and day 2 starts at 00:00:01.
        assertMemoryLeak(() -> {
            createBaseAndView(BASE_DDL, "NOW", COUNT_VIEW);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                emit(job, EMITTED_ROWS, EMITTED_COUNT);
                execute(TRIGGER);
                execute(DROP_DAY1);
                pureDelete("2026-01-01T00:00:02.000000Z", "2026-01-02T00:00:00.500000Z");
                refreshAll(job);
            }
            assertBase(BASE_DAY2);
            assertLv(FROZEN_DAY1_REDERIVED_DAY2);
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testDropPartitionThenLateInsertRederivesRowsAboveTheDroppedDayCount() throws Exception {
        assertDropPartitionThenLateInsertRederivesRowsAboveTheDroppedDay(COUNT_VIEW, EMITTED_COUNT, FROZEN_DAY1_REDERIVED_DAY2);
    }

    @Test
    public void testDropPartitionThenLateInsertRederivesRowsAboveTheDroppedDayLag() throws Exception {
        // lag() over a ROWS frame, as the suspension fuzz runs it: the day-2 row below the trigger
        // loses its day-1 predecessor.
        assertDropPartitionThenLateInsertRederivesRowsAboveTheDroppedDay(
                "SELECT ts, x, lag(x) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS rn FROM base",
                """
                        ts\tx\trn
                        2026-01-01T00:00:01.000000Z\t1\tnull
                        2026-01-01T00:00:03.000000Z\t3\t1
                        2026-01-01T00:00:05.000000Z\t5\t3
                        2026-01-02T00:00:01.000000Z\t11\t5
                        2026-01-02T00:00:03.000000Z\t13\t11
                        """,
                """
                        ts\tx\trn
                        2026-01-01T00:00:01.000000Z\t1\tnull
                        2026-01-01T00:00:03.000000Z\t3\t1
                        2026-01-01T00:00:05.000000Z\t5\t3
                        2026-01-02T00:00:01.000000Z\t11\tnull
                        2026-01-02T00:00:02.000000Z\t12\t11
                        2026-01-02T00:00:03.000000Z\t13\t12
                        """
        );
    }

    @Test
    public void testDropPartitionWalkedBeforeTheTriggerKeepsServedRows() throws Exception {
        // The view walks past the drop on a refresh of its own before the trigger arrives. A
        // restarted view flushes on its first refresh, so it makes day 1 durable again there.
        assertRemovalAroundTheTriggerKeepsServedRows(
                BASE_DDL,
                job -> {
                    execute(DROP_DAY1);
                    drainWalQueue();
                    drainJob(job);
                    execute(TRIGGER);
                },
                BASE_DAY2,
                SERVED_DAY1_REDERIVED_DAY2,
                SERVED_DAY1_REDERIVED_DAY2,
                "2026-01-02"
        );
    }

    @Test
    public void testDroppedPartitionRecreatedThenReplaceCommitKeepsEmittedRows() throws Exception {
        // A late row re-creates the dropped day, so the base holds day 1 again when the replace
        // commit, which deletes no base row, covers the frozen 03 and 05.
        assertMemoryLeak(() -> {
            createBaseAndView(BASE_DDL, "NOW", COUNT_VIEW);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                emit(job, EMITTED_ROWS, EMITTED_COUNT);
                execute(DROP_DAY1);
                refreshAll(job);
                assertLv(EMITTED_COUNT);
                // Not lagging: the repair of this out-of-order row keeps the day-1 rows the
                // drop froze and re-derives the rest from 07 up.
                execute("INSERT INTO base (ts, x) VALUES ('2026-01-01T00:00:07.000000Z', 7)");
                refreshAll(job);
                assertLv("""
                        ts\tx\trn
                        2026-01-01T00:00:01.000000Z\t1\t1
                        2026-01-01T00:00:03.000000Z\t3\t2
                        2026-01-01T00:00:05.000000Z\t5\t3
                        2026-01-01T00:00:07.000000Z\t7\t1
                        2026-01-02T00:00:01.000000Z\t11\t2
                        2026-01-02T00:00:03.000000Z\t13\t3
                        """);

                execute(TRIGGER);
                pureDelete("2026-01-01T00:00:02.000000Z", "2026-01-01T00:00:06.000000Z");
                refreshAll(job);
            }
            assertBase("""
                    ts\tx
                    2026-01-01T00:00:07.000000Z\t7
                    2026-01-02T00:00:01.000000Z\t11
                    2026-01-02T00:00:02.000000Z\t12
                    2026-01-02T00:00:03.000000Z\t13
                    """);
            assertLv("""
                    ts\tx\trn
                    2026-01-01T00:00:01.000000Z\t1\t1
                    2026-01-01T00:00:03.000000Z\t3\t2
                    2026-01-01T00:00:05.000000Z\t5\t3
                    2026-01-01T00:00:07.000000Z\t7\t1
                    2026-01-02T00:00:01.000000Z\t11\t2
                    2026-01-02T00:00:02.000000Z\t12\t3
                    2026-01-02T00:00:03.000000Z\t13\t4
                    """);
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testDroppedPartitionRecreatedThenReplaceCommitOverFrozenRowsKeepsThem() throws Exception {
        // As above, but every frozen day-1 row lies inside the replace commit's range. The
        // repair reads the same base, view timestamps and apply-ahead range as it would for a
        // replace commit that deleted base rows 03 and 05 of an intact day 1 (03, 05, 07); here
        // 03 and 05 are rows the drop froze, so they stay.
        assertMemoryLeak(() -> {
            createBaseAndView(BASE_DDL, "NOW", COUNT_VIEW);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final String emitted = """
                        ts\tx\trn
                        2026-01-01T00:00:03.000000Z\t3\t1
                        2026-01-01T00:00:05.000000Z\t5\t2
                        2026-01-02T00:00:01.000000Z\t11\t3
                        2026-01-02T00:00:03.000000Z\t13\t4
                        """;
                emit(
                        job,
                        """
                                INSERT INTO base (ts, x) VALUES
                                ('2026-01-01T00:00:03.000000Z', 3),
                                ('2026-01-01T00:00:05.000000Z', 5),
                                ('2026-01-02T00:00:01.000000Z', 11),
                                ('2026-01-02T00:00:03.000000Z', 13)""",
                        emitted
                );
                execute(DROP_DAY1);
                refreshAll(job);
                assertLv(emitted);
                execute("INSERT INTO base (ts, x) VALUES ('2026-01-01T00:00:07.000000Z', 7)");
                refreshAll(job);
                assertLv("""
                        ts\tx\trn
                        2026-01-01T00:00:03.000000Z\t3\t1
                        2026-01-01T00:00:05.000000Z\t5\t2
                        2026-01-01T00:00:07.000000Z\t7\t1
                        2026-01-02T00:00:01.000000Z\t11\t2
                        2026-01-02T00:00:03.000000Z\t13\t3
                        """);

                execute(TRIGGER);
                pureDelete("2026-01-01T00:00:02.000000Z", "2026-01-01T00:00:06.000000Z");
                refreshAll(job);
            }
            assertBase("""
                    ts\tx
                    2026-01-01T00:00:07.000000Z\t7
                    2026-01-02T00:00:01.000000Z\t11
                    2026-01-02T00:00:02.000000Z\t12
                    2026-01-02T00:00:03.000000Z\t13
                    """);
            assertLv("""
                    ts\tx\trn
                    2026-01-01T00:00:03.000000Z\t3\t1
                    2026-01-01T00:00:05.000000Z\t5\t2
                    2026-01-01T00:00:07.000000Z\t7\t1
                    2026-01-02T00:00:01.000000Z\t11\t2
                    2026-01-02T00:00:02.000000Z\t12\t3
                    2026-01-02T00:00:03.000000Z\t13\t4
                    """);
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testLateCommitBehindALeadCommitsOnlyItsRepair() throws Exception {
        // Nothing removes a base row, so the repair re-derives the lead in its own replacement, and
        // the view commits nothing else.
        assertLateCommitBehindALead(
                job -> execute(TRIGGER),
                1,
                0,
                """
                        ts\tx\trn
                        2026-01-01T00:00:00.000000Z\t7\t1
                        2026-01-01T00:00:01.000000Z\t1\t2
                        2026-01-01T00:00:03.000000Z\t3\t3
                        2026-01-01T00:00:05.000000Z\t5\t4
                        2026-01-02T00:00:01.000000Z\t11\t5
                        2026-01-02T00:00:02.000000Z\t12\t6
                        2026-01-02T00:00:03.000000Z\t13\t7
                        """
        );
    }

    @Test
    public void testLateCommitBehindALeadFlushesTheLeadBeforeARemoval() throws Exception {
        // The drop may have taken rows the lead served, so the view flushes the lead first: one
        // commit more than the repair alone.
        assertLateCommitBehindALead(
                job -> {
                    execute(TRIGGER);
                    execute(DROP_DAY1);
                },
                2,
                0,
                SERVED_DAY1_REDERIVED_DAY2
        );
    }

    @Test
    public void testLateCommitBehindALeadFlushesTheLeadBeforeAStructuralChange() throws Exception {
        // The drain does not look into a structural change above the late commit, so it flushes
        // the lead as it would before a removal. Nothing removed a row, so the repair derives
        // every row from the base. The repair reads the base past the change, which the view's
        // compiled plan predates, so that one refresh faults and recovers by recompiling.
        assertLateCommitBehindALead(
                job -> {
                    execute(TRIGGER);
                    execute("ALTER TABLE base ADD COLUMN y INT");
                },
                2,
                1,
                """
                        ts\tx\trn
                        2026-01-01T00:00:00.000000Z\t7\t1
                        2026-01-01T00:00:01.000000Z\t1\t2
                        2026-01-01T00:00:03.000000Z\t3\t3
                        2026-01-01T00:00:05.000000Z\t5\t4
                        2026-01-02T00:00:01.000000Z\t11\t5
                        2026-01-02T00:00:02.000000Z\t12\t6
                        2026-01-02T00:00:03.000000Z\t13\t7
                        """
        );
    }

    @Test
    public void testLateCommitBehindALeadFlushesTheLeadBeforeAWalkedStructuralChange() throws Exception {
        // A structural change the drain walked past counts as one above the late commit does.
        assertLateCommitBehindALead(
                job -> {
                    execute("ALTER TABLE base ADD COLUMN y INT");
                    drainWalQueue();
                    drainJob(job);
                    Assert.assertEquals(5, engine.getLiveViewRegistry().getViewInstance("lv").getLeadRowCount());
                    execute(TRIGGER);
                },
                2,
                1,
                """
                        ts\tx\trn
                        2026-01-01T00:00:00.000000Z\t7\t1
                        2026-01-01T00:00:01.000000Z\t1\t2
                        2026-01-01T00:00:03.000000Z\t3\t3
                        2026-01-01T00:00:05.000000Z\t5\t4
                        2026-01-02T00:00:01.000000Z\t11\t5
                        2026-01-02T00:00:02.000000Z\t12\t6
                        2026-01-02T00:00:03.000000Z\t13\t7
                        """
        );
    }

    @Test
    public void testLateCommitBehindALeadOfAViewWithoutCheckpointStateSkipsTheRepair() throws Exception {
        // A view whose window functions carry no checkpoint state skips the repair of a late
        // commit, as o3Replay documents, and releases the base reader the drain pinned for it.
        assertMemoryLeak(() -> {
            pinClockBelowTestData();
            createBaseAndView(BASE_DDL, "10m", "NOW", COUNT_VIEW);
            setCurrentMicros(ts("2026-01-05T00:00:00.000000Z"));
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                serveEmittedRows(job, true);
                engine.getLiveViewRegistry().getViewInstance("lv").setSnapshotCapability(false);
                execute(TRIGGER);
                refreshAll(job);
            }
            Assert.assertEquals(0, engine.getBusyReaderCount());
            assertLv(SERVED_COUNT);
            assertViewActive();
        });
    }

    @Test
    public void testLateCommitBehindALeadOverAnUnreadableCommitReleasesTheRepairReader() throws Exception {
        // The removal check cannot read the event file of the commit above the late commit, so the
        // turn faults. The base reader the drain pinned for the repair goes back to the pool, and
        // the view repairs once the file reads again.
        final SecondWalEventFault fault = new SecondWalEventFault();
        assertMemoryLeak(fault, () -> {
            createBaseAndView(BASE_DDL, "10m", "NOW", COUNT_VIEW);
            setCurrentMicros(ts("2026-01-05T00:00:00.000000Z"));
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                serveEmittedRows(job, true);
                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                execute(TRIGGER);
                try (WalWriter ignore = engine.getWalWriter(engine.verifyTableName("base"))) {
                    execute(DAY2_IN_ORDER_INSERT);
                }
                drainWalQueue();
                capture.start();
                fault.arm();
                drainJob(job);
                fault.disarm();
                capture.drain();
                Assert.assertTrue(fault.getFailedOpens() > 0);
                capture.assertLogged("cannot read WAL event file for seqTxn=");
                Assert.assertEquals(1, instance.getRefreshFaultCount());
                Assert.assertFalse(instance.isInvalid());
                Assert.assertEquals(0, engine.getBusyReaderCount());
                drainJobThroughRetryBackoff(job);
            }
            Assert.assertEquals(0, engine.getBusyReaderCount());
            assertLv("""
                    ts\tx\trn
                    2026-01-01T00:00:00.000000Z\t7\t1
                    2026-01-01T00:00:01.000000Z\t1\t2
                    2026-01-01T00:00:03.000000Z\t3\t3
                    2026-01-01T00:00:05.000000Z\t5\t4
                    2026-01-02T00:00:01.000000Z\t11\t5
                    2026-01-02T00:00:02.000000Z\t12\t6
                    2026-01-02T00:00:03.000000Z\t13\t7
                    2026-01-02T00:00:04.000000Z\t14\t8
                    """);
            assertViewActiveAfterFaults(1);
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testLateCommitBehindALeadWaitsForTheBaseToApplyIt() throws Exception {
        // The drain meets the trigger before the base applies it, so it cannot check that the base
        // still holds the lead's rows. The view keeps serving the lead and repairs on a later turn.
        assertMemoryLeak(() -> {
            pinClockBelowTestData();
            createBaseAndView(BASE_DDL, "10m", "NOW", COUNT_VIEW);
            setCurrentMicros(ts("2026-01-05T00:00:00.000000Z"));
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                serveEmittedRows(job, true);
                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                final long processedSeqTxn = instance.getLastProcessedSeqTxn();
                execute(TRIGGER);
                drainJob(job);
                Assert.assertEquals(5, instance.getLeadRowCount());
                Assert.assertEquals(processedSeqTxn, instance.getLastProcessedSeqTxn());
                Assert.assertFalse(instance.isInvalid());
                assertLv(SERVED_COUNT);
                refreshAll(job);
            }
            assertLv("""
                    ts\tx\trn
                    2026-01-01T00:00:00.000000Z\t7\t1
                    2026-01-01T00:00:01.000000Z\t1\t2
                    2026-01-01T00:00:03.000000Z\t3\t3
                    2026-01-01T00:00:05.000000Z\t5\t4
                    2026-01-02T00:00:01.000000Z\t11\t5
                    2026-01-02T00:00:02.000000Z\t12\t6
                    2026-01-02T00:00:03.000000Z\t13\t7
                    """);
            assertViewActive();
        });
    }

    @Test
    public void testLateInsertBelowStartFromThenDropPartitionKeepsEmittedRows() throws Exception {
        // The late row sits below the view's START FROM, under every row the view emitted.
        assertMemoryLeak(() -> {
            createBaseAndView(BASE_DDL, "'2026-01-01T00:00:00.500000Z'", COUNT_VIEW);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                emit(job, EMITTED_ROWS, EMITTED_COUNT);
                execute(TRIGGER);
                execute("INSERT INTO base (ts, x) VALUES ('2026-01-01T00:00:00.100000Z', 0)");
                execute(DROP_DAY1);
                refreshAll(job);
            }
            assertBase(BASE_DAY2);
            assertLv(FROZEN_DAY1_REDERIVED_DAY2);
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testLateInsertThenDetachPartitionKeepsEmittedRows() throws Exception {
        assertMemoryLeak(() -> {
            createBaseAndView(BASE_DDL, "NOW", COUNT_VIEW);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                emit(job, EMITTED_ROWS, EMITTED_COUNT);
                execute(TRIGGER);
                execute(LATE_DAY1_INSERT);
                execute("ALTER TABLE base DETACH PARTITION LIST '2026-01-01'");
                refreshAll(job);
            }
            assertBase(BASE_DAY2);
            assertLv(FROZEN_DAY1_REDERIVED_DAY2);
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testLateInsertThenDropParquetPartitionKeepsEmittedRows() throws Exception {
        // Day 1 and day 2 are Parquet partitions, so the trigger and the late row are
        // out-of-order commits into Parquet.
        assertMemoryLeak(() -> {
            createBaseAndView(BASE_DDL, "NOW", COUNT_VIEW);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final String emitted = """
                        ts\tx\trn
                        2026-01-01T00:00:01.000000Z\t1\t1
                        2026-01-01T00:00:03.000000Z\t3\t2
                        2026-01-01T00:00:05.000000Z\t5\t3
                        2026-01-02T00:00:01.000000Z\t11\t4
                        2026-01-02T00:00:03.000000Z\t13\t5
                        2026-01-03T00:00:01.000000Z\t31\t6
                        """;
                emit(
                        job,
                        """
                                INSERT INTO base (ts, x) VALUES
                                ('2026-01-01T00:00:01.000000Z', 1),
                                ('2026-01-01T00:00:03.000000Z', 3),
                                ('2026-01-01T00:00:05.000000Z', 5),
                                ('2026-01-02T00:00:01.000000Z', 11),
                                ('2026-01-02T00:00:03.000000Z', 13),
                                ('2026-01-03T00:00:01.000000Z', 31)""",
                        emitted
                );
                execute("ALTER TABLE base CONVERT PARTITION TO PARQUET LIST '2026-01-01', '2026-01-02'");
                refreshAll(job);
                assertQuery("SELECT name, isParquet FROM table_partitions('base')")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                name\tisParquet
                                2026-01-01\ttrue
                                2026-01-02\ttrue
                                2026-01-03\tfalse
                                """);
                assertLv(emitted);

                execute(TRIGGER);
                execute(LATE_DAY1_INSERT);
                execute(DROP_DAY1);
                refreshAll(job);
            }
            assertQuery("SELECT name, isParquet FROM table_partitions('base')")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            name\tisParquet
                            2026-01-02\ttrue
                            2026-01-03\tfalse
                            """);
            assertBase(BASE_DAY2 + "2026-01-03T00:00:01.000000Z\t31\n");
            assertLv(FROZEN_DAY1_REDERIVED_DAY2 + "2026-01-03T00:00:01.000000Z\t31\t4\n");
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testLateInsertThenDropPartitionAboveFilteredPartitionKeepsEmittedRows() throws Exception {
        // The base's oldest partition survives the drop, but the view filters out its only row,
        // so the lowest row the repair re-derives sits above the dropped day.
        assertMemoryLeak(() -> {
            createBaseAndView(BASE_DDL, "NOW", COUNT_VIEW + " WHERE x < 100");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO base (ts, x) VALUES ('2025-12-31T00:00:05.000000Z', 100)");
                emit(job, EMITTED_ROWS, EMITTED_COUNT);
                execute(TRIGGER);
                execute(LATE_DAY1_INSERT);
                execute(DROP_DAY1);
                refreshAll(job);
            }
            assertBase("""
                    ts\tx
                    2025-12-31T00:00:05.000000Z\t100
                    2026-01-02T00:00:01.000000Z\t11
                    2026-01-02T00:00:02.000000Z\t12
                    2026-01-02T00:00:03.000000Z\t13
                    """);
            assertLv(FROZEN_DAY1_REDERIVED_DAY2);
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testLateInsertThenDropPartitionKeepsEmittedRowsAnchor() throws Exception {
        assertLateInsertThenDropPartitionKeepsEmittedRows(
                ANCHOR_VIEW,
                """
                        ts\tx\trn
                        2026-01-01T00:00:01.000000Z\t1\t1.0
                        2026-01-01T00:00:03.000000Z\t3\t4.0
                        2026-01-01T00:00:05.000000Z\t5\t9.0
                        2026-01-02T00:00:01.000000Z\t11\t11.0
                        2026-01-02T00:00:03.000000Z\t13\t24.0
                        """,
                """
                        ts\tx\trn
                        2026-01-01T00:00:01.000000Z\t1\t1.0
                        2026-01-01T00:00:03.000000Z\t3\t4.0
                        2026-01-01T00:00:05.000000Z\t5\t9.0
                        2026-01-02T00:00:01.000000Z\t11\t11.0
                        2026-01-02T00:00:02.000000Z\t12\t23.0
                        2026-01-02T00:00:03.000000Z\t13\t36.0
                        """,
                "2026-01-02T00:00:04.000000Z\t14\t50.0\n"
        );
    }

    @Test
    public void testLateInsertThenDropPartitionKeepsEmittedRowsCount() throws Exception {
        assertLateInsertThenDropPartitionKeepsEmittedRows(
                COUNT_VIEW,
                EMITTED_COUNT,
                FROZEN_DAY1_REDERIVED_DAY2,
                "2026-01-02T00:00:04.000000Z\t14\t4\n"
        );
    }

    @Test
    public void testLateInsertThenDropPartitionKeepsEmittedRowsRange() throws Exception {
        assertLateInsertThenDropPartitionKeepsEmittedRows(
                RANGE_VIEW,
                RANGE_EMITTED,
                RANGE_FROZEN_DAY1_REDERIVED_DAY2,
                "2026-01-02T00:00:04.000000Z\t14\t27.0\n"
        );
    }

    @Test
    public void testLateInsertThenTruncateKeepsEmittedRowsBelowTrigger() throws Exception {
        assertMemoryLeak(() -> {
            createBaseAndView(BASE_DDL, "NOW", COUNT_VIEW);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                emit(job, EMITTED_ROWS, EMITTED_COUNT);
                execute(TRIGGER);
                execute(LATE_DAY1_INSERT);
                execute("TRUNCATE TABLE base");
                refreshAll(job);
            }
            assertBase("ts\tx\n");
            assertLvBelowTrigger("""
                    ts\tx\trn
                    2026-01-01T00:00:01.000000Z\t1\t1
                    2026-01-01T00:00:03.000000Z\t3\t2
                    2026-01-01T00:00:05.000000Z\t5\t3
                    2026-01-02T00:00:01.000000Z\t11\t4
                    """);
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testLateInsertThenTtlEvictionKeepsEmittedRowsAnchor() throws Exception {
        assertLateInsertThenTtlEvictionKeepsEmittedRows(
                ANCHOR_VIEW,
                """
                        ts\tx\trn
                        2026-01-01T00:00:01.000000Z\t1\t1.0
                        2026-01-01T00:00:03.000000Z\t3\t4.0
                        2026-01-01T00:00:05.000000Z\t5\t9.0
                        2026-01-02T00:00:01.000000Z\t11\t11.0
                        2026-01-02T00:00:03.000000Z\t13\t24.0
                        """,
                """
                        ts\tx\trn
                        2026-01-01T00:00:01.000000Z\t1\t1.0
                        2026-01-01T00:00:03.000000Z\t3\t4.0
                        2026-01-01T00:00:05.000000Z\t5\t9.0
                        2026-01-02T00:00:01.000000Z\t11\t11.0
                        2026-01-02T00:00:02.000000Z\t12\t23.0
                        2026-01-02T00:00:03.000000Z\t13\t36.0
                        2026-01-04T00:00:01.000000Z\t41\t41.0
                        """,
                "removed output floor"
        );
    }

    @Test
    public void testLateInsertThenTtlEvictionKeepsEmittedRowsCount() throws Exception {
        assertLateInsertThenTtlEvictionKeepsEmittedRows(
                COUNT_VIEW,
                EMITTED_COUNT,
                FROZEN_DAY1_REDERIVED_DAY2 + "2026-01-04T00:00:01.000000Z\t41\t4\n",
                null
        );
    }

    @Test
    public void testLateInsertThenTtlEvictionOfADayWithoutViewRowsKeepsTheSegmentRepair() throws Exception {
        // The late row is day 1's only row, so the eviction froze no row the view holds: the
        // repair of day 1's anchor segment, whose floor is the late row, has nothing of the
        // view's to delete below the trigger, and stands.
        assertMemoryLeak(() -> {
            createBaseAndView(TTL_BASE_DDL, "NOW", ANCHOR_VIEW);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                emit(job, """
                        INSERT INTO base (ts, x) VALUES
                        ('2026-01-02T00:00:01.000000Z', 11),
                        ('2026-01-02T00:00:03.000000Z', 13)""", """
                        ts\tx\trn
                        2026-01-02T00:00:01.000000Z\t11\t11.0
                        2026-01-02T00:00:03.000000Z\t13\t24.0
                        """);
                execute(TRIGGER);
                execute(LATE_DAY1_INSERT);
                insertRowEvictingDay1();
                refreshAll(job);
                Assert.assertEquals(1, job.getStatsForTest().get(SEGMENT_REPAIR_COUNT));
            }
            assertBase(BASE_DAY2 + "2026-01-04T00:00:01.000000Z\t41\n");
            assertLv("""
                    ts\tx\trn
                    2026-01-02T00:00:01.000000Z\t11\t11.0
                    2026-01-02T00:00:02.000000Z\t12\t23.0
                    2026-01-02T00:00:03.000000Z\t13\t36.0
                    2026-01-04T00:00:01.000000Z\t41\t41.0
                    """);
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testLateInsertThenTtlEvictionOfADayWithoutViewRowsKeepsTheLocalizedRepair() throws Exception {
        // The view's filter rejected every day-1 row, so the eviction froze no row the view
        // holds: the localized repair, whose floor is the late day-1 row, has nothing of the
        // view's to delete below the trigger, and stands.
        assertMemoryLeak(() -> {
            createBaseAndView(TTL_BASE_DDL, "NOW", RANGE_VIEW + " WHERE x < 100");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                emit(job, """
                        INSERT INTO base (ts, x) VALUES
                        ('2026-01-01T00:00:01.000000Z', 101),
                        ('2026-01-01T00:00:03.000000Z', 103),
                        ('2026-01-01T00:00:05.000000Z', 105),
                        ('2026-01-02T00:00:01.000000Z', 11),
                        ('2026-01-02T00:00:03.000000Z', 13)""", """
                        ts\tx\trn
                        2026-01-02T00:00:01.000000Z\t11\t11.0
                        2026-01-02T00:00:03.000000Z\t13\t13.0
                        """);
                execute(TRIGGER);
                execute(LATE_DAY1_INSERT);
                insertRowEvictingDay1();
                refreshAll(job);
            }
            assertBase(BASE_DAY2 + "2026-01-04T00:00:01.000000Z\t41\n");
            assertLv("""
                    ts\tx\trn
                    2026-01-02T00:00:01.000000Z\t11\t11.0
                    2026-01-02T00:00:02.000000Z\t12\t23.0
                    2026-01-02T00:00:03.000000Z\t13\t25.0
                    2026-01-04T00:00:01.000000Z\t41\t41.0
                    """);
            assertRepairOutcome("localized rebuild", "");
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testLateInsertThenTtlEvictionKeepsEmittedRowsRange() throws Exception {
        assertLateInsertThenTtlEvictionKeepsEmittedRows(
                RANGE_VIEW,
                RANGE_EMITTED,
                RANGE_FROZEN_DAY1_REDERIVED_DAY2 + "2026-01-04T00:00:01.000000Z\t41\t41.0\n",
                "removed output floor"
        );
    }

    @Test
    public void testLateInsertThenTtlEvictionKeepsEmittedRowsResume() throws Exception {
        // The first commit holds day-1 00:00:01 alone and refreshes on its own, which seals a
        // root there, under the late day-1 row, so the plan prices a resume from it against
        // the localized rebuild. A resume replaces from the row above its root, which the
        // eviction retired with the rest of day 1.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> {
            createBaseAndView(TTL_BASE_DDL, "NOW", RANGE_VIEW);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO base (ts, x) VALUES ('2026-01-01T00:00:01.000000Z', 1)");
                refreshAll(job);
                emit(job, """
                        INSERT INTO base (ts, x) VALUES
                        ('2026-01-01T00:00:03.000000Z', 3),
                        ('2026-01-01T00:00:05.000000Z', 5),
                        ('2026-01-02T00:00:01.000000Z', 11),
                        ('2026-01-02T00:00:03.000000Z', 13)""", RANGE_EMITTED);
                execute(TRIGGER);
                execute(LATE_DAY1_INSERT);
                insertRowEvictingDay1();
                refreshAll(job);
            }
            assertBase(BASE_DAY2 + "2026-01-04T00:00:01.000000Z\t41\n");
            assertLv(RANGE_FROZEN_DAY1_REDERIVED_DAY2 + "2026-01-04T00:00:01.000000Z\t41\t41.0\n");
            assertRepairOutcome("boundary rebuild", "removed output floor");
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testLateRowBelowEveryFrozenRowOfOpenAnchorSegmentKeepsEmittedRows() throws Exception {
        // The late row at 00:05 sits below every row the eviction of hour 0 froze.
        assertLagOverEvictedHourKeepsEmittedRows(
                HOUR_TTL_BASE_DDL,
                DAILY_ANCHOR_VIEW,
                "INSERT INTO base (ts, x, g) VALUES ('2026-01-01T00:05:00.000000Z', 5, 'a')"
        );
    }

    @Test
    public void testLateRowIntoEvictedDayOfNoonAnchorSegmentKeepsEmittedRows() throws Exception {
        // DAY partitions under ANCHOR DAILY '12:00': the open segment from 2026-01-01 12:00 spans the
        // end of day 1 and the morning of day 2. The clock holds below the data until the lagging
        // pass, whose in-order row's apply evicts day 1, the late row into day 1 included.
        assertMemoryLeak(() -> {
            createBaseAndView(
                    "CREATE TABLE base (ts TIMESTAMP, x LONG, g SYMBOL INDEX) TIMESTAMP(ts) PARTITION BY DAY TTL 1 DAY WAL",
                    "NOW",
                    "SELECT ts, g, x, sum(x) OVER w AS rn FROM base WINDOW w AS (PARTITION BY g ORDER BY ts ANCHOR DAILY '12:00')"
            );
            final StringSink frozenRows = new StringSink();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                emit(
                        job,
                        """
                                INSERT INTO base (ts, x, g) VALUES
                                ('2026-01-01T12:10:00.000000Z', 1, 'a'),
                                ('2026-01-01T12:20:00.000000Z', 2, 'a'),
                                ('2026-01-01T12:30:00.000000Z', 3, 'a'),
                                ('2026-01-02T07:10:00.000000Z', 10, 'a'),
                                ('2026-01-02T07:20:00.000000Z', 20, 'a'),
                                ('2026-01-02T08:00:00.000000Z', 100, 'a')""",
                        """
                                ts\tx\trn
                                2026-01-01T12:10:00.000000Z\t1\t1.0
                                2026-01-01T12:20:00.000000Z\t2\t3.0
                                2026-01-01T12:30:00.000000Z\t3\t6.0
                                2026-01-02T07:10:00.000000Z\t10\t16.0
                                2026-01-02T07:20:00.000000Z\t20\t36.0
                                2026-01-02T08:00:00.000000Z\t100\t136.0
                                """
                );
                printSql("SELECT ts, x, rn FROM lv WHERE ts < '2026-01-02T07:10' ORDER BY ts", frozenRows);

                execute("INSERT INTO base (ts, x, g) VALUES ('2026-01-02T07:15:00.000000Z', 15, 'a')");
                execute("INSERT INTO base (ts, x, g) VALUES ('2026-01-01T12:15:00.000000Z', 5, 'a')");
                setCurrentMicros(ts("2026-01-03T01:00:00.000000Z"));
                execute("INSERT INTO base (ts, x, g) VALUES ('2026-01-03T00:30:00.000000Z', 1000, 'a')");
                refreshAll(job);
            }
            assertBase("""
                    ts\tx
                    2026-01-02T07:10:00.000000Z\t10
                    2026-01-02T07:15:00.000000Z\t15
                    2026-01-02T07:20:00.000000Z\t20
                    2026-01-02T08:00:00.000000Z\t100
                    2026-01-03T00:30:00.000000Z\t1000
                    """);
            assertLv("""
                    ts\tx\trn
                    2026-01-01T12:10:00.000000Z\t1\t1.0
                    2026-01-01T12:20:00.000000Z\t2\t3.0
                    2026-01-01T12:30:00.000000Z\t3\t6.0
                    2026-01-02T07:10:00.000000Z\t10\t10.0
                    2026-01-02T07:15:00.000000Z\t15\t25.0
                    2026-01-02T07:20:00.000000Z\t20\t45.0
                    2026-01-02T08:00:00.000000Z\t100\t145.0
                    2026-01-03T00:30:00.000000Z\t1000\t1000.0
                    """);
            assertRepairOutcome("boundary rebuild", "removed output floor");
            assertViewActive();
            // The rows below 07:10, the lower of the trigger and the lowest row the repair re-derives,
            // are the ones the view emitted, and the rows from there up are the anchored sum over the
            // base as it stands.
            assertQuery("SELECT ts, x, rn FROM lv WHERE ts < '2026-01-02T07:10' ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(frozenRows.toString());
            assertSqlCursors(
                    "SELECT ts, x, sum(x) OVER (PARTITION BY g, timestamp_floor('1d', ts, '1970-01-01T12:00:00.000000Z'::timestamp) ORDER BY ts) AS rn FROM base",
                    "SELECT ts, x, rn FROM lv WHERE ts >= '2026-01-02T07:10'"
            );
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testLateRowIntoEvictedHourKeepsEmittedRowsDiscardedLead() throws Exception {
        // The 02:20 row is an un-flushed lead when the lagging pass lands, so the repair discards it,
        // and the output it does not hold on disk denies the anchored repair its bound.
        assertMemoryLeak(() -> {
            setCurrentMicros(ts("2026-01-01T00:00:00.000000Z"));
            createBaseAndView(HOUR_TTL_BASE_DDL, "10m", "NOW", DAILY_ANCHOR_VIEW);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                emitAndEvictHour0(job, HOUR0_INSERT, HOUR1_INSERT, HOUR_TTL_EMITTED);
                emitHour2Lead(job, HOUR_TTL_EMITTED + "2026-01-01T02:20:00.000000Z\t200\t336.0\n");
                execute(HOUR1_TRIGGER);
                execute(LATE_HOUR0_INSERT);
                execute(HOUR2_IN_ORDER_INSERT);
                refreshAll(job);
            }
            assertBase("""
                    ts\tx
                    2026-01-01T01:10:00.000000Z\t10
                    2026-01-01T01:15:00.000000Z\t15
                    2026-01-01T01:20:00.000000Z\t20
                    2026-01-01T02:10:00.000000Z\t100
                    2026-01-01T02:20:00.000000Z\t200
                    2026-01-01T02:30:00.000000Z\t1000
                    """);
            assertLv("""
                    ts\tx\trn
                    2026-01-01T00:10:00.000000Z\t1\t1.0
                    2026-01-01T00:20:00.000000Z\t2\t3.0
                    2026-01-01T00:30:00.000000Z\t3\t6.0
                    2026-01-01T01:10:00.000000Z\t10\t10.0
                    2026-01-01T01:15:00.000000Z\t15\t25.0
                    2026-01-01T01:20:00.000000Z\t20\t45.0
                    2026-01-01T02:10:00.000000Z\t100\t145.0
                    2026-01-01T02:20:00.000000Z\t200\t345.0
                    2026-01-01T02:30:00.000000Z\t1000\t1345.0
                    """);
            assertRepairOutcome("boundary rebuild", "unflushed output");
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testLateRowIntoEvictedHourKeepsEmittedRowsExpressionAnchor() throws Exception {
        assertLagOverEvictedHourKeepsEmittedRows(
                HOUR_TTL_BASE_DDL,
                "SELECT ts, g, x, sum(x) OVER w AS rn FROM base WINDOW w AS (PARTITION BY g ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d', ts))",
                LATE_HOUR0_INSERT
        );
    }

    @Test
    public void testLateRowIntoEvictedHourKeepsEmittedRowsNanosecondBase() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(ts("2026-01-01T00:00:00.000000Z"));
            createBaseAndView(
                    "CREATE TABLE base (ts TIMESTAMP_NS, x LONG, g SYMBOL INDEX) TIMESTAMP(ts) PARTITION BY HOUR TTL 1 HOUR WAL",
                    "NOW",
                    DAILY_ANCHOR_VIEW
            );
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                emitAndEvictHour0(job, HOUR0_INSERT, HOUR1_INSERT, nanos(HOUR_TTL_EMITTED));
                lagOverEvictedHour(job, HOUR1_TRIGGER, LATE_HOUR0_INSERT, HOUR2_IN_ORDER_INSERT);
            }
            assertBase(nanos(HOUR_TTL_BASE_AFTER));
            assertLv(nanos(HOUR_TTL_KEPT));
            assertRepairOutcome("boundary rebuild", "removed output floor");
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testLateRowIntoEvictedHourKeepsEmittedRowsNonIndexedKey() throws Exception {
        // A key without an index takes no keyed scan, so the walk places each commit wholly in the
        // open segment by its own span rather than row by row.
        assertLagOverEvictedHourKeepsEmittedRows(
                "CREATE TABLE base (ts TIMESTAMP, x LONG, g SYMBOL) TIMESTAMP(ts) PARTITION BY HOUR TTL 1 HOUR WAL",
                DAILY_ANCHOR_VIEW,
                LATE_HOUR0_INSERT
        );
    }

    @Test
    public void testLateRowIntoEvictedHourKeepsEmittedRowsOfEveryKey() throws Exception {
        // Keys a and b share hour 0. The trigger and the in-order row are b's, the late row is a's,
        // and the rows of both keys the eviction froze stay.
        assertMemoryLeak(() -> {
            setCurrentMicros(ts("2026-01-01T00:00:00.000000Z"));
            createBaseAndView(HOUR_TTL_BASE_DDL, "NOW", DAILY_ANCHOR_VIEW);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                emitAndEvictHour0(
                        job,
                        """
                                INSERT INTO base (ts, x, g) VALUES
                                ('2026-01-01T00:10:00.000000Z', 1, 'a'),
                                ('2026-01-01T00:20:00.000000Z', 2, 'b'),
                                ('2026-01-01T00:30:00.000000Z', 3, 'a')""",
                        """
                                INSERT INTO base (ts, x, g) VALUES
                                ('2026-01-01T01:10:00.000000Z', 10, 'a'),
                                ('2026-01-01T01:20:00.000000Z', 20, 'b')""",
                        """
                                ts\tx\trn
                                2026-01-01T00:10:00.000000Z\t1\t1.0
                                2026-01-01T00:20:00.000000Z\t2\t2.0
                                2026-01-01T00:30:00.000000Z\t3\t4.0
                                2026-01-01T01:10:00.000000Z\t10\t14.0
                                2026-01-01T01:20:00.000000Z\t20\t22.0
                                2026-01-01T02:10:00.000000Z\t100\t114.0
                                """
                );
                lagOverEvictedHour(
                        job,
                        "INSERT INTO base (ts, x, g) VALUES ('2026-01-01T01:15:00.000000Z', 15, 'b')",
                        LATE_HOUR0_INSERT,
                        "INSERT INTO base (ts, x, g) VALUES ('2026-01-01T02:30:00.000000Z', 1000, 'b')"
                );
            }
            assertBase(HOUR_TTL_BASE_AFTER);
            assertLv("""
                    ts\tx\trn
                    2026-01-01T00:10:00.000000Z\t1\t1.0
                    2026-01-01T00:20:00.000000Z\t2\t2.0
                    2026-01-01T00:30:00.000000Z\t3\t4.0
                    2026-01-01T01:10:00.000000Z\t10\t10.0
                    2026-01-01T01:15:00.000000Z\t15\t15.0
                    2026-01-01T01:20:00.000000Z\t20\t35.0
                    2026-01-01T02:10:00.000000Z\t100\t110.0
                    2026-01-01T02:30:00.000000Z\t1000\t1035.0
                    """);
            assertRepairOutcome("boundary rebuild", "removed output floor");
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testLateRowIntoEvictedHourKeepsEmittedRowsOverTheUnionRange() throws Exception {
        // Without the per-segment decomposition the repair plans the change set's union range from
        // the trigger. The open segment's residual has to agree with it.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_PER_SEGMENT_ENABLED, "false");
        assertLagOverEvictedHourKeepsEmittedRows(HOUR_TTL_BASE_DDL, DAILY_ANCHOR_VIEW, LATE_HOUR0_INSERT);
    }

    @Test
    public void testLateRowIntoEvictedHourKeepsEmittedRowsRestartBeforeRefresh() throws Exception {
        // The base applies the lagging pass before a restart, so the restarted view meets the
        // trigger, the late row and the eviction in its first refresh. A second restart restores
        // what the repair published.
        assertMemoryLeak(() -> {
            setCurrentMicros(ts("2026-01-01T00:00:00.000000Z"));
            createBaseAndView(HOUR_TTL_BASE_DDL, "NOW", DAILY_ANCHOR_VIEW);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                emitAndEvictHour0(job, HOUR0_INSERT, HOUR1_INSERT, HOUR_TTL_EMITTED);
                setCurrentMicros(ts("2026-01-01T02:30:00.000000Z"));
                execute(HOUR1_TRIGGER);
                execute(LATE_HOUR0_INSERT);
                execute(HOUR2_IN_ORDER_INSERT);
                drainWalQueue();
            }
            assertBase(HOUR_TTL_BASE_AFTER);
            restartAndRefresh();
            assertLv(HOUR_TTL_KEPT);
            assertRepairOutcome("boundary rebuild", "removed output floor");
            assertViewActive();

            restartAndRefresh();
            assertLv(HOUR_TTL_KEPT);
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testLateRowIntoEvictedHourKeepsEmittedRowsResume() throws Exception {
        // The first commit holds 00:10 alone and refreshes on its own, which seals a root there,
        // under the late row, so the plan prices a resume from it. A resume replaces from the row
        // above its root, below the rows the eviction of hour 0 froze, so the plan falls back to the
        // boundary rebuild.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> {
            setCurrentMicros(ts("2026-01-01T00:00:00.000000Z"));
            createBaseAndView(HOUR_TTL_BASE_DDL, "NOW", DAILY_ANCHOR_VIEW);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                setCurrentMicros(ts("2026-01-01T00:10:00.000000Z"));
                execute("INSERT INTO base (ts, x, g) VALUES ('2026-01-01T00:10:00.000000Z', 1, 'a')");
                refreshAll(job);
                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(instance);
                Assert.assertEquals(ts("2026-01-01T00:10:00.000000Z"), snapshotCheckpointLadder(instance).getQuick(0));
                emitAndEvictHour0(
                        job,
                        """
                                INSERT INTO base (ts, x, g) VALUES
                                ('2026-01-01T00:20:00.000000Z', 2, 'a'),
                                ('2026-01-01T00:30:00.000000Z', 3, 'a')""",
                        HOUR1_INSERT,
                        HOUR_TTL_EMITTED
                );
                lagOverEvictedHour(job, HOUR1_TRIGGER, LATE_HOUR0_INSERT, HOUR2_IN_ORDER_INSERT);
            }
            assertBase(HOUR_TTL_BASE_AFTER);
            assertLv(HOUR_TTL_KEPT);
            assertRepairOutcome("boundary rebuild", "removed output floor");
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testLateRowIntoEvictedHourKeepsEmittedRowsStartFromBetweenFrozenRows() throws Exception {
        // START FROM 00:12 sits between the rows of hour 0, below the late row, so the view's
        // boundary clamps neither the late row nor the trigger.
        assertMemoryLeak(() -> {
            setCurrentMicros(ts("2026-01-01T00:00:00.000000Z"));
            createBaseAndView(HOUR_TTL_BASE_DDL, "'2026-01-01T00:12:00.000000Z'", DAILY_ANCHOR_VIEW);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                emitAndEvictHour0(job, HOUR0_INSERT, HOUR1_INSERT, HOUR_TTL_EMITTED_FROM_0012);
                lagOverEvictedHour(job, HOUR1_TRIGGER, LATE_HOUR0_INSERT, HOUR2_IN_ORDER_INSERT);
            }
            assertBase(HOUR_TTL_BASE_AFTER);
            assertLv("""
                    ts\tx\trn
                    2026-01-01T00:20:00.000000Z\t2\t2.0
                    2026-01-01T00:30:00.000000Z\t3\t5.0
                    2026-01-01T01:10:00.000000Z\t10\t10.0
                    2026-01-01T01:15:00.000000Z\t15\t25.0
                    2026-01-01T01:20:00.000000Z\t20\t45.0
                    2026-01-01T02:10:00.000000Z\t100\t145.0
                    2026-01-01T02:30:00.000000Z\t1000\t1145.0
                    """);
            assertRepairOutcome("boundary rebuild", "removed output floor");
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testLateRowIntoEvictedHourKeepsEmittedRowsWithoutOpenSegmentKeyedReplay() throws Exception {
        // Without the open segment's keyed replay a trigger in the open segment plans the union range
        // from the trigger, as a repair did before the decomposition.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_OPEN_SEGMENT_KEYED_REPLAY_ENABLED, "false");
        assertLagOverEvictedHourKeepsEmittedRows(HOUR_TTL_BASE_DDL, DAILY_ANCHOR_VIEW, LATE_HOUR0_INSERT);
    }

    @Test
    public void testLateRowIntoEvictedHourOfOpenAnchorSegmentKeepsEmittedRows() throws Exception {
        // Every row from the start of the day sits in the view's open anchor segment, so the floor of
        // the change the repair re-reads is the late row, which the apply evicted again, below the
        // rows the eviction of hour 0 froze.
        assertMemoryLeak(() -> {
            setCurrentMicros(ts("2026-01-01T00:00:00.000000Z"));
            createBaseAndView(HOUR_TTL_BASE_DDL, "NOW", DAILY_ANCHOR_VIEW);
            final StringSink frozenRows = new StringSink();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                emitAndEvictHour0(job, HOUR0_INSERT, HOUR1_INSERT, HOUR_TTL_EMITTED);
                printSql("SELECT ts, x, rn FROM lv WHERE ts < '2026-01-01T01:10' ORDER BY ts", frozenRows);
                lagOverEvictedHour(job, HOUR1_TRIGGER, LATE_HOUR0_INSERT, HOUR2_IN_ORDER_INSERT);
            }
            assertBase(HOUR_TTL_BASE_AFTER);
            assertLv(HOUR_TTL_KEPT);
            assertRepairOutcome("boundary rebuild", "removed output floor");
            assertViewActive();
            // The rows below 01:10, the lower of the trigger and the lowest row the repair re-derives,
            // are the ones the view emitted, and the rows from there up are the daily sum over the base
            // as it stands.
            assertQuery("SELECT ts, x, rn FROM lv WHERE ts < '2026-01-01T01:10' ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(frozenRows.toString());
            assertSqlCursors(
                    "SELECT ts, x, sum(x) OVER (PARTITION BY g, timestamp_floor('1d', ts) ORDER BY ts) AS rn FROM base",
                    "SELECT ts, x, rn FROM lv WHERE ts >= '2026-01-01T01:10'"
            );

            // A restart restores what the repair published, and an in-order row continues the daily sum
            // the repair recomputed.
            engine.getLiveViewRegistry().clear();
            engine.buildViewGraphs();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                refreshAll(job);
                assertLv(HOUR_TTL_KEPT);
                execute("INSERT INTO base (ts, x, g) VALUES ('2026-01-01T02:40:00.000000Z', 10000, 'a')");
                refreshAll(job);
            }
            assertLv(HOUR_TTL_KEPT + "2026-01-01T02:40:00.000000Z\t10000\t11145.0\n");
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testLateRowIntoHourTheLaggingPassEvictsKeepsEmittedRows() throws Exception {
        // The clock holds at the view's creation until the lagging pass, so the base keeps hour 0
        // while the view emits it, and the apply of the pass's in-order row evicts hour 0, the late
        // row included.
        assertMemoryLeak(() -> {
            setCurrentMicros(ts("2026-01-01T00:00:00.000000Z"));
            createBaseAndView(HOUR_TTL_BASE_DDL, "NOW", DAILY_ANCHOR_VIEW);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute(HOUR0_INSERT);
                refreshAll(job);
                execute(HOUR1_INSERT);
                refreshAll(job);
                emit(job, HOUR2_INSERT, HOUR_TTL_EMITTED);
                assertBase("""
                        ts\tx
                        2026-01-01T00:10:00.000000Z\t1
                        2026-01-01T00:20:00.000000Z\t2
                        2026-01-01T00:30:00.000000Z\t3
                        2026-01-01T01:10:00.000000Z\t10
                        2026-01-01T01:20:00.000000Z\t20
                        2026-01-01T02:10:00.000000Z\t100
                        """);

                execute(HOUR1_TRIGGER);
                execute(LATE_HOUR0_INSERT);
                setCurrentMicros(ts("2026-01-01T02:30:00.000000Z"));
                execute(HOUR2_IN_ORDER_INSERT);
                refreshAll(job);
            }
            assertBase(HOUR_TTL_BASE_AFTER);
            assertLv(HOUR_TTL_KEPT);
            assertRepairOutcome("boundary rebuild", "removed output floor");
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testMidDrainFaultBehindALeadOverADroppedDayFlushesItBeforeTheRestore() throws Exception {
        // The drop of day 1 and the late row land ahead of the drain that fails. The restore that
        // recovers it would discard the lead, so the recovery flushes it first: the base no longer
        // holds day 1. The restore replays the base WAL up to the flushed point, and the late row's
        // repair finds the lead's rows stored, so they keep the values the view served.
        assertMidDrainFaultBehindALeadKeepsItsRows(BASE_DDL, true, DROP_DAY1, "", "");
    }

    @Test
    public void testMidDrainFaultBehindALeadThenAnEvictedDayKeepsTheLeadTheRestoreDiscarded() throws Exception {
        // The restore discards the lead, and the day-4 row evicts day 1 under TTL. The drain after
        // derives the discarded lead again in one pass and meets the late row with no lead held,
        // so only the restore's record of the discarded lead tells the check that the eviction
        // took rows readers have seen.
        assertMidDrainFaultBehindALeadKeepsItsRows(
                TTL_BASE_DDL,
                false,
                DAY4_ROW_EVICTING_DAY1_INSERT,
                "2026-01-04T00:00:01.000000Z\t41\n",
                "2026-01-04T00:00:01.000000Z\t41\t7\n"
        );
    }

    @Test
    public void testMidDrainFaultBehindALeadOverADroppedDayRecoversFromARecoveryFlushThatFailedAfterItsCommit() throws Exception {
        // The recovery from the mid-drain fault stores the lead, which holds rows of the day the
        // base dropped, and the open of the view's WAL writer for that flush fails, so the view
        // owes the recovery on the next turn. That turn's flush commits the lead, and both writes
        // of the view's state behind the commit fail. The commit settled the window-state debt,
        // but the runtime is still the one the failed pass fed the 00:05 row to, so the view owes
        // the recovery again, and the turn after restores the runtime at the flushed point and
        // counts every row once.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault("ts", "x", "g");
        assertMemoryLeak(fault.facade(), () -> {
            createBaseAndView(BASE_DDL, "10m", "NOW", COUNT_VIEW);
            setCurrentMicros(ts("2026-01-05T00:00:00.000000Z"));
            fault.of(engine.verifyTableName("base").getDirName());
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                serveEmittedRows(job, true);
                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                final long servedSeqTxn = instance.getLastProcessedSeqTxn();
                engine.clearWalWriterPool();
                fault.armViewWalOpen(instance.getLiveViewToken().getDirName());
                insertThreeAndFailTheThirdRead(job, fault, DROP_DAY1);
                Assert.assertTrue(fault.hasViewWalOpenFired());
                Assert.assertTrue(instance.isWindowStateDirty());
                Assert.assertEquals(servedSeqTxn, instance.getLastProcessedSeqTxn());
                Assert.assertEquals(6, instance.getLeadRowCount());

                fault.armViewStateOpens(2);
                advanceClockToNextRefreshPass();
                drainJob(job);
                Assert.assertTrue(fault.hasViewStateOpenFired());
                Assert.assertTrue(instance.isWindowStateDirty());
                Assert.assertEquals(0, instance.getLeadRowCount());
                Assert.assertTrue(instance.getLastProcessedSeqTxn() > servedSeqTxn);
                Assert.assertEquals(instance.getRefreshedUpToSeqTxn(), instance.getLastProcessedSeqTxn());
                Assert.assertEquals(0, instance.getCheckpointRuntimeRestores());
                assertLv(SERVED_COUNT + "2026-01-02T00:00:04.000000Z\t14\t7\n");

                refreshAll(job);
                Assert.assertEquals(1, instance.getCheckpointRuntimeRestores());
            }
            assertBase(BASE_DAY2_WITHOUT_TRIGGER + DAY2_IN_ORDER_ROWS);
            assertLv(SERVED_COUNT + """
                    2026-01-02T00:00:04.000000Z\t14\t7
                    2026-01-02T00:00:05.000000Z\t15\t8
                    2026-01-02T00:00:06.000000Z\t16\t9
                    """);
            assertViewActiveAfterFaults(2);
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testMidDrainFaultBehindALeadOverADroppedDayRetriesARecoveryFlushThatFailed() throws Exception {
        // The recovery from the mid-drain fault stores the lead, which holds rows of the day the
        // base dropped, and the open of the view's WAL writer for that flush fails. The lead stays
        // published, nothing restores, and the view owes the recovery, which the next turn runs
        // again: it stores the lead and restores, and the view ends as when the flush does not
        // fail. A failed recovery faults no turn of its own.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault("ts", "x", "g");
        assertMemoryLeak(fault.facade(), () -> {
            createBaseAndView(BASE_DDL, "10m", "NOW", COUNT_VIEW);
            setCurrentMicros(ts("2026-01-05T00:00:00.000000Z"));
            fault.of(engine.verifyTableName("base").getDirName());
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                serveEmittedRows(job, true);
                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                final long servedSeqTxn = instance.getLastProcessedSeqTxn();
                engine.clearWalWriterPool();
                fault.armViewWalOpen(instance.getLiveViewToken().getDirName());
                insertThreeAndFailTheThirdRead(job, fault, DROP_DAY1, TRIGGER);
                Assert.assertTrue(fault.hasViewWalOpenFired());
                Assert.assertTrue(instance.isWindowStateDirty());
                Assert.assertEquals(servedSeqTxn, instance.getLastProcessedSeqTxn());
                Assert.assertEquals(0, instance.getCheckpointRuntimeRestores());
                // The lead holds EMITTED_ROWS and the row of the first in-order commit, which
                // drained on its own ahead of the failed pass.
                Assert.assertEquals(6, instance.getLeadRowCount());
                assertLv(SERVED_COUNT + "2026-01-02T00:00:04.000000Z\t14\t7\n");
                refreshAll(job);
                Assert.assertEquals(1, instance.getCheckpointRuntimeRestores());
            }
            assertBase(BASE_DAY2 + DAY2_IN_ORDER_ROWS);
            assertLv(SERVED_DAY1_REDERIVED_DAY2 + """
                    2026-01-02T00:00:04.000000Z\t14\t4
                    2026-01-02T00:00:05.000000Z\t15\t5
                    2026-01-02T00:00:06.000000Z\t16\t6
                    """);
            assertSqlCursors(
                    "SELECT * FROM (" + COUNT_VIEW + ") WHERE ts >= '2026-01-02T00:00:01.000000Z'",
                    "lv WHERE ts >= '2026-01-02T00:00:01.000000Z'"
            );
            assertViewActiveAfterFaults(1);
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testMidDrainFaultBehindALeadThenADropAheadOfAFailedRestoreRetriesARebuildFlushThatFailed() throws Exception {
        // As testMidDrainFaultBehindALeadThenADropAheadOfAFailedRestoreStopsTheViewWithItsRows,
        // and the open of the view's WAL writer fails for the flush of the rebuild the recovery
        // falls back to. The rebuild releases the snapshot it pinned, the lead stays published,
        // and the view owes the recovery, which the next turn runs again: it finds the drop ahead
        // of the restore, stores the lead and restores, so the view keeps the values it served.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault("ts", "x", "g");
        assertMemoryLeak(fault.facade(), () -> {
            createBaseAndView(BASE_DDL, "10m", "NOW", COUNT_VIEW);
            setCurrentMicros(ts("2026-01-05T00:00:00.000000Z"));
            fault.of(engine.verifyTableName("base").getDirName());
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                serveLeadAboveADay0Row(job);
                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                final long servedSeqTxn = instance.getLastProcessedSeqTxn();
                final AtomicBoolean isDropped = new AtomicBoolean();
                fault.armRuntimeRestore(() -> {
                    executeUnchecked(DROP_DAY1);
                    drainWalQueue();
                    isDropped.set(true);
                });
                fault.armTimelineOpen();
                engine.clearWalWriterPool();
                fault.armViewWalOpen(instance.getLiveViewToken().getDirName());
                insertThreeAndFailTheThirdRead(job, fault);
                Assert.assertTrue(isDropped.get());
                Assert.assertEquals(1, fault.getTimelineOpenFailures());
                Assert.assertTrue(fault.hasViewWalOpenFired());
                Assert.assertTrue(instance.isWindowStateDirty());
                Assert.assertFalse(instance.isCheckpointRecoveryBlocked());
                Assert.assertEquals(servedSeqTxn, instance.getLastProcessedSeqTxn());
                Assert.assertEquals(6, instance.getLeadRowCount());
                assertLv(SERVED_ABOVE_DAY0 + "2026-01-02T00:00:04.000000Z\t14\t7\n");
                refreshAll(job);
                Assert.assertEquals(1, instance.getCheckpointRuntimeRestores());
            }
            assertBase("""
                    ts\tx
                    2025-12-31T00:00:00.000000Z\t7
                    2026-01-02T00:00:01.000000Z\t11
                    2026-01-02T00:00:03.000000Z\t13
                    """ + DAY2_IN_ORDER_ROWS);
            assertLv(SERVED_ABOVE_DAY0 + """
                    2026-01-02T00:00:04.000000Z\t14\t7
                    2026-01-02T00:00:05.000000Z\t15\t8
                    2026-01-02T00:00:06.000000Z\t16\t9
                    """);
            assertViewActiveAfterFaults(1);
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testMidDrainFaultBehindALeadThenADropAheadOfAFailedRestoreStopsTheViewWithItsRows() throws Exception {
        // The recovery from the mid-drain fault finds the base holding every row of the lead, and
        // the drop of day 1 lands right after, ahead of the restore, which discards the lead and
        // then cannot open the timeline. The lead goes back to the view, since the restore changed
        // neither the view's table nor what readers see, and the rebuild the recovery falls back to
        // finds the drop. It stores the lead, and its restatement guard refuses to take the rows of
        // the dropped day away, so the view stops with the values it served.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault("ts", "x", "g");
        assertMemoryLeak(fault.facade(), () -> {
            createBaseAndView(BASE_DDL, "10m", "NOW", COUNT_VIEW);
            setCurrentMicros(ts("2026-01-05T00:00:00.000000Z"));
            fault.of(engine.verifyTableName("base").getDirName());
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                serveLeadAboveADay0Row(job);
                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                final AtomicBoolean isDropped = new AtomicBoolean();
                fault.armRuntimeRestore(() -> {
                    executeUnchecked(DROP_DAY1);
                    drainWalQueue();
                    isDropped.set(true);
                });
                fault.armTimelineOpen();
                insertThreeAndFailTheThirdRead(job, fault);
                Assert.assertTrue(isDropped.get());
                Assert.assertEquals(1, fault.getTimelineOpenFailures());
                Assert.assertTrue(instance.isCheckpointRecoveryBlocked());
                Assert.assertEquals(0, instance.getLeadRowCount());
                refreshAll(job);
            }
            assertBase("""
                    ts\tx
                    2025-12-31T00:00:00.000000Z\t7
                    2026-01-02T00:00:01.000000Z\t11
                    2026-01-02T00:00:03.000000Z\t13
                    """ + DAY2_IN_ORDER_ROWS);
            assertLv(SERVED_ABOVE_DAY0 + "2026-01-02T00:00:04.000000Z\t14\t7\n");
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testMidDrainFaultBehindALeadThenADroppedDayKeepsTheLeadTheRestoreDiscarded() throws Exception {
        // A late row and the drop of day 1 land after the restore, which discarded the lead. The
        // drain after it derives the lead's rows again from the base WAL and meets the late row
        // before it has published them. Readers saw those rows, and the base no longer holds day 1,
        // so the drain stops before the late row as it does behind a published lead and flushes
        // them: the repair finds them stored, and they keep the values the view served.
        assertMidDrainFaultBehindALeadKeepsItsRows(BASE_DDL, false, DROP_DAY1, "", "");
    }

    @Test
    public void testMidDrainFaultBehindALeadOverADroppedDayStopsTheViewWithItsRows() throws Exception {
        // The lead walks past the drop of its own day 1, and the restore after a mid-drain fault
        // cannot open the timeline, so the recovery rebuilds the view from the applied base. The
        // view stores its 2025-12-31 row alone, which the base keeps. The recovery flushes the lead
        // first, and the rebuild treats its rows as it treats every stored row: rebuilding would
        // take the rows of the dropped day away, so the restatement guard refuses, and the view
        // stops with the values it served.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault("ts", "x", "g");
        assertMemoryLeak(fault.facade(), () -> {
            createBaseAndView(BASE_DDL, "10m", "NOW", COUNT_VIEW);
            setCurrentMicros(ts("2026-01-05T00:00:00.000000Z"));
            fault.of(engine.verifyTableName("base").getDirName());
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                serveLeadAboveADay0Row(job);
                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                execute(DROP_DAY1);
                drainWalQueue();
                drainJob(job);
                Assert.assertEquals(5, instance.getLeadRowCount());
                fault.armTimelineOpen();
                insertThreeAndFailTheThirdRead(job, fault);
                Assert.assertTrue(instance.isCheckpointRecoveryBlocked());
                Assert.assertEquals(0, instance.getLeadRowCount());
            }
            assertBase("""
                    ts\tx
                    2025-12-31T00:00:00.000000Z\t7
                    2026-01-02T00:00:01.000000Z\t11
                    2026-01-02T00:00:03.000000Z\t13
                    """ + DAY2_IN_ORDER_ROWS);
            assertLv(SERVED_ABOVE_DAY0 + "2026-01-02T00:00:04.000000Z\t14\t7\n");
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testRebuildBehindALeadTheBaseHasNotAppliedStoresItAndWaitsForTheApply() throws Exception {
        // The lead drains commits from the base WAL ahead of the apply, and a drain of two more
        // fails. The restore declines without a timeline, and the drop of day 1 reaches the base
        // WAL right then, so the rebuild the recovery falls back to finds it over the snapshot it
        // pinned, below the lead's top, and stores the lead. The rebuild can no longer read that
        // snapshot, which lacks commits the view's table now holds the output of, so it waits for
        // the base to apply them. Once it has, the rebuild would take the rows of the dropped day
        // away, so its restatement guard refuses, and the view stops with the values it served.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault("ts", "x", "g");
        assertMemoryLeak(fault.facade(), () -> {
            createBaseAndView(BASE_DDL, "10m", "NOW", COUNT_VIEW);
            setCurrentMicros(ts("2026-01-05T00:00:00.000000Z"));
            fault.of(engine.verifyTableName("base").getDirName());
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                serveLeadAboveADay0Row(job);
                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                final SeqTxnTracker baseTracker = engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("base"));
                final long appliedSeqTxn = baseTracker.getWriterTxn();
                Assert.assertEquals(appliedSeqTxn, instance.getRefreshedUpToSeqTxn());
                removeTimeline(instance);
                // As insertThreeAndFailTheThirdRead, with the base applying none of the commits:
                // the view drains the 00:04 row alone, from the base WAL, into the lead.
                execute(DAY2_IN_ORDER_INSERT);
                execute("INSERT INTO base (ts, x) VALUES ('2026-01-02T00:00:05.000000Z', 15)");
                execute("INSERT INTO base (ts, x) VALUES ('2026-01-02T00:00:06.000000Z', 16)");
                fault.armRuntimeRestore(() -> executeUnchecked(DROP_DAY1));
                fault.arm(2);
                drainJob(job);
                Assert.assertTrue(fault.hasFired());
                Assert.assertEquals(appliedSeqTxn, baseTracker.getWriterTxn());
                Assert.assertTrue(instance.isCheckpointRebuildDeferred());
                Assert.assertTrue(instance.isWindowStateDirty());
                Assert.assertEquals(0, instance.getLeadRowCount());
                Assert.assertEquals(appliedSeqTxn + 1, instance.getLastProcessedSeqTxn());
                assertLv(SERVED_ABOVE_DAY0 + "2026-01-02T00:00:04.000000Z\t14\t7\n");
                refreshAll(job);
                Assert.assertTrue(instance.isCheckpointRecoveryBlocked());
            }
            assertBase("""
                    ts\tx
                    2025-12-31T00:00:00.000000Z\t7
                    2026-01-02T00:00:01.000000Z\t11
                    2026-01-02T00:00:03.000000Z\t13
                    """ + DAY2_IN_ORDER_ROWS);
            assertLv(SERVED_ABOVE_DAY0 + "2026-01-02T00:00:04.000000Z\t14\t7\n");
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testRederiveAfterWalLossBehindALeadOverADroppedDayStopsTheViewWithItsRows() throws Exception {
        // The base loses the WAL the view still has to read, after it dropped day 1 of the lead,
        // so the view re-derives from the applied base. It stores its 2025-12-31 row alone, which
        // the base keeps. The re-derive flushes the lead first, and treats its rows as it treats
        // every stored row: re-deriving would take the rows of the dropped day away, so the
        // restatement guard refuses, and the view stops with the values it served.
        assertMemoryLeak(() -> {
            createBaseAndView(BASE_DDL, "10m", "NOW", COUNT_VIEW);
            setCurrentMicros(ts("2026-01-05T00:00:00.000000Z"));
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                serveLeadAboveADay0Row(job);
                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                execute(DROP_DAY1);
                execute(DAY2_IN_ORDER_INSERT);
                drainWalQueue();
                engine.releaseInactive();
                try (Path path = new Path()) {
                    path.of(engine.getConfiguration().getDbRoot()).concat(engine.verifyTableName("base")).concat(WalUtils.WAL_NAME_BASE + "1");
                    Assert.assertTrue(engine.getConfiguration().getFilesFacade().rmdir(path));
                }
                drainJobThroughRetryBackoff(job);
                Assert.assertTrue(instance.isCheckpointRecoveryBlocked());
                Assert.assertFalse(instance.isInvalid());
                Assert.assertEquals(0, instance.getLeadRowCount());
            }
            assertBase("""
                    ts\tx
                    2025-12-31T00:00:00.000000Z\t7
                    2026-01-02T00:00:01.000000Z\t11
                    2026-01-02T00:00:03.000000Z\t13
                    2026-01-02T00:00:04.000000Z\t14
                    """);
            assertLv(SERVED_ABOVE_DAY0);
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testReplaceCommitThenTtlEvictionKeepsEmittedRows() throws Exception {
        // The replace commit deletes the base row at day-1 00:00:01, then the apply of the
        // day-4 row evicts the rest of day 1. The query starts above the replace commit's range:
        // this test is about the rows the eviction froze.
        assertMemoryLeak(() -> {
            createBaseAndView(TTL_BASE_DDL, "NOW", COUNT_VIEW);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                emit(job, EMITTED_ROWS, EMITTED_COUNT);
                execute(TRIGGER);
                pureDelete("2026-01-01T00:00:00.000000Z", "2026-01-01T00:00:02.000000Z");
                insertRowEvictingDay1();
                refreshAll(job);
            }
            assertBase(BASE_DAY2 + "2026-01-04T00:00:01.000000Z\t41\n");
            assertQuery("SELECT ts, x, rn FROM lv WHERE ts >= '2026-01-01T00:00:02' ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tx\trn
                            2026-01-01T00:00:03.000000Z\t3\t2
                            2026-01-01T00:00:05.000000Z\t5\t3
                            2026-01-02T00:00:01.000000Z\t11\t1
                            2026-01-02T00:00:02.000000Z\t12\t2
                            2026-01-02T00:00:03.000000Z\t13\t3
                            2026-01-04T00:00:01.000000Z\t41\t4
                            """);
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testReplaceCommitAheadOfTheTriggerConvergesServedRows() throws Exception {
        // A replace commit is a change to the base rather than a removal, so the view follows it:
        // the rows at 03 and 05 go whether the lead held them or not, and every row equals the
        // view's query over the base.
        final String converged = """
                ts\tx\trn
                2026-01-01T00:00:00.000000Z\t7\t1
                2026-01-01T00:00:01.000000Z\t1\t2
                2026-01-02T00:00:01.000000Z\t11\t3
                2026-01-02T00:00:02.000000Z\t12\t4
                2026-01-02T00:00:03.000000Z\t13\t5
                """;
        assertRemovalAroundTheTriggerKeepsServedRows(
                BASE_DDL,
                job -> {
                    execute(TRIGGER);
                    pureDelete("2026-01-01T00:00:02.000000Z", "2026-01-01T00:00:06.000000Z");
                },
                """
                        ts\tx
                        2026-01-01T00:00:00.000000Z\t7
                        2026-01-01T00:00:01.000000Z\t1
                        2026-01-02T00:00:01.000000Z\t11
                        2026-01-02T00:00:02.000000Z\t12
                        2026-01-02T00:00:03.000000Z\t13
                        """,
                converged,
                converged,
                "2026-01-01"
        );
    }

    @Test
    public void testReplaceCommitOverADedupBaseConvergesStoredRows() throws Exception {
        // The coupled refresh over a deduplicating base repairs from the applied base. A replace
        // commit is a change to the base rather than a removal, there as on the lead path, so the
        // view follows it below the rows it stored and equals its query over the base.
        assertMemoryLeak(() -> {
            createBaseAndView(BASE_DDL + " DEDUP UPSERT KEYS(ts)", "10m", "NOW", COUNT_VIEW);
            setCurrentMicros(ts("2026-01-05T00:00:00.000000Z"));
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                serveEmittedRows(job, false);
                pureDelete("2026-01-01T00:00:00.000000Z", "2026-01-01T00:00:04.000000Z");
                setCurrentMicros(ts("2026-01-05T00:22:00.000000Z"));
                refreshAll(job);
            }
            assertBase("""
                    ts\tx
                    2026-01-01T00:00:05.000000Z\t5
                    2026-01-02T00:00:01.000000Z\t11
                    2026-01-02T00:00:03.000000Z\t13
                    """);
            assertLv("""
                    ts\tx\trn
                    2026-01-01T00:00:05.000000Z\t5\t1
                    2026-01-02T00:00:01.000000Z\t11\t2
                    2026-01-02T00:00:03.000000Z\t13\t3
                    """);
            assertSqlCursors(COUNT_VIEW, "lv");
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testResumeWalSkipOverADedupBaseFollowsTheAppliedBase() throws Exception {
        // A view over a deduplicating base refreshes from the raw WAL only over a range the apply
        // proved equal to it. The base never applies the skipped commit, and the view never served
        // its rows, so the view follows the applied base.
        assertMemoryLeak(() -> {
            createBaseAndView(BASE_DDL + " DEDUP UPSERT KEYS(ts)", "10m", "NOW", COUNT_VIEW);
            setCurrentMicros(ts("2026-01-05T00:00:00.000000Z"));
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO base (ts, x) VALUES ('2026-01-01T00:00:00.000000Z', 7)");
                refreshAll(job);
                execute("ALTER TABLE base SUSPEND WAL");
                execute(EMITTED_ROWS);
                execute(DAY2_IN_ORDER_INSERT);
                execute("ALTER TABLE base RESUME WAL FROM TXN 3");
                setCurrentMicros(ts("2026-01-05T00:11:00.000000Z"));
                refreshAll(job);
            }
            assertBase("""
                    ts\tx
                    2026-01-01T00:00:00.000000Z\t7
                    2026-01-02T00:00:04.000000Z\t14
                    """);
            assertLv("""
                    ts\tx\trn
                    2026-01-01T00:00:00.000000Z\t7\t1
                    2026-01-02T00:00:04.000000Z\t14\t2
                    """);
            assertSqlCursors(COUNT_VIEW, "lv");
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testResumeWalSkipAboveAKeptBaseRowRederivesTheViewOverTheBase() throws Exception {
        // RESUME WAL FROM TXN skips the commit of the lead's rows, which all sit above the 00:00
        // row the base keeps. A skip removes base rows as DROP PARTITION does: the view flushes
        // the lead before the repair of the late row, and the repair re-derives the view from the
        // lowest row it re-derives, 00:00, which takes the skipped rows away, as it does those of
        // a dropped day above a kept one. The view equals its query over the base.
        assertMemoryLeak(() -> {
            createBaseAndView(BASE_DDL, "10m", "NOW", COUNT_VIEW);
            setCurrentMicros(ts("2026-01-05T00:00:00.000000Z"));
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO base (ts, x) VALUES ('2026-01-01T00:00:00.000000Z', 7)");
                refreshAll(job);
                execute("ALTER TABLE base SUSPEND WAL");
                execute(EMITTED_ROWS);
                drainWalQueue();
                drainJob(job);
                assertLv(SERVED_COUNT);
                Assert.assertEquals(5, engine.getLiveViewRegistry().getViewInstance("lv").getLeadRowCount());
                execute(TRIGGER);
                execute("ALTER TABLE base RESUME WAL FROM TXN 3");
                refreshAll(job);
            }
            assertBase("""
                    ts\tx
                    2026-01-01T00:00:00.000000Z\t7
                    2026-01-02T00:00:02.000000Z\t12
                    """);
            assertLv("""
                    ts\tx\trn
                    2026-01-01T00:00:00.000000Z\t7\t1
                    2026-01-02T00:00:02.000000Z\t12\t2
                    """);
            assertSqlCursors(COUNT_VIEW, "lv");
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testResumeWalSkippingTheCommitOfALeadKeepsItsRows() throws Exception {
        // The view drains the 00:00 row and EMITTED_ROWS from the base WAL while the base is
        // suspended. It stores the first and holds the rest in its lead, and RESUME WAL FROM TXN
        // skips both commits, so the base never holds a row the view served. A skip removes base
        // rows as DROP PARTITION does: the view flushes the lead before the repair of the late
        // row, the rows below the late row keep their served values, and the rows from it up
        // equal the view's query over the base, which holds the late row alone. 00:03 of day 2
        // sits above it, so the repair takes it away.
        assertMemoryLeak(() -> {
            createBaseAndView(BASE_DDL, "10m", "NOW", COUNT_VIEW);
            setCurrentMicros(ts("2026-01-05T00:00:00.000000Z"));
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("ALTER TABLE base SUSPEND WAL");
                execute("INSERT INTO base (ts, x) VALUES ('2026-01-01T00:00:00.000000Z', 7)");
                drainWalQueue();
                drainJob(job);
                execute(EMITTED_ROWS);
                drainWalQueue();
                drainJob(job);
                assertLv(SERVED_COUNT);
                Assert.assertEquals(5, engine.getLiveViewRegistry().getViewInstance("lv").getLeadRowCount());
                execute(TRIGGER);
                execute("ALTER TABLE base RESUME WAL FROM TXN 3");
                refreshAll(job);
            }
            assertBase("""
                    ts\tx
                    2026-01-02T00:00:02.000000Z\t12
                    """);
            assertLv("""
                    ts\tx\trn
                    2026-01-01T00:00:00.000000Z\t7\t1
                    2026-01-01T00:00:01.000000Z\t1\t2
                    2026-01-01T00:00:03.000000Z\t3\t3
                    2026-01-01T00:00:05.000000Z\t5\t4
                    2026-01-02T00:00:01.000000Z\t11\t5
                    2026-01-02T00:00:02.000000Z\t12\t1
                    """);
            assertSqlCursors(
                    "SELECT * FROM (" + COUNT_VIEW + ") WHERE ts >= '2026-01-02T00:00:02.000000Z'",
                    "lv WHERE ts >= '2026-01-02T00:00:02.000000Z'"
            );
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testTriggerRowIntoEvictedHourKeepsEmittedRowsBelowIt() throws Exception {
        // The trigger itself lands in the evicted hour at 00:25, above the late row at 00:15, and the
        // apply evicts both. The rows below the trigger keep their emitted values. 00:30 sits above
        // it, and the base no longer holds the row the view emitted it for, so the repair deletes it.
        assertMemoryLeak(() -> {
            setCurrentMicros(ts("2026-01-01T00:00:00.000000Z"));
            createBaseAndView(HOUR_TTL_BASE_DDL, "NOW", DAILY_ANCHOR_VIEW);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                emitAndEvictHour0(job, HOUR0_INSERT, HOUR1_INSERT, HOUR_TTL_EMITTED);
                lagOverEvictedHour(
                        job,
                        "INSERT INTO base (ts, x, g) VALUES ('2026-01-01T00:25:00.000000Z', 15, 'a')",
                        LATE_HOUR0_INSERT,
                        HOUR2_IN_ORDER_INSERT
                );
            }
            assertBase("""
                    ts\tx
                    2026-01-01T01:10:00.000000Z\t10
                    2026-01-01T01:20:00.000000Z\t20
                    2026-01-01T02:10:00.000000Z\t100
                    2026-01-01T02:30:00.000000Z\t1000
                    """);
            assertLv("""
                    ts\tx\trn
                    2026-01-01T00:10:00.000000Z\t1\t1.0
                    2026-01-01T00:20:00.000000Z\t2\t3.0
                    2026-01-01T01:10:00.000000Z\t10\t10.0
                    2026-01-01T01:20:00.000000Z\t20\t30.0
                    2026-01-01T02:10:00.000000Z\t100\t130.0
                    2026-01-01T02:30:00.000000Z\t1000\t1130.0
                    """);
            assertRepairOutcome("boundary rebuild", "removed output floor");
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testTriggerStraddlingStartFromKeepsFrozenRowsOverADedupBase() throws Exception {
        // A deduplicating base refreshes from the applied base, which places the trigger by the
        // same rule as the raw-WAL drain: the repair keeps the rows the drop froze below the
        // trigger's row at day-2 00:00:02 and re-derives day 2 from the base.
        assertDedupBaseTriggerAroundStartFrom(
                """
                        INSERT INTO base (ts, x) VALUES
                        ('2026-01-01T00:00:01.000000Z', 1),
                        ('2026-01-02T00:00:02.000000Z', 12)""",
                """
                        ts\tx
                        2026-01-01T00:00:01.000000Z\t1
                        2026-01-02T00:00:01.000000Z\t11
                        2026-01-02T00:00:02.000000Z\t12
                        2026-01-02T00:00:03.000000Z\t13
                        """,
                """
                        ts\tx\trn
                        2026-01-01T00:00:03.000000Z\t3\t1
                        2026-01-01T00:00:05.000000Z\t5\t2
                        2026-01-02T00:00:01.000000Z\t11\t1
                        2026-01-02T00:00:02.000000Z\t12\t2
                        2026-01-02T00:00:03.000000Z\t13\t3
                        """,
                "2026-01-02"
        );
    }

    @Test
    public void testTriggerStraddlingStartFromKeepsTheFrozenRowBelowItsLowestViewRow() throws Exception {
        assertTriggerBelowStartFrom(true, STRADDLING_TRIGGER, STRADDLING_TRIGGER_LV, "2026-01-01T00:25:00.000000Z");
    }

    @Test
    public void testTriggerStraddlingStartFromKeepsTheFrozenRowBelowItsLowestViewRowOverTheUnionRange() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_PER_SEGMENT_ENABLED, "false");
        assertTriggerBelowStartFrom(true, STRADDLING_TRIGGER, STRADDLING_TRIGGER_LV, "2026-01-01T00:25:00.000000Z");
    }

    @Test
    public void testTriggerStraddlingStartFromKeepsTheFrozenRowBelowItsLowestViewRowOverTheUnionRangeWithoutALead() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_PER_SEGMENT_ENABLED, "false");
        assertTriggerBelowStartFrom(false, STRADDLING_TRIGGER, STRADDLING_TRIGGER_LV, "2026-01-01T00:25:00.000000Z");
    }

    @Test
    public void testTriggerStraddlingStartFromKeepsTheFrozenRowBelowItsLowestViewRowWithoutALead() throws Exception {
        assertTriggerBelowStartFrom(false, STRADDLING_TRIGGER, STRADDLING_TRIGGER_LV, "2026-01-01T00:25:00.000000Z");
    }

    @Test
    public void testTriggerWhollyBelowStartFromKeepsEveryEmittedRow() throws Exception {
        assertTriggerBelowStartFrom(true, SUB_START_FROM_TRIGGER, SUB_START_FROM_TRIGGER_LV, null);
    }

    @Test
    public void testTriggerWhollyBelowStartFromKeepsEveryEmittedRowOverADedupBase() throws Exception {
        assertDedupBaseTriggerAroundStartFrom(
                "INSERT INTO base (ts, x) VALUES ('2026-01-01T00:00:01.000000Z', 1)",
                """
                        ts\tx
                        2026-01-01T00:00:01.000000Z\t1
                        2026-01-02T00:00:01.000000Z\t11
                        2026-01-02T00:00:03.000000Z\t13
                        """,
                """
                        ts\tx\trn
                        2026-01-01T00:00:03.000000Z\t3\t1
                        2026-01-01T00:00:05.000000Z\t5\t2
                        2026-01-02T00:00:01.000000Z\t11\t3
                        2026-01-02T00:00:03.000000Z\t13\t4
                        """,
                null
        );
    }

    @Test
    public void testTriggerWhollyBelowStartFromKeepsEveryEmittedRowOverTheUnionRange() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_PER_SEGMENT_ENABLED, "false");
        assertTriggerBelowStartFrom(false, SUB_START_FROM_TRIGGER, SUB_START_FROM_TRIGGER_LV, null);
    }

    @Test
    public void testTriggerWhollyBelowStartFromKeepsEveryEmittedRowWithoutALead() throws Exception {
        assertTriggerBelowStartFrom(false, SUB_START_FROM_TRIGGER, SUB_START_FROM_TRIGGER_LV, null);
    }

    @Test
    public void testTruncateAfterTheRebuildSettledTheLeadKeepsItsRows() throws Exception {
        assertRemovalAfterTheRebuildSettledTheLeadKeepsItsRows(BASE_DDL, "TRUNCATE TABLE base", "ts\tx\n", "");
    }

    @Test
    public void testTruncateAheadOfTheTriggerKeepsServedRowsBelowIt() throws Exception {
        assertRemovalAroundTheTriggerKeepsServedRows(
                BASE_DDL,
                job -> {
                    execute(TRIGGER);
                    execute("TRUNCATE TABLE base");
                },
                "ts\tx\n",
                """
                        ts\tx\trn
                        2026-01-01T00:00:00.000000Z\t7\t1
                        2026-01-01T00:00:01.000000Z\t1\t2
                        2026-01-01T00:00:03.000000Z\t3\t3
                        2026-01-01T00:00:05.000000Z\t5\t4
                        2026-01-02T00:00:01.000000Z\t11\t5
                        """,
                """
                        ts\tx\trn
                        2026-01-01T00:00:00.000000Z\t7\t1
                        """,
                "2026-01-02T00:00:02"
        );
    }

    @Test
    public void testTtlEvictionAfterTheRebuildSettledTheLeadKeepsItsRows() throws Exception {
        // The day-4 row evicts the stored day-0 row along with day 1, and the view serves it from
        // a lead of its own once the rebuild stored the rest.
        assertRemovalAfterTheRebuildSettledTheLeadKeepsItsRows(
                TTL_BASE_DDL,
                DAY4_ROW_EVICTING_DAY1_INSERT,
                """
                        ts\tx
                        2026-01-02T00:00:01.000000Z\t11
                        2026-01-02T00:00:03.000000Z\t13
                        """ + DAY2_IN_ORDER_ROWS + "2026-01-04T00:00:01.000000Z\t41\n",
                "2026-01-04T00:00:01.000000Z\t41\t10\n"
        );
    }

    @Test
    public void testTtlEvictionAheadOfTheTriggerKeepsServedRows() throws Exception {
        // The day-4 row's apply evicts day 1, which ends more than 2 days before it. After a
        // restart lost the lead, the view's only root stands on its durable 00:00 row, and the
        // repair resumes from it: the count goes on from that row over the rows the base still
        // holds, as a resume over a day the base lost does (OWED_ROOT_ROWS in
        // LiveViewCheckpointLogicalRetentionTest).
        assertRemovalAroundTheTriggerKeepsServedRows(
                TTL_BASE_DDL,
                job -> {
                    execute(TRIGGER);
                    execute("INSERT INTO base (ts, x) VALUES ('2026-01-04T00:00:01.000000Z', 41)");
                },
                BASE_DAY2 + "2026-01-04T00:00:01.000000Z\t41\n",
                SERVED_DAY1_REDERIVED_DAY2 + "2026-01-04T00:00:01.000000Z\t41\t4\n",
                """
                        ts\tx\trn
                        2026-01-01T00:00:00.000000Z\t7\t1
                        2026-01-02T00:00:01.000000Z\t11\t2
                        2026-01-02T00:00:02.000000Z\t12\t3
                        2026-01-02T00:00:03.000000Z\t13\t4
                        2026-01-04T00:00:01.000000Z\t41\t5
                        """,
                "2026-01-02",
                null
        );
    }

    @Test
    public void testTruncateThenFilteredLateInsertKeepsEmittedRowsBelowTrigger() throws Exception {
        // The late row re-creates the truncated base, but the view's filter rejects it, so the
        // repair re-derives no row at all.
        assertMemoryLeak(() -> {
            createBaseAndView(BASE_DDL, "NOW", COUNT_VIEW + " WHERE x < 100");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                emit(job, EMITTED_ROWS, EMITTED_COUNT);
                execute(TRIGGER);
                execute("TRUNCATE TABLE base");
                execute(FILTERED_DAY1_INSERT);
                refreshAll(job);
            }
            assertBase("""
                    ts\tx
                    2026-01-01T00:00:02.000000Z\t100
                    """);
            assertLvBelowTrigger("""
                    ts\tx\trn
                    2026-01-01T00:00:01.000000Z\t1\t1
                    2026-01-01T00:00:03.000000Z\t3\t2
                    2026-01-01T00:00:05.000000Z\t5\t3
                    2026-01-02T00:00:01.000000Z\t11\t4
                    """);
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    // execute() for an action a hook or a fault runs, which may throw no checked exception.
    private static void executeUnchecked(String sql) {
        try {
            execute(sql);
        } catch (SqlException e) {
            throw new AssertionError(e);
        }
    }

    // The rows a microsecond base prints, at a nanosecond base's precision.
    private static String nanos(String microsRows) {
        return microsRows.replace(".000000Z", ".000000000Z");
    }

    // A REPLACE_RANGE commit with no rows: deletes every base row in [lo, hi).
    private static void pureDelete(String lo, String hi) {
        final TableToken baseToken = engine.verifyTableName("base");
        try (WalWriter walWriter = engine.getWalWriter(baseToken)) {
            walWriter.commitWithParams(ts(lo), ts(hi), WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE);
        }
    }

    // Removes the view's checkpoint timeline, so a restore declines and the recovery rebuilds.
    private static void removeTimeline(LiveViewInstance instance) {
        try (
                Path dir = new Path().of(configuration.getDbRoot())
                        .concat(instance.getLiveViewToken())
                        .concat(LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME);
                Path timelinePath = new Path()
        ) {
            LiveViewCheckpointLayout.timelinePath(timelinePath, dir);
            Assert.assertTrue(configuration.getFilesFacade().removeQuiet(timelinePath.$()));
        }
    }

    private void assertBase(String expected) throws Exception {
        assertQuery("SELECT ts, x FROM base ORDER BY ts")
                .noLeakCheck()
                .timestamp("ts")
                .expectSize()
                .returns(expected);
    }

    // Emits EMITTED_ROWS into COUNT_VIEW from START FROM 00:00:02 over a deduplicating base, drops
    // day 1, and refreshes the drop together with a trigger that holds a row below START FROM. The
    // rows from rederivedFromTs up, when given, equal COUNT_VIEW over the base from START FROM.
    private void assertDedupBaseTriggerAroundStartFrom(
            String triggerInsert,
            String expectedBase,
            String expectedLv,
            String rederivedFromTs
    ) throws Exception {
        assertMemoryLeak(() -> {
            createBaseAndView(
                    "CREATE TABLE base (ts TIMESTAMP, x LONG, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts)",
                    "'2026-01-01T00:00:02.000000Z'",
                    COUNT_VIEW
            );
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                emit(job, EMITTED_ROWS, """
                        ts\tx\trn
                        2026-01-01T00:00:03.000000Z\t3\t1
                        2026-01-01T00:00:05.000000Z\t5\t2
                        2026-01-02T00:00:01.000000Z\t11\t3
                        2026-01-02T00:00:03.000000Z\t13\t4
                        """);
                execute(DROP_DAY1);
                execute(triggerInsert);
                refreshAll(job);
            }
            assertBase(expectedBase);
            assertLv(expectedLv);
            if (rederivedFromTs != null) {
                assertSqlCursors(
                        "SELECT * FROM (SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1_000_000 PRECEDING AND CURRENT ROW) AS rn "
                                + "FROM base WHERE ts >= '2026-01-01T00:00:02') WHERE ts >= '" + rederivedFromTs + "'",
                        "lv WHERE ts >= '" + rederivedFromTs + "'"
                );
            }
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    // Serves EMITTED_ROWS from an un-flushed lead, runs statements, which turn the base
    // deduplicating, and refreshes. The view refreshes on the coupled path from then on, which
    // reads the applied base and waits for FLUSH EVERY, so it serves expectedServed until the
    // clock moves past the interval. The rows from rederivedFromTs up, when given, equal
    // COUNT_VIEW over the base. DEDUP ENABLE is a structural change, which the view's compiled
    // plan predates, so one refresh faults and recovers by recompiling.
    private void assertDedupFlipBehindALead(
            String baseDdl,
            RefreshStep statements,
            String expectedServed,
            String expectedBase,
            String expectedLv,
            String rederivedFromTs
    ) throws Exception {
        assertMemoryLeak(() -> {
            createBaseAndView(baseDdl, "10m", "NOW", COUNT_VIEW);
            setCurrentMicros(ts("2026-01-05T00:00:00.000000Z"));
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                serveEmittedRows(job, true);
                statements.run(job);
                refreshAll(job);
                assertLv(expectedServed);
                setCurrentMicros(ts("2026-01-05T00:11:00.000000Z"));
                refreshAll(job);
            }
            assertBase(expectedBase);
            assertLv(expectedLv);
            if (rederivedFromTs != null) {
                assertSqlCursors(
                        "SELECT * FROM (" + COUNT_VIEW + ") WHERE ts >= '" + rederivedFromTs + "'",
                        "lv WHERE ts >= '" + rederivedFromTs + "'"
                );
            }
            assertViewActiveAfterFaults(1);
            execute("DROP LIVE VIEW lv");
        });
    }

    // A mid-drain fault's restore discards the lead, and the base turns deduplicating and drops
    // day 1 before a lead drain derives the lead again. The refresh on the coupled path would
    // derive its rows from the applied base, which no longer holds day 1, so it derives them again
    // from the base WAL, as the lead drain would have, and stores them as readers saw them. The
    // rows above continue the count. DEDUP ENABLE faults the coupled refresh once, as in
    // assertDedupFlipBehindALead, on top of the injected fault.
    private void assertDedupFlipAfterARestoreDiscardedALeadKeepsItsRows(int turnMaxCommits) throws Exception {
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault("ts", "x", "g");
        assertMemoryLeak(fault.facade(), () -> {
            createBaseAndView(BASE_DDL, "10m", "NOW", COUNT_VIEW);
            setCurrentMicros(ts("2026-01-05T00:00:00.000000Z"));
            fault.of(engine.verifyTableName("base").getDirName());
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                serveEmittedRows(job, true);
                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                final long servedSeqTxn = instance.getLastProcessedSeqTxn();
                insertThreeAndFailTheThirdRead(job, fault);
                Assert.assertEquals(1, instance.getCheckpointRuntimeRestores());
                Assert.assertEquals(0, instance.getLeadRowCount());
                Assert.assertEquals(servedSeqTxn, instance.getLastProcessedSeqTxn());
                execute(DEDUP_ENABLE);
                execute(DROP_DAY1);
                setProperty(PropertyKey.CAIRO_LIVE_VIEW_REFRESH_TURN_MAX_COMMITS, turnMaxCommits);
                setCurrentMicros(ts("2026-01-05T00:11:00.000000Z"));
                refreshAll(job);
                if (turnMaxCommits == 1) {
                    // The coupled refresh stored the lead's first commit, and waits out FLUSH
                    // EVERY before it goes on.
                    assertLv(SERVED_COUNT);
                    Assert.assertEquals(servedSeqTxn + 1, instance.getLastProcessedSeqTxn());
                    setCurrentMicros(ts("2026-01-05T00:22:00.000000Z"));
                    refreshAll(job);
                }
            }
            assertBase(BASE_DAY2_WITHOUT_TRIGGER + DAY2_IN_ORDER_ROWS);
            assertLv(SERVED_COUNT + """
                    2026-01-02T00:00:04.000000Z\t14\t7
                    2026-01-02T00:00:05.000000Z\t15\t8
                    2026-01-02T00:00:06.000000Z\t16\t9
                    """);
            assertViewActiveAfterFaults(2);
            execute("DROP LIVE VIEW lv");
        });
    }

    // Serves EMITTED_ROWS from an un-flushed lead and fails a drain of three in-order commits,
    // which the view recovers by restoring its runtime from the timeline. The removal of day 1
    // and a late row land either ahead of the failed drain or, in the other order, after the
    // restore. The base and the view end with the given rows above the in-order ones.
    private void assertMidDrainFaultBehindALeadKeepsItsRows(
            String baseDdl,
            boolean isRemovalAheadOfTheFault,
            String removal,
            String baseRowsAbove,
            String lvRowsAbove
    ) throws Exception {
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault("ts", "x", "g");
        assertMemoryLeak(fault.facade(), () -> {
            createBaseAndView(baseDdl, "10m", "NOW", COUNT_VIEW);
            setCurrentMicros(ts("2026-01-05T00:00:00.000000Z"));
            fault.of(engine.verifyTableName("base").getDirName());
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                serveEmittedRows(job, true);
                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                final long servedSeqTxn = instance.getLastProcessedSeqTxn();
                if (isRemovalAheadOfTheFault) {
                    insertThreeAndFailTheThirdRead(job, fault, removal, TRIGGER);
                    Assert.assertTrue(instance.getLastProcessedSeqTxn() > servedSeqTxn);
                } else {
                    insertThreeAndFailTheThirdRead(job, fault);
                    Assert.assertEquals(servedSeqTxn, instance.getLastProcessedSeqTxn());
                    Assert.assertEquals(0, instance.getLeadRowCount());
                    execute(TRIGGER);
                    execute(removal);
                }
                Assert.assertEquals(1, instance.getCheckpointRuntimeRestores());
                refreshAll(job);
            }
            assertBase(BASE_DAY2 + DAY2_IN_ORDER_ROWS + baseRowsAbove);
            assertLv(SERVED_DAY1_REDERIVED_DAY2 + """
                    2026-01-02T00:00:04.000000Z\t14\t4
                    2026-01-02T00:00:05.000000Z\t15\t5
                    2026-01-02T00:00:06.000000Z\t16\t6
                    """ + lvRowsAbove);
            assertSqlCursors(
                    "SELECT * FROM (" + COUNT_VIEW + ") WHERE ts >= '2026-01-02T00:00:01.000000Z'",
                    "lv WHERE ts >= '2026-01-02T00:00:01.000000Z'"
            );
            assertViewActiveAfterFaults(1);
            execute("DROP LIVE VIEW lv");
        });
    }

    // The view's first drain faults, so the view emits nothing and waits out its retry backoff
    // while the base takes the trigger and drops day 1. The retry drains both commits in one pass,
    // meets the trigger below the day-2 rows, discards what the pass drained and repairs over the
    // base, which no longer holds day 1. A removal freezes only the rows a view emitted, and this
    // view emitted none, so it equals its query over the base.
    private void assertDropPartitionAfterAFaultedFirstDrainFollowsTheBase(String viewSql, String expectedLv) throws Exception {
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault("ts", "x", "g");
        assertMemoryLeak(fault.facade(), () -> {
            createBaseAndView(BASE_DDL, "NOW", viewSql);
            fault.of(engine.verifyTableName("base").getDirName());
            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute(EMITTED_ROWS);
                drainWalQueue();
                fault.arm(0);
                setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                drainJob(job);
                fault.disarm();
                Assert.assertEquals(1, instance.getRefreshFaultCount());
                assertLv("ts\tx\trn\n");

                execute(TRIGGER);
                execute(DROP_DAY1);
                refreshAll(job);
            }
            assertBase(BASE_DAY2);
            assertLv(expectedLv);
            assertSqlCursors(viewSql, "lv");
            Assert.assertEquals(1, instance.getRefreshFaultCount());
            assertQuery("SELECT view_status FROM live_views() WHERE view_name = 'lv'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("view_status\nactive\n");
            execute("DROP LIVE VIEW lv");
        });
    }

    // The view flushes a day-1 row, then serves EMITTED_ROWS from an un-flushed lead, as FLUSH
    // EVERY 10m holds them in memory. The base then takes the trigger and drops day 1 before the
    // next refresh. The view keeps the rows it served: day 1 keeps them, and day 2 equals the
    // view's query over the base, which no longer holds day 1.
    private void assertDropPartitionBehindAnUnflushedLeadKeepsItsRows(String viewSql, String expectedLead, String expectedLv) throws Exception {
        assertMemoryLeak(() -> {
            createBaseAndView(BASE_DDL, "10m", "NOW", viewSql);
            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO base (ts, x) VALUES ('2026-01-01T00:00:00.000000Z', 7)");
                refreshAll(job);
                execute(EMITTED_ROWS);
                drainWalQueue();
                drainJob(job);
                assertLv(expectedLead);
                Assert.assertEquals(5, instance.getLeadRowCount());

                execute(TRIGGER);
                execute(DROP_DAY1);
                refreshAll(job);
            }
            assertBase(BASE_DAY2);
            assertLv(expectedLv);
            assertSqlCursors(viewSql, "lv WHERE ts >= '2026-01-02'");
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    // The view emits EMITTED_ROWS, then lags over DROP PARTITION and the trigger, which one refresh
    // drains together. The repair re-derives the view from the base above the dropped day, so the
    // day-2 row below the trigger loses its day-1 predecessors, while the day-1 rows keep their
    // emitted values.
    private void assertDropPartitionThenLateInsertRederivesRowsAboveTheDroppedDay(
            String viewSql,
            String expectedEmitted,
            String expectedLv
    ) throws Exception {
        assertMemoryLeak(() -> {
            createBaseAndView(BASE_DDL, "NOW", viewSql);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                emit(job, EMITTED_ROWS, expectedEmitted);
                execute(DROP_DAY1);
                execute(TRIGGER);
                refreshAll(job);
            }
            assertBase(BASE_DAY2);
            assertLv(expectedLv);
            assertSqlCursors("SELECT * FROM (" + viewSql + ") WHERE ts >= '2026-01-02'", "lv WHERE ts >= '2026-01-02'");
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    // The lagging pass over HOUR_TTL_BASE_DDL's rows, with the late row lateRow: the rows the
    // eviction of hour 0 froze keep their emitted values.
    private void assertLagOverEvictedHourKeepsEmittedRows(String baseDdl, String viewSql, String lateRow) throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(ts("2026-01-01T00:00:00.000000Z"));
            createBaseAndView(baseDdl, "NOW", viewSql);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                emitAndEvictHour0(job, HOUR0_INSERT, HOUR1_INSERT, HOUR_TTL_EMITTED);
                lagOverEvictedHour(job, HOUR1_TRIGGER, lateRow, HOUR2_IN_ORDER_INSERT);
            }
            assertBase(HOUR_TTL_BASE_AFTER);
            assertLv(HOUR_TTL_KEPT);
            assertRepairOutcome("boundary rebuild", "removed output floor");
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    // Serves EMITTED_ROWS as an un-flushed lead, runs statements, which put a late commit behind
    // it, and refreshes. Checks how many blocks the view committed to its table, how many refresh
    // cycles faulted and what the view holds.
    private void assertLateCommitBehindALead(
            RefreshStep statements,
            long expectedLvCommits,
            long expectedRefreshFaults,
            String expectedLv
    ) throws Exception {
        assertMemoryLeak(() -> {
            createBaseAndView(BASE_DDL, "10m", "NOW", COUNT_VIEW);
            setCurrentMicros(ts("2026-01-05T00:00:00.000000Z"));
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                serveEmittedRows(job, true);
                final TableToken lvToken = engine.verifyTableName("lv");
                final long lvSeqTxn = engine.getTableSequencerAPI().getTxnTracker(lvToken).getSeqTxn();
                statements.run(job);
                refreshAll(job);
                Assert.assertEquals(expectedLvCommits, engine.getTableSequencerAPI().getTxnTracker(lvToken).getSeqTxn() - lvSeqTxn);
            }
            assertLv(expectedLv);
            assertQuery("SELECT view_status FROM live_views() WHERE view_name = 'lv'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("view_status\nactive\n");
            Assert.assertEquals(expectedRefreshFaults, engine.getLiveViewRegistry().getViewInstance("lv").getRefreshFaultCount());
            execute("DROP LIVE VIEW lv");
        });
    }

    private void assertLateInsertThenDropPartitionKeepsEmittedRows(
            String viewSql,
            String expectedEmitted,
            String expectedAfterRepair,
            String expectedContinuationRow
    ) throws Exception {
        assertMemoryLeak(() -> {
            createBaseAndView(BASE_DDL, "NOW", viewSql);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                emit(job, EMITTED_ROWS, expectedEmitted);
                execute(TRIGGER);
                execute(LATE_DAY1_INSERT);
                execute(DROP_DAY1);
                refreshAll(job);
                assertBase(BASE_DAY2);
                assertLv(expectedAfterRepair);
                assertViewActive();

                // The repair leaves the window state of a recompute over the base it pinned, so
                // an in-order row continues from the re-derived day-2 rows.
                execute("INSERT INTO base (ts, x) VALUES ('2026-01-02T00:00:04.000000Z', 14)");
                refreshAll(job);
            }
            assertLv(expectedAfterRepair + expectedContinuationRow);
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    // Only DATA commits sit ahead of the trigger, so a RANGE or anchored repair localizes, or
    // resumes from a root, with its output floor at the late day-1 row the eviction retired. The
    // plan falls back to the boundary rebuild there, which keeps the rows the eviction froze:
    // see LiveViewCheckpointRepairPlan#denyRemovedOutputFloor.
    private void assertLateInsertThenTtlEvictionKeepsEmittedRows(
            String viewSql,
            String expectedEmitted,
            String expectedLv,
            String expectedDenial
    ) throws Exception {
        assertMemoryLeak(() -> {
            createBaseAndView(TTL_BASE_DDL, "NOW", viewSql);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                emit(job, EMITTED_ROWS, expectedEmitted);
                execute(TRIGGER);
                execute(LATE_DAY1_INSERT);
                insertRowEvictingDay1();
                refreshAll(job);
            }
            assertBase(BASE_DAY2 + "2026-01-04T00:00:01.000000Z\t41\n");
            assertLv(expectedLv);
            if (expectedDenial != null) {
                assertRepairOutcome("boundary rebuild", expectedDenial);
            }
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    private void assertLv(String expected) throws Exception {
        assertQuery("SELECT ts, x, rn FROM lv ORDER BY ts")
                .noLeakCheck()
                .timestamp("ts")
                .expectSize()
                .returns(expected);
    }

    // The view rows below the trigger. With nothing left in the base to re-derive, the repair
    // replaces the view from the trigger's own timestamp up, as
    // LiveViewSmokeTest#testO3ApplyAheadTruncateFallsBackToBoundary pins; the rows below it are
    // the ones the removal froze.
    private void assertLvBelowTrigger(String expected) throws Exception {
        assertQuery("SELECT ts, x, rn FROM lv WHERE ts < '2026-01-02T00:00:02' ORDER BY ts")
                .noLeakCheck()
                .timestamp("ts")
                .returns(expected);
    }

    // Serves EMITTED_ROWS above a stored day-0 row from an un-flushed lead and fails a drain of
    // three in-order commits with no timeline to restore from, so the recovery rebuilds the view
    // from the applied base behind the lead, which the base still holds the rows of. The removal
    // lands once the rebuild has settled the lead and before its replay reads the base. The replay
    // reads the snapshot the rebuild checked the lead against, which holds day 1, so the view
    // stores the rows it served with their values, and the removal reaches it after that as it
    // reaches any view whose rows are stored. lvRowsAbove are the rows above the in-order ones.
    private void assertRemovalAfterTheRebuildSettledTheLeadKeepsItsRows(
            String baseDdl,
            String removal,
            String baseRows,
            String lvRowsAbove
    ) throws Exception {
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault("ts", "x", "g");
        assertMemoryLeak(fault.facade(), () -> {
            createBaseAndView(baseDdl, "10m", "NOW", COUNT_VIEW);
            setCurrentMicros(ts("2026-01-05T00:00:00.000000Z"));
            fault.of(engine.verifyTableName("base").getDirName());
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                serveLeadAboveADay0Row(job);
                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                removeTimeline(instance);
                final AtomicBoolean isRemoved = new AtomicBoolean();
                hooks(job).setSimulateRecoveryBaseReadStart(() -> {
                    executeUnchecked(removal);
                    drainWalQueue();
                    isRemoved.set(true);
                });
                insertThreeAndFailTheThirdRead(job, fault);
                Assert.assertTrue(isRemoved.get());
                Assert.assertFalse(instance.isCheckpointRecoveryBlocked());
                Assert.assertEquals(0, instance.getCheckpointRuntimeRestores());
                refreshAll(job);
            }
            assertBase(baseRows);
            assertLv(SERVED_ABOVE_DAY0 + """
                    2026-01-02T00:00:04.000000Z\t14\t7
                    2026-01-02T00:00:05.000000Z\t15\t8
                    2026-01-02T00:00:06.000000Z\t16\t9
                    """ + lvRowsAbove);
            assertViewActiveAfterFaults(1);
            execute("DROP LIVE VIEW lv");
        });
    }

    // COUNT_VIEW at FLUSH EVERY 10m under a clock that moves only when a step says so. For each way
    // the view can hold the rows it served, removalAndTrigger then removes base rows around the
    // trigger before one refresh. The view keeps the rows it served below what the repair
    // re-derives, rederivedFromTs, and the rows from there up equal its query over the base. A
    // restart loses an un-flushed lead; when the removal comes before the restarted view drains
    // the lead's rows again, the view never serves them again, which expectedLvAfterLostLead holds.
    private void assertRemovalAroundTheTriggerKeepsServedRows(
            String baseDdl,
            RefreshStep removalAndTrigger,
            String expectedBase,
            String expectedLv,
            String expectedLvAfterLostLead,
            String rederivedFromTs
    ) throws Exception {
        assertRemovalAroundTheTriggerKeepsServedRows(
                baseDdl,
                removalAndTrigger,
                expectedBase,
                expectedLv,
                expectedLvAfterLostLead,
                rederivedFromTs,
                rederivedFromTs
        );
    }

    // As above, where the rows the view holds after a restart lost its lead equal its query over
    // the base from rederivedFromTsAfterLostLead up, or, when that is null, from no row up.
    private void assertRemovalAroundTheTriggerKeepsServedRows(
            String baseDdl,
            RefreshStep removalAndTrigger,
            String expectedBase,
            String expectedLv,
            String expectedLvAfterLostLead,
            String rederivedFromTs,
            String rederivedFromTsAfterLostLead
    ) throws Exception {
        for (ServedRows served : ServedRows.values()) {
            try {
                assertMemoryLeak(() -> {
                    pinClockBelowTestData();
                    createBaseAndView(baseDdl, "10m", "NOW", COUNT_VIEW);
                    setCurrentMicros(ts("2026-01-05T00:00:00.000000Z"));
                    LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1);
                    try {
                        serveEmittedRows(job, served != ServedRows.FLUSHED && served != ServedRows.FLUSHED_ACROSS_RESTART);
                        if (served != ServedRows.LEAD && served != ServedRows.FLUSHED) {
                            job = Misc.free(job);
                            engine.getLiveViewRegistry().clear();
                            engine.buildViewGraphs();
                            job = new LiveViewRefreshJob(0, engine, 1);
                            if (served == ServedRows.LEAD_DRAINED_AGAIN_AFTER_RESTART) {
                                // The restarted view drains the lead's rows again and commits them.
                                refreshAll(job);
                                assertLv(SERVED_COUNT);
                                Assert.assertEquals(0, engine.getLiveViewRegistry().getViewInstance("lv").getLeadRowCount());
                            }
                        }
                        removalAndTrigger.run(job);
                        refreshAll(job);
                    } finally {
                        Misc.free(job);
                    }
                    assertBase(expectedBase);
                    final boolean isLeadLost = served == ServedRows.LEAD_LOST_TO_RESTART;
                    assertLv(isLeadLost ? expectedLvAfterLostLead : expectedLv);
                    final String oracleFromTs = isLeadLost ? rederivedFromTsAfterLostLead : rederivedFromTs;
                    if (oracleFromTs != null) {
                        assertSqlCursors(
                                "SELECT * FROM (" + COUNT_VIEW + ") WHERE ts >= '" + oracleFromTs + "'",
                                "lv WHERE ts >= '" + oracleFromTs + "'"
                        );
                    }
                    assertViewActive();
                    execute("DROP LIVE VIEW lv");
                    execute("DROP TABLE base");
                });
            } catch (AssertionError e) {
                throw new AssertionError("served=" + served + ": " + e.getMessage(), e);
            }
        }
    }

    // The last repair's disposition and the reason it did not localize, empty when nothing
    // denied it.
    private void assertRepairOutcome(String expectedDisposition, String expectedDenial) throws Exception {
        assertQuery("SELECT checkpoint_repair_last_disposition, checkpoint_repair_last_denial FROM live_views() WHERE view_name = 'lv'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("checkpoint_repair_last_disposition\tcheckpoint_repair_last_denial\n"
                        + expectedDisposition + "\t" + expectedDenial + "\n");
    }

    // START FROM 00:12, so the view holds hour 0 from 00:20 and seals its first root at 00:30, and
    // the row at 02:20 when the lagging pass lands, in an un-flushed lead when isLeadHeld. The
    // trigger commit, triggerInsert, holds rows in hour 0, which the apply evicts again. A row below
    // START FROM is none of the view's input, so the frozen rows keep their emitted values up to the
    // trigger's lowest row at or above START FROM, rederivedFromTs, and the rows from there up equal
    // the view's query over the repaired base. A trigger with no such row, rederivedFromTs null,
    // changes no view row, so the view counts its rows as O3 rejections and repairs nothing.
    private void assertTriggerBelowStartFrom(
            boolean isLeadHeld,
            String triggerInsert,
            String expectedLv,
            String rederivedFromTs
    ) throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(ts("2026-01-01T00:00:00.000000Z"));
            createBaseAndView(HOUR_TTL_BASE_DDL, "10m", "'2026-01-01T00:12:00.000000Z'", DAILY_ANCHOR_VIEW);
            final String emittedLv = HOUR_TTL_EMITTED_FROM_0012 + "2026-01-01T02:20:00.000000Z\t200\t335.0\n";
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                emitAndEvictHour0(job, HOUR0_INSERT, HOUR1_INSERT, HOUR_TTL_EMITTED_FROM_0012);
                if (isLeadHeld) {
                    emitHour2Lead(job, emittedLv);
                    Assert.assertEquals(1, engine.getLiveViewRegistry().getViewInstance("lv").getLeadRowCount());
                } else {
                    setCurrentMicros(ts("2026-01-01T02:21:00.000000Z"));
                    execute("INSERT INTO base (ts, x, g) VALUES ('2026-01-01T02:20:00.000000Z', 200, 'a')");
                    refreshAll(job);
                    assertLv(emittedLv);
                    Assert.assertEquals(0, engine.getLiveViewRegistry().getViewInstance("lv").getLeadRowCount());
                }
                execute(triggerInsert);
                execute(HOUR2_IN_ORDER_INSERT);
                refreshAll(job);
                // Which route repaired: the per-segment one walks the trigger commit's rows, both of
                // which sit below the open segment's floor at START FROM, and the union range walks
                // none. Nothing walks a trigger the view never reads.
                final long walkedRows = job.getStatsForTest().get(SEGMENT_CLASSIFY_WALKED_ROWS);
                if (rederivedFromTs != null && engine.getConfiguration().isLiveViewCheckpointRepairPerSegmentEnabled()) {
                    Assert.assertTrue("walked rows: " + walkedRows, walkedRows >= 2);
                } else {
                    Assert.assertEquals(0, walkedRows);
                }
            }
            assertBase("""
                    ts\tx
                    2026-01-01T01:10:00.000000Z\t10
                    2026-01-01T01:20:00.000000Z\t20
                    2026-01-01T02:10:00.000000Z\t100
                    2026-01-01T02:20:00.000000Z\t200
                    2026-01-01T02:30:00.000000Z\t1000
                    """);
            assertLv(expectedLv);
            if (rederivedFromTs != null) {
                // DAILY_ANCHOR_VIEW's running sum, reset at each day, over a base that holds no row
                // below START FROM.
                assertSqlCursors(
                        "SELECT ts, x, sum(xd) OVER (PARTITION BY g, d ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS rn "
                                + "FROM (SELECT ts, g, x, x::DOUBLE AS xd, timestamp_floor('1d', ts) AS d FROM base) "
                                + "WHERE ts >= '" + rederivedFromTs + "'",
                        "SELECT ts, x, rn FROM lv WHERE ts >= '" + rederivedFromTs + "'"
                );
            } else {
                assertQuery("SELECT o3_rejected_count FROM live_views() WHERE view_name = 'lv'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("o3_rejected_count\n1\n");
            }
            assertViewActive();
            execute("DROP LIVE VIEW lv");
        });
    }

    private void assertViewActiveAfterFaults(long expectedRefreshFaults) throws Exception {
        assertQuery("SELECT view_status FROM live_views() WHERE view_name = 'lv'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("view_status\nactive\n");
        Assert.assertEquals(expectedRefreshFaults, engine.getLiveViewRegistry().getViewInstance("lv").getRefreshFaultCount());
    }

    private void assertViewActive() throws Exception {
        assertQuery("SELECT view_status FROM live_views() WHERE view_name = 'lv'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("view_status\nactive\n");
        assertNoRefreshFaults("lv");
    }

    private void createBaseAndView(String baseDdl, String startFrom, String viewSql) throws Exception {
        createBaseAndView(baseDdl, "100ms", startFrom, viewSql);
    }

    private void createBaseAndView(String baseDdl, String flushEvery, String startFrom, String viewSql) throws Exception {
        execute(baseDdl);
        execute("CREATE LIVE VIEW lv FLUSH EVERY " + flushEvery + " START FROM " + startFrom + " AS " + viewSql);
    }

    // Inserts the rows the view emits before it lags, refreshes, and checks what it emitted.
    private void emit(LiveViewRefreshJob job, String insertSql, String expectedLv) throws Exception {
        execute(insertSql);
        refreshAll(job);
        assertLv(expectedLv);
    }

    // Emits hour 0, hour 1 and the 02:10 row at a clock that follows them, so the apply of the
    // 02:10 row evicts hour 0 while the view holds its rows.
    private void emitAndEvictHour0(LiveViewRefreshJob job, String hour0Insert, String hour1Insert, String expectedLv) throws Exception {
        setCurrentMicros(ts("2026-01-01T00:30:00.000000Z"));
        execute(hour0Insert);
        refreshAll(job);
        setCurrentMicros(ts("2026-01-01T01:20:00.000000Z"));
        execute(hour1Insert);
        refreshAll(job);
        setCurrentMicros(ts("2026-01-01T02:10:00.000000Z"));
        execute(HOUR2_INSERT);
        refreshAll(job);
        assertLv(expectedLv);
    }

    // Leaves the 02:20 row an un-flushed lead in a FLUSH EVERY 10m view: the refresh drains it a
    // minute after the last flush, at a clock that holds still.
    private void emitHour2Lead(LiveViewRefreshJob job, String expectedLv) throws Exception {
        setCurrentMicros(ts("2026-01-01T02:11:00.000000Z"));
        execute("INSERT INTO base (ts, x, g) VALUES ('2026-01-01T02:20:00.000000Z', 200, 'a')");
        drainWalQueue();
        drainJob(job);
        drainWalQueue();
        assertLv(expectedLv);
    }

    // TTL measures retention against the lower of the newest row and the wall clock, so the
    // clock moves past the data first. The apply of the day-4 row then evicts day 1, which ends
    // more than 2 days before it; day 2 stays.
    // The base and its shadow over SCHEMA_CHANGE_ROWS, with a view over the base that seeds them.
    // The view stays seeding unless the caller drives it.
    private void createSchemaChangeBaseAndView() throws Exception {
        execute(String.format(SCHEMA_CHANGE_BASE_DDL, "base"));
        execute(String.format(SCHEMA_CHANGE_BASE_DDL, "shadow"));
        insertIntoBaseAndShadow(SCHEMA_CHANGE_ROWS);
        drainWalQueue();
        execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + SCHEMA_CHANGE_SELECT + "base");
    }

    // The lagging pass of the schema change cases: an in-order commit, the drop of 2026-01-01, a
    // commit late against the first one, the schema change and one more commit, all applied
    // before the refresh that drains them. A seeding view drains them once its seed completes.
    private void dropThenLateRowThenSchemaChange(LiveViewRefreshJob job, String schemaChange) throws Exception {
        insertIntoBaseAndShadow("('2026-01-02T00:02:00.000000Z', 'a', 13), ('2026-01-02T00:02:20.000000Z', 'b', 15)");
        execute(DROP_DAY1);
        insertIntoBaseAndShadow("('2026-01-02T00:02:10.000000Z', 'b', 14), ('2026-01-02T00:02:30.000000Z', 'a', 16)");
        execute(schemaChange);
        insertIntoBaseAndShadow("('2026-01-02T00:02:40.000000Z', 'a', 17), ('2026-01-02T00:02:50.000000Z', 'b', 18)");
        drainWalQueue();
        driveSeedToCompletion(job, "lv");
        refreshAll(job);
    }

    private void insertIntoBaseAndShadow(String rows) throws Exception {
        execute("INSERT INTO base (ts, sym, x) VALUES " + rows);
        execute("INSERT INTO shadow (ts, sym, x) VALUES " + rows);
    }

    // The view's plan, compiled before the schema change, does not match the base the repair pins:
    // the repair's first read of it faults, and the recovery of that drift restores the runtime from
    // the timeline and repairs again. That fault is the only one, and the view stays active.
    private void assertSchemaChangeMetOnce() throws Exception {
        capture.assertLogged("live view restored its runtime from the checkpoint timeline [view=lv, cause=base table metadata change");
        final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
        Assert.assertNotNull(instance);
        Assert.assertEquals("the drift is the one fault", 1, instance.getRefreshFaultCount());
        assertQuery("SELECT view_status FROM live_views() WHERE view_name = 'lv'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("view_status\nactive\n");
    }

    private void assertLostRowsRebuilds(long expected) throws Exception {
        assertQuery("SELECT o3_lost_rows_rebuild_count FROM live_views() WHERE view_name = 'lv'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("o3_lost_rows_rebuild_count\n" + expected + "\n");
    }

    private void assertSchemaChangeBehindALateRowKeepsTheDroppedDay(String schemaChange, boolean isSeeding) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> {
            createSchemaChangeBaseAndView();
            capture.start();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                if (isSeeding) {
                    // Two rows swept, one a turn: the sweep has pinned the base before the drop.
                    final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                    Assert.assertNotNull(instance);
                    for (int i = 0; i < 100 && instance.getLvRowsTotal() < 2; i++) {
                        job.run();
                        drainWalQueue();
                    }
                    Assert.assertEquals(2, instance.getLvRowsTotal());
                    Assert.assertEquals(LiveViewState.SEED_STATE_SEEDING, instance.getStateReader().getSeedState());
                    Assert.assertNotNull(instance.getSeedBaseReader());
                } else {
                    driveSeedToCompletion(job, "lv");
                    refreshAll(job);
                }
                dropThenLateRowThenSchemaChange(job, schemaChange);
            }
            capture.drain();
            TestUtils.assertSqlCursors(
                    engine,
                    sqlExecutionContext,
                    "(" + SCHEMA_CHANGE_SELECT + "shadow) ORDER BY ts, sym",
                    "(SELECT ts, sym, x, v FROM lv) ORDER BY ts, sym",
                    LOG,
                    true
            );
            // The repair resumes from the root at 00:01:30, the newest one below the late row. The
            // drained commits hold the drop, which a ROWS frame cannot localize over.
            capture.assertLogged("resumeFromAnchor=true, denial=not insert only, anchorCheckpointId=");
            capture.assertNotLogged("resumeFromAnchor=false");
            assertRepairOutcome("resume from anchor", "not insert only");
            assertLostRowsRebuilds(0);
            assertSchemaChangeMetOnce();
            execute("DROP LIVE VIEW lv");
        });
    }

    private void assertSchemaChangeBehindALateRowRecomputesOverTheBase(String schemaChange, MetadataChangeLogFault fault) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(fault, () -> {
            createSchemaChangeBaseAndView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                refreshAll(job);
                capture.start();
                if (fault != null) {
                    // Armed once the base has applied the schema change, so only the repair's own
                    // reads of the change log fail.
                    insertIntoBaseAndShadow("('2026-01-02T00:02:00.000000Z', 'a', 13), ('2026-01-02T00:02:20.000000Z', 'b', 15)");
                    execute(DROP_DAY1);
                    insertIntoBaseAndShadow("('2026-01-02T00:02:10.000000Z', 'b', 14), ('2026-01-02T00:02:30.000000Z', 'a', 16)");
                    execute(schemaChange);
                    insertIntoBaseAndShadow("('2026-01-02T00:02:40.000000Z', 'a', 17), ('2026-01-02T00:02:50.000000Z', 'b', 18)");
                    drainWalQueue();
                    fault.arm();
                    refreshAll(job);
                    fault.disarm();
                } else {
                    dropThenLateRowThenSchemaChange(job, schemaChange);
                }
            }
            capture.drain();
            // The rows of the dropped day keep the values the view emitted, which the shadow, holding
            // every row, gives.
            TestUtils.assertSqlCursors(
                    engine,
                    sqlExecutionContext,
                    "(" + SCHEMA_CHANGE_SELECT + "shadow) WHERE ts < '2026-01-02' ORDER BY ts, sym",
                    "(SELECT ts, sym, x, v FROM lv WHERE ts < '2026-01-02') ORDER BY ts, sym",
                    LOG,
                    true
            );
            // Every row above them is the view's SELECT over the base, which lost the day.
            TestUtils.assertSqlCursors(
                    engine,
                    sqlExecutionContext,
                    "(" + SCHEMA_CHANGE_SELECT + "base) ORDER BY ts, sym",
                    "(SELECT ts, sym, x, v FROM lv WHERE ts >= '2026-01-02') ORDER BY ts, sym",
                    LOG,
                    true
            );
            // The range ahead of the late row denies the root at 00:01:30, and the drop the ROWS frame's
            // localization.
            capture.assertLogged("resumeFromAnchor=false, denial=not insert only, anchorCheckpointId=null");
            capture.assertNotLogged("resumeFromAnchor=true");
            assertRepairOutcome("boundary rebuild", "not insert only");
            assertLostRowsRebuilds(1);
            capture.assertLogged("live view out-of-order repair recomputed the view over a base that lost rows the view keeps, "
                    + "values those rows fed may have changed [view=lv, lostRowTs=2026-01-01T00:00:10.000000Z, "
                    + "baseMinTs=2026-01-02T00:00:10.000000Z, replaceLowTs=2026-01-02T00:00:10.000000Z]");
            assertSchemaChangeMetOnce();
            execute("DROP LIVE VIEW lv");
        });
    }

    private void insertRowEvictingDay1() throws Exception {
        setCurrentMicros(ts("2026-01-05T00:00:00.000000Z"));
        execute(DAY4_ROW_EVICTING_DAY1_INSERT);
    }

    // The lagging pass: the base applies the trigger, the late row and the in-order row at 02:30,
    // which evicts hour 0 again, before one refresh drains them.
    private void lagOverEvictedHour(LiveViewRefreshJob job, String trigger, String lateRow, String inOrderRow) throws Exception {
        setCurrentMicros(ts("2026-01-01T02:30:00.000000Z"));
        execute(trigger);
        execute(lateRow);
        execute(inOrderRow);
        refreshAll(job);
    }

    private void refreshAll(LiveViewRefreshJob job) {
        drainWalQueue();
        driveRefreshToQuiescence(job);
    }

    // Inserts DAY2_IN_ORDER_ROWS in three commits, followed by statementsAfter. The view drains
    // the first alone and the rest in one pass, which fails reading the third after it fed the
    // second to the window functions: the runtime then holds a row the view never stored, which a
    // recovery replaces.
    private void insertThreeAndFailTheThirdRead(LiveViewRefreshJob job, LiveViewMidDrainFault fault, String... statementsAfter) throws Exception {
        execute(DAY2_IN_ORDER_INSERT);
        drainWalQueue();
        execute("INSERT INTO base (ts, x) VALUES ('2026-01-02T00:00:05.000000Z', 15)");
        execute("INSERT INTO base (ts, x) VALUES ('2026-01-02T00:00:06.000000Z', 16)");
        for (String statement : statementsAfter) {
            execute(statement);
        }
        drainWalQueue();
        fault.arm(2);
        drainJob(job);
        Assert.assertTrue(fault.hasFired());
    }

    // Stops every live view the way a process stop does, registers them again from disk and
    // refreshes them to quiescence.
    private void restartAndRefresh() {
        engine.getLiveViewRegistry().clear();
        engine.buildViewGraphs();
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            refreshAll(job);
        }
    }

    // Stores a row a day below EMITTED_ROWS, and serves EMITTED_ROWS above it from an un-flushed
    // lead.
    private void serveLeadAboveADay0Row(LiveViewRefreshJob job) throws Exception {
        execute("INSERT INTO base (ts, x) VALUES ('2025-12-31T00:00:00.000000Z', 7)");
        refreshAll(job);
        execute(EMITTED_ROWS);
        drainWalQueue();
        drainJob(job);
        assertLv(SERVED_ABOVE_DAY0);
        Assert.assertEquals(5, engine.getLiveViewRegistry().getViewInstance("lv").getLeadRowCount());
    }

    // Flushes the 00:00 row, then serves EMITTED_ROWS: from an un-flushed lead when isLeadHeld, as
    // FLUSH EVERY 10m holds them while the clock stands still, and flushed otherwise.
    private void serveEmittedRows(LiveViewRefreshJob job, boolean isLeadHeld) throws Exception {
        execute("INSERT INTO base (ts, x) VALUES ('2026-01-01T00:00:00.000000Z', 7)");
        refreshAll(job);
        execute(EMITTED_ROWS);
        if (isLeadHeld) {
            drainWalQueue();
            drainJob(job);
        } else {
            setCurrentMicros(ts("2026-01-05T00:11:00.000000Z"));
            refreshAll(job);
        }
        assertLv(SERVED_COUNT);
        Assert.assertEquals(isLeadHeld ? 5 : 0, engine.getLiveViewRegistry().getViewInstance("lv").getLeadRowCount());
    }

    @FunctionalInterface
    private interface RefreshStep {
        void run(LiveViewRefreshJob job) throws Exception;
    }

    // How the view holds the rows it served when the removal lands, and whether a restart comes
    // first.
    private enum ServedRows {
        LEAD,
        FLUSHED,
        LEAD_DRAINED_AGAIN_AFTER_RESTART,
        LEAD_LOST_TO_RESTART,
        FLUSHED_ACROSS_RESTART
    }

    /**
     * Fails, while armed, every open of the base's sequencer metadata change log, which is where a
     * schema change's record is read from.
     */
    private static final class MetadataChangeLogFault extends TestFilesFacadeImpl {
        private final AtomicBoolean isArmed = new AtomicBoolean();
        private int failedOpens;

        @Override
        public long openRO(LPSZ name) {
            return isFailed(name) ? -1 : super.openRO(name);
        }

        @Override
        public long openRONoCache(LPSZ name) {
            return isFailed(name) ? -1 : super.openRONoCache(name);
        }

        void arm() {
            isArmed.set(true);
        }

        void disarm() {
            isArmed.set(false);
        }

        int getFailedOpens() {
            return failedOpens;
        }

        private boolean isFailed(LPSZ name) {
            if (isArmed.get()
                    && Utf8s.containsAscii(name, Files.SEPARATOR + "base~")
                    && Utf8s.endsWithAscii(name, Files.SEPARATOR + WalUtils.TXNLOG_FILE_NAME_META_VAR)) {
                failedOpens++;
                return true;
            }
            return false;
        }
    }

    /**
     * Fails, while armed, every open of an event file in the base's second WAL, which holds the
     * commits a statement makes while another writer holds the first.
     */
    private static final class SecondWalEventFault extends TestFilesFacadeImpl {
        private final AtomicBoolean isArmed = new AtomicBoolean();
        private int failedOpens;

        @Override
        public long openRO(LPSZ name) {
            if (isArmed.get()
                    && Utf8s.containsAscii(name, Files.SEPARATOR + "base~")
                    && Utf8s.containsAscii(name, Files.SEPARATOR + WalUtils.WAL_NAME_BASE + "2" + Files.SEPARATOR)
                    && Utf8s.endsWithAscii(name, Files.SEPARATOR + WalUtils.EVENT_FILE_NAME)) {
                failedOpens++;
                return -1;
            }
            return super.openRO(name);
        }

        void arm() {
            isArmed.set(true);
        }

        void disarm() {
            isArmed.set(false);
        }

        int getFailedOpens() {
            return failedOpens;
        }
    }
}
