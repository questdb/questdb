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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.lv.LiveViewCheckpointAnchorPlan;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractBootstrapTest;
import io.questdb.test.TestServerMain;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * The {@code live_views()} reading a time-zone-anchored view gives an operator on a running
 * server.
 * <p>
 * {@link LiveViewCustomerShapeGuardTest} pins the same two flips off {@code LiveViewInstance}
 * under a hand-driven {@link io.questdb.cairo.lv.LiveViewRefreshJob} and a fixed clock, which
 * is where the bounds are proven. What it cannot say is what a person reads: the fixture never
 * projects a column, never starts a refresh worker and never lets wall time decide when a
 * flush lands. This case runs a real {@code ServerMain} - its own refresh pool, its own clock,
 * its own WAL apply - and takes every reading over PGWire, which is the shape the soak protocol
 * asks an operator for.
 * <p>
 * Two readings, of very different kinds:
 * <ul>
 *     <li><b>The preflight gate</b>, which is a property of the view's SELECT and settles as
 *     soon as the view compiles. A zoned daily anchor used to leave
 *     {@code checkpoint_segment_repair_gate} reading {@code incomplete dependency} for the life
 *     of the view - the compiler recognized no plan, so no route derived from a segment bound
 *     was ever available to it. It reads {@code available} now, and reads it beside the
 *     no-zone view on the same base as the control.</li>
 *     <li><b>The settled repair</b>, which needs a trickle of corrections and a checkpoint
 *     ladder under them. {@code checkpoint_repair_last_disposition} has to settle on
 *     {@code resume from anchor}, and {@code checkpoint_repair_last_denial} must never name
 *     {@code incomplete dependency} - that denial was compile-time, so a single sighting of it
 *     at any pass is the gap reopening rather than a timing artefact.</li>
 * </ul>
 * The zone is a neutral DST-observing one, and the repair readings above depend only on its
 * rules carrying transitions at all rather than on which zone it is.
 * <p>
 * {@link #testTheZoneAnchoredViewSurvivesBothDaylightSavingTransitions()} is the third reading
 * and the one that does pin the zone: it drives base rows across both of Europe/Berlin's 2026
 * transitions, so the view is built, corrected and repaired over a 23-hour civil day and a
 * 25-hour one rather than over the fixed-width days every other case here uses.
 * <p>
 * {@link #testANonMidnightZoneAnchorSurvivesBothDaylightSavingTransitions()} is the fourth, and
 * the only one whose anchor is not midnight. {@code ANCHOR DAILY '02:30'} names a wall time the
 * spring-forward skips and the fall-back repeats, so its buckets start at the transition and
 * hold the repeated hour, and the repairs over them still settle on a localized rebuild.
 * {@link #anchorTime} is what sets it apart from the readings above - the field is
 * initialized to {@link #ANCHOR_TIME}, which every other case here keeps, and only this one
 * assigns over it.
 */
public class LiveViewTimeZoneAnchorServerTest extends AbstractBootstrapTest {

    private static final int ACCOUNT_COUNT = 8;
    // The anchor every case here used before a non-midnight one was added, and the value
    // anchorTime is initialized to.
    private static final String ANCHOR_TIME = "00:00";
    private static final String ANCHOR_ZONE = "Europe/Berlin";
    private static final String BASE = "payments";
    // The row trigger of the seal cadence: a root every 16 view rows, so a few hundred rows
    // build a ladder a million-row cadence would not. The trigger alone does not place the
    // roots. A view seals at most one root per flush, at the flush's last row, once this many
    // rows have landed since the previous root, so the running case commits hours 1..9 of the
    // anchor day 16 rows at a time and waits for each commit's flush. Hour 0 is the exception:
    // it lands as one 32-row seed commit, so its only root sits at 00:32 and the ladder reads
    // 00:32, 01:16, 01:32, ..., 09:32. It is the one production value this case moves, and it
    // is a cadence rather than a price: every switch the repair route consults stays at its
    // shipped default.
    private static final int CHECKPOINT_ROWS = 16;
    private static final int FIRST_HOUR = 0;
    private static final int HOURS = 10;
    private static final int ROWS_PER_ACCOUNT_PER_HOUR = 4;
    // The minute the last row of an hour lands on, since one row lands per minute from 1.
    private static final int HEAD_MINUTE = ROWS_PER_ACCOUNT_PER_HOUR * ACCOUNT_COUNT;
    // Corrections the trickle makes, each one minute deeper under the batch head so no pass
    // rests on a root its own predecessor sealed.
    private static final int TRICKLE_PASSES = 8;
    // Passes at the tail of the trickle that have to read the settled disposition. The
    // earlier ones are allowed the bootstrap rebuild a view whose ladder has not spliced yet
    // owes, which is unavoidable and unchanged by this fix.
    private static final int SETTLED_PASSES = 3;
    private static final String VIEW_PLAIN = "payments_view_plain";
    private static final String VIEW_ZONED = "payments_view_zoned";
    // Europe/Berlin in 2026 puts the clocks forward at 2026-03-29T01:00Z and back at
    // 2026-10-25T01:00Z, so the civil day starting 2026-03-28T23:00Z is 23 hours wide and the
    // one starting 2026-10-24T22:00Z is 25. Every instant below is pinned to one of those two
    // days or to the day either side of it - nothing reads the machine's clock, default zone
    // or locale.
    private static final ObjList<String> DST_INSTANTS = new ObjList<>();
    // The account the two hand-computed traces below follow. The window partitions by
    // account_id, so the corrections the trickle makes cannot move a single one of its values.
    private static final String TRACE_ACCOUNT = "acct-1";
    // The account every correction lands on, for the same reason. Its rows are the only ones
    // the traces do not describe.
    private static final int TRICKLE_ACCOUNT = ACCOUNT_COUNT;
    // The minute the first correction lands on; each pass goes one minute deeper, so no pass
    // rests on a root its own predecessor sealed.
    private static final int TRICKLE_FIRST_MINUTE = 30;
    // What the zone-anchored view holds for TRACE_ACCOUNT once the trickle has settled: the
    // accumulator resets at Berlin local midnight - an hour before UTC midnight under CET, two
    // under CEST - and does not reset at either transition instant. The 7 at 2026-03-29T21:30Z
    // is the 23-hour day read end to end, and the 7 at 2026-10-25T22:30Z the 25-hour one.
    private static final String ZONED_TRACE = """
            2026-03-28T21:00:00.000000Z\t1
            2026-03-28T22:30:00.000000Z\t2
            2026-03-28T23:00:00.000000Z\t1
            2026-03-28T23:30:00.000000Z\t2
            2026-03-29T00:30:00.000000Z\t3
            2026-03-29T00:59:00.000000Z\t4
            2026-03-29T01:00:00.000000Z\t5
            2026-03-29T12:00:00.000000Z\t6
            2026-03-29T21:30:00.000000Z\t7
            2026-03-29T22:00:00.000000Z\t1
            2026-03-29T23:30:00.000000Z\t2
            2026-03-30T01:00:00.000000Z\t3
            2026-10-24T20:00:00.000000Z\t1
            2026-10-24T21:30:00.000000Z\t2
            2026-10-24T22:00:00.000000Z\t1
            2026-10-24T23:30:00.000000Z\t2
            2026-10-25T00:30:00.000000Z\t3
            2026-10-25T00:59:00.000000Z\t4
            2026-10-25T01:00:00.000000Z\t5
            2026-10-25T12:00:00.000000Z\t6
            2026-10-25T22:30:00.000000Z\t7
            2026-10-25T23:00:00.000000Z\t1
            2026-10-26T00:30:00.000000Z\t2
            """;
    // The same rows off the no-zone control, which is the anti-oracle: it resets on the UTC
    // grid instead and so disagrees at 19 of the 23 rows. No UTC-grid computation can produce
    // ZONED_TRACE, and no zone-grid one can produce this.
    private static final String PLAIN_TRACE = """
            2026-03-28T21:00:00.000000Z\t1
            2026-03-28T22:30:00.000000Z\t2
            2026-03-28T23:00:00.000000Z\t3
            2026-03-28T23:30:00.000000Z\t4
            2026-03-29T00:30:00.000000Z\t1
            2026-03-29T00:59:00.000000Z\t2
            2026-03-29T01:00:00.000000Z\t3
            2026-03-29T12:00:00.000000Z\t4
            2026-03-29T21:30:00.000000Z\t5
            2026-03-29T22:00:00.000000Z\t6
            2026-03-29T23:30:00.000000Z\t7
            2026-03-30T01:00:00.000000Z\t1
            2026-10-24T20:00:00.000000Z\t1
            2026-10-24T21:30:00.000000Z\t2
            2026-10-24T22:00:00.000000Z\t3
            2026-10-24T23:30:00.000000Z\t4
            2026-10-25T00:30:00.000000Z\t1
            2026-10-25T00:59:00.000000Z\t2
            2026-10-25T01:00:00.000000Z\t3
            2026-10-25T12:00:00.000000Z\t4
            2026-10-25T22:30:00.000000Z\t5
            2026-10-25T23:00:00.000000Z\t6
            2026-10-26T00:30:00.000000Z\t1
            """;

    // The wall time the non-midnight case anchors on. 02:30 local does not exist on
    // Europe/Berlin's spring-forward day - the clocks jump from 02:00 to 03:00 - and it
    // happens twice on the fall-back day.
    private static final String NON_MIDNIGHT_ANCHOR_TIME = "02:30";
    // The three hours the non-midnight case trickles corrections into, each in a closed
    // segment well below the frontier. assertSegmentBounds() reads each one's bounds off the
    // plan before the trickle that depends on it runs.
    //
    // The gap day, whose segment B opens at the transition, 2026-03-29T01:00Z: the first
    // instant whose wall clock reads 02:30 or later.
    private static final String NON_MIDNIGHT_GAP_DAY_HOUR = "2026-03-29T12:";
    // The day below the fall-back, whose segment D = 2026-10-24T00:30Z ends at the first
    // 02:30 of the fall-back day, 2026-10-25T00:30Z under CEST.
    private static final String NON_MIDNIGHT_FALL_BACK_EVE_HOUR = "2026-10-24T21:";
    // And an ordinary segment, C = 2026-03-30T00:30Z: the day directly above the gap.
    private static final String NON_MIDNIGHT_ORDINARY_HOUR = "2026-03-30T12:";
    // The instants the non-midnight case drives, each one pinned to a Europe/Berlin
    // 02:30-local segment below. Nothing here reads the machine's clock, default zone or
    // locale.
    private static final ObjList<String> NON_MIDNIGHT_DST_INSTANTS = new ObjList<>();
    // What the 02:30 'Europe/Berlin' view holds for TRACE_ACCOUNT. Hand-computed off the
    // zone's rules: a bucket starts at the first instant whose wall clock reads 02:30 or
    // later, which is 01:30Z under CET and 00:30Z under CEST.
    //
    // The row at 2026-03-29T01:00Z is the transition instant. Berlin jumps from 02:00 to 03:00
    // there, so it is the first instant past the 02:30 that never happened, and it opens the
    // gap day's bucket. The row at 2026-10-25T01:00Z reads 02:00 CET, once the clocks have gone
    // back, and stays in the bucket the first 02:30 opened half an hour earlier.
    private static final String NON_MIDNIGHT_ZONED_TRACE = """
            2026-03-28T21:00:00.000000Z\t1
            2026-03-28T22:30:00.000000Z\t2
            2026-03-28T23:00:00.000000Z\t3
            2026-03-29T00:30:00.000000Z\t4
            2026-03-29T00:59:00.000000Z\t5
            2026-03-29T01:00:00.000000Z\t1
            2026-03-29T12:00:00.000000Z\t2
            2026-03-29T21:30:00.000000Z\t3
            2026-03-29T23:30:00.000000Z\t4
            2026-03-30T01:00:00.000000Z\t1
            2026-10-24T20:00:00.000000Z\t1
            2026-10-24T23:30:00.000000Z\t2
            2026-10-25T00:30:00.000000Z\t1
            2026-10-25T00:59:00.000000Z\t2
            2026-10-25T01:00:00.000000Z\t3
            2026-10-25T12:00:00.000000Z\t4
            2026-10-25T22:30:00.000000Z\t5
            2026-10-26T00:30:00.000000Z\t6
            """;
    // The same rows off the no-zone control, which resets on 02:30 UTC instead and so
    // disagrees at 11 of the 18 rows.
    private static final String NON_MIDNIGHT_PLAIN_TRACE = """
            2026-03-28T21:00:00.000000Z\t1
            2026-03-28T22:30:00.000000Z\t2
            2026-03-28T23:00:00.000000Z\t3
            2026-03-29T00:30:00.000000Z\t4
            2026-03-29T00:59:00.000000Z\t5
            2026-03-29T01:00:00.000000Z\t6
            2026-03-29T12:00:00.000000Z\t1
            2026-03-29T21:30:00.000000Z\t2
            2026-03-29T23:30:00.000000Z\t3
            2026-03-30T01:00:00.000000Z\t4
            2026-10-24T20:00:00.000000Z\t1
            2026-10-24T23:30:00.000000Z\t2
            2026-10-25T00:30:00.000000Z\t3
            2026-10-25T00:59:00.000000Z\t4
            2026-10-25T01:00:00.000000Z\t5
            2026-10-25T12:00:00.000000Z\t1
            2026-10-25T22:30:00.000000Z\t2
            2026-10-26T00:30:00.000000Z\t3
            """;

    static {
        // The day below the spring-forward, the 23-hour day itself, and the day above it. The
        // two rows at 23:00Z and 23:30Z are the head a UTC-grid segment start would drop, and
        // the row at 2026-03-29T22:00Z the first of the next civil day - two hours before the
        // UTC day it sits in ends.
        DST_INSTANTS.add("2026-03-28T21:00:00.000000Z");
        DST_INSTANTS.add("2026-03-28T22:30:00.000000Z");
        DST_INSTANTS.add("2026-03-28T23:00:00.000000Z");
        DST_INSTANTS.add("2026-03-28T23:30:00.000000Z");
        DST_INSTANTS.add("2026-03-29T00:30:00.000000Z");
        DST_INSTANTS.add("2026-03-29T00:59:00.000000Z");
        DST_INSTANTS.add("2026-03-29T01:00:00.000000Z");
        DST_INSTANTS.add("2026-03-29T12:00:00.000000Z");
        DST_INSTANTS.add("2026-03-29T21:30:00.000000Z");
        DST_INSTANTS.add("2026-03-29T22:00:00.000000Z");
        DST_INSTANTS.add("2026-03-29T23:30:00.000000Z");
        DST_INSTANTS.add("2026-03-30T01:00:00.000000Z");
        // And the same three around the fall-back. 2026-10-25T22:30Z is the twenty-fifth hour
        // of its civil day, which a fixed 24-hour stride would have handed to the next one.
        DST_INSTANTS.add("2026-10-24T20:00:00.000000Z");
        DST_INSTANTS.add("2026-10-24T21:30:00.000000Z");
        DST_INSTANTS.add("2026-10-24T22:00:00.000000Z");
        DST_INSTANTS.add("2026-10-24T23:30:00.000000Z");
        DST_INSTANTS.add("2026-10-25T00:30:00.000000Z");
        DST_INSTANTS.add("2026-10-25T00:59:00.000000Z");
        DST_INSTANTS.add("2026-10-25T01:00:00.000000Z");
        DST_INSTANTS.add("2026-10-25T12:00:00.000000Z");
        DST_INSTANTS.add("2026-10-25T22:30:00.000000Z");
        DST_INSTANTS.add("2026-10-25T23:00:00.000000Z");
        DST_INSTANTS.add("2026-10-26T00:30:00.000000Z");

        // The same two transitions read on the 02:30 local grid. The Berlin segments the
        // rows fall into, in order:
        //   A = 2026-03-28T01:30Z (02:30 CET), the day below the gap
        //   B = 2026-03-29T01:00Z, the gap day - its 02:30 local never happens, so the bucket
        //       opens at the transition
        //   C = 2026-03-30T00:30Z (02:30 CEST)
        NON_MIDNIGHT_DST_INSTANTS.add("2026-03-28T21:00:00.000000Z");
        NON_MIDNIGHT_DST_INSTANTS.add("2026-03-28T22:30:00.000000Z");
        NON_MIDNIGHT_DST_INSTANTS.add("2026-03-28T23:00:00.000000Z");
        NON_MIDNIGHT_DST_INSTANTS.add("2026-03-29T00:30:00.000000Z");
        NON_MIDNIGHT_DST_INSTANTS.add("2026-03-29T00:59:00.000000Z");
        // The transition instant itself, and the first row of segment B.
        NON_MIDNIGHT_DST_INSTANTS.add("2026-03-29T01:00:00.000000Z");
        // Midday of the gap day, which is where the first corrections land: well inside B and
        // a long way below the frontier, so the decomposition places it in a closed segment.
        NON_MIDNIGHT_DST_INSTANTS.add("2026-03-29T12:00:00.000000Z");
        NON_MIDNIGHT_DST_INSTANTS.add("2026-03-29T21:30:00.000000Z");
        NON_MIDNIGHT_DST_INSTANTS.add("2026-03-29T23:30:00.000000Z");
        NON_MIDNIGHT_DST_INSTANTS.add("2026-03-30T01:00:00.000000Z");
        // And the fall-back, where 02:30 local happens twice:
        //   D = 2026-10-24T00:30Z (02:30 CEST), the segment the second trickle corrects
        //   E = 2026-10-25T00:30Z, the first 02:30 local, under CEST. It holds the hour the
        //       fall-back repeats and ends at 2026-10-26T01:30Z, 02:30 CET
        NON_MIDNIGHT_DST_INSTANTS.add("2026-10-24T20:00:00.000000Z");
        NON_MIDNIGHT_DST_INSTANTS.add("2026-10-24T23:30:00.000000Z");
        NON_MIDNIGHT_DST_INSTANTS.add("2026-10-25T00:30:00.000000Z");
        NON_MIDNIGHT_DST_INSTANTS.add("2026-10-25T00:59:00.000000Z");
        // The first row of the repeated hour: it reads 02:00 CET and stays in E.
        NON_MIDNIGHT_DST_INSTANTS.add("2026-10-25T01:00:00.000000Z");
        NON_MIDNIGHT_DST_INSTANTS.add("2026-10-25T12:00:00.000000Z");
        NON_MIDNIGHT_DST_INSTANTS.add("2026-10-25T22:30:00.000000Z");
        NON_MIDNIGHT_DST_INSTANTS.add("2026-10-26T00:30:00.000000Z");
    }

    // The anchor time the running case builds its views on. JUnit builds a fresh instance
    // of this class per case, so this initializer runs for each of them and every case that
    // does not assign over it keeps the midnight coverage it had before the non-midnight
    // one existed.
    private String anchorTime = ANCHOR_TIME;

    @Before
    @Override
    public void setUp() {
        super.setUp();
        TestUtils.unchecked(() -> createDummyConfiguration());
    }

    @Test
    public void testARunningServerReportsTheZoneAnchoredViewsRepairAsLocalized() throws Exception {
        assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startServer()) {
                Assert.assertTrue(
                        "the server must be running the live view refresh pool this case reads",
                        serverMain.getEngine().getConfiguration().isLiveViewRefreshEnabled()
                );
                try (Connection conn = getConnection("admin", "quest", PG_PORT)) {
                    execute(conn, "CREATE TABLE " + BASE + " ("
                            + "created_at TIMESTAMP, "
                            + "account_id SYMBOL NOCACHE INDEX CAPACITY 4, "
                            + "amount DOUBLE"
                            + ") TIMESTAMP(created_at) PARTITION BY HOUR WAL");
                    execute(conn, "INSERT INTO " + BASE + " VALUES " + hourRows(FIRST_HOUR, 1, HEAD_MINUTE));
                    awaitRowCount(conn, BASE, rowsPerHour());

                    // The view under test, and the plain UTC-wall-time anchor as its control.
                    // Both read the same base and are refreshed by the same pool, so a
                    // difference between the two readings below is the zone and nothing else.
                    execute(conn, createLiveView(VIEW_ZONED, ANCHOR_ZONE));
                    execute(conn, createLiveView(VIEW_PLAIN, null));
                    awaitRowCount(conn, VIEW_ZONED, rowsPerHour());
                    awaitRowCount(conn, VIEW_PLAIN, rowsPerHour());

                    // Reading one: the preflight, which the view's SELECT alone decides. The
                    // zoned anchor desugars to timestamp_floor_utc, whose buckets are 23 or
                    // 25 hours wide across a transition - the shape that used to leave the
                    // planner with no segment bound at all, and the gate naming the missing
                    // dependency for the life of the view.
                    assertGates(conn, VIEW_ZONED, "available", "available");
                    assertGates(conn, VIEW_PLAIN, "available", "available");

                    // The rest of the anchor day, so the cadence seals roots inside the
                    // segment and the refresh frontier ends up standing in it. Each hour lands
                    // as two commits of CHECKPOINT_ROWS rows, minutes 1..16 and 17..32, and
                    // each commit waits for both views to flush it before the next one lands.
                    //
                    // A view seals at most one root per flush, at the flush's last row, so
                    // commits that share a flush share a root. Under FLUSH EVERY 100ms the
                    // commits arrive faster than the flushes do, and waiting on the base alone
                    // let one flush take hours 2..9 at once: the ladder then held roots at
                    // 01:32 and 09:32 only, and every correction resumed from 01:32. Waiting
                    // for the flush gives every commit a flush of its own, and each of those
                    // carries the CHECKPOINT_ROWS rows the row trigger needs. That puts a root
                    // at minutes 16 and 32 of hours 1..9. Hour 0 landed above as the single
                    // 32-row seed commit, so its only root sits at 00:32 and the ladder reads
                    // 00:32, 01:16, 01:32, ..., 09:32.
                    long baseRows = rowsPerHour();
                    for (int hour = FIRST_HOUR + 1; hour < FIRST_HOUR + HOURS; hour++) {
                        for (int minute = 1; minute < HEAD_MINUTE; minute += CHECKPOINT_ROWS) {
                            execute(conn, "INSERT INTO " + BASE + " VALUES "
                                    + hourRows(hour, minute, minute + CHECKPOINT_ROWS - 1));
                            baseRows += CHECKPOINT_ROWS;
                            awaitRowCount(conn, BASE, baseRows);
                            final long commitSeqTxn = queryLong(
                                    conn,
                                    "SELECT sequencerTxn FROM wal_tables() WHERE name = '" + BASE + "'"
                            );
                            awaitFlushed(conn, VIEW_ZONED, commitSeqTxn);
                            awaitFlushed(conn, VIEW_PLAIN, commitSeqTxn);
                        }
                    }
                    awaitRowCount(conn, VIEW_ZONED, baseRows);
                    awaitRowCount(conn, VIEW_PLAIN, baseRows);

                    // Reading two: the trickle. Each correction lands a few minutes under the
                    // head of the last batch, which is the reported symptom's own shape - a
                    // row a minute or two late, forever, with no sealed root below it.
                    final StringSink readings = new StringSink();
                    // The latest published reading of each view, which the next pass waits
                    // to see its repair move. Before the first pass it is what the in-order
                    // ladder left, which no repair has touched.
                    Reading zonedLast = read(conn, VIEW_ZONED);
                    Reading plainLast = read(conn, VIEW_PLAIN);
                    // The reading the settled window opened on: the one published before its
                    // first pass, so what follows measures exactly the window's repairs rather
                    // than the whole run or all but the first of them.
                    Reading zonedAtSettle = null;
                    int settled = 0;
                    for (int pass = 1; pass <= TRICKLE_PASSES; pass++) {
                        execute(conn, "INSERT INTO " + BASE + " VALUES "
                                + row(FIRST_HOUR + HOURS - 1, HEAD_MINUTE - pass, 1));
                        baseRows++;
                        awaitRowCount(conn, BASE, baseRows);
                        awaitRowCount(conn, VIEW_ZONED, baseRows);
                        awaitRowCount(conn, VIEW_PLAIN, baseRows);

                        final Reading zoned = awaitRepairReading(conn, VIEW_ZONED, zonedLast);
                        final Reading plain = awaitRepairReading(conn, VIEW_PLAIN, plainLast);
                        readings.put("pass ").put(pass)
                                .put(": zoned=").put(zoned.toString())
                                .put(" plain=").put(plain.toString()).put('\n');

                        // The denial that used to be reported on every repair, forever. It is
                        // a compile-time property of the anchor's shape, so one sighting at
                        // any pass is the gap rather than a slow ladder.
                        Assert.assertNotEquals(
                                "the zone anchor's dependency must stay covered, readings:\n" + readings,
                                "incomplete dependency",
                                zoned.denial
                        );
                        // The 2026-07-31 incident's own symptom was a view that went
                        // invalid; neither of these may leave the healthy state.
                        Assert.assertEquals("active", zoned.status);
                        Assert.assertEquals("active", plain.status);

                        if ("resume from anchor".equals(zoned.disposition)) {
                            if (settled == 0) {
                                zonedAtSettle = zonedLast;
                            }
                            settled++;
                        } else {
                            settled = 0;
                        }
                        zonedLast = zoned;
                        plainLast = plain;
                        if (settled == SETTLED_PASSES) {
                            break;
                        }
                    }
                    Assert.assertEquals(
                            "the zone-anchored view's repair must settle on a localized resume, readings:\n"
                                    + readings,
                            SETTLED_PASSES,
                            settled
                    );

                    // The control settles the same way. That is the second half of the claim:
                    // the zoned shape costs what the plain shape costs at the reading an
                    // operator takes, rather than merely costing less than it used to.
                    Assert.assertEquals(
                            "the no-zone control must settle the same way, readings:\n" + readings,
                            zonedLast.disposition,
                            plainLast.disposition
                    );
                    Assert.assertTrue(
                            "a localized resume must have replayed rows, readings:\n" + readings,
                            zonedLast.resumeReplayRows > zonedAtSettle.resumeReplayRows
                    );
                    // No rebuild ran across the settled window, so nothing below re-read the
                    // segment: the boundary-replay counter has not moved.
                    Assert.assertEquals(
                            "the settled passes must take the resume, not the rebuild, readings:\n" + readings,
                            zonedAtSettle.boundaryReplayRows,
                            zonedLast.boundaryReplayRows
                    );
                    // And the scan stays a tail rather than the view. The anchor day left the
                    // 00:32 seed root and then a root every CHECKPOINT_ROWS view rows from 01:16
                    // on, and the corrections all land in the last hour above its minute-16
                    // root, since TRICKLE_PASSES is below CHECKPOINT_ROWS. A resume from that
                    // root reads at most the CHECKPOINT_ROWS rows above it plus the corrections
                    // the trickle has inserted there, which is what a whole-range resume reads;
                    // a keyed one reads only the corrected account's share of them. The window
                    // holds SETTLED_PASSES such repairs - a bound the view's own size, HOURS,
                    // does not enter. The bound rejects a window whose passes all resume
                    // whole-range from an older root, though one mixing a single such pass from
                    // 08:32 with two from that root can fit. It also rejects a rebuild, a
                    // whole-view scan and a keyed resume from the roots the day opened with: one
                    // from 01:32 reads at least 102 rows, and one from the 00:32 seed root at
                    // least 114. It does not pin the keyed route to that root, though: a keyed
                    // resume from a root up to five hours stale (04:16, when the window opens at
                    // pass 1) still fits.
                    final long scanned = zonedLast.replayScanRows - zonedAtSettle.replayScanRows;
                    Assert.assertTrue(
                            "the settled passes scanned " + scanned + " of a " + baseRows
                                    + "-row view, expected the tail above the anchor, readings:\n" + readings,
                            scanned <= (long) SETTLED_PASSES * (CHECKPOINT_ROWS + TRICKLE_PASSES)
                    );

                    // And the localization did not cost a row: both views still equal a
                    // from-base recompute over their own anchor.
                    assertMatchesRecompute(conn, VIEW_ZONED, ANCHOR_ZONE);
                    assertMatchesRecompute(conn, VIEW_PLAIN, null);
                }
            }
        });
    }

    @Test
    public void testTheZoneAnchoredViewSurvivesBothDaylightSavingTransitions() throws Exception {
        assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startServer()) {
                Assert.assertTrue(
                        "the server must be running the live view refresh pool this case reads",
                        serverMain.getEngine().getConfiguration().isLiveViewRefreshEnabled()
                );
                try (Connection conn = getConnection("admin", "quest", PG_PORT)) {
                    execute(conn, "CREATE TABLE " + BASE + " ("
                            + "created_at TIMESTAMP, "
                            + "account_id SYMBOL NOCACHE INDEX CAPACITY 4, "
                            + "amount DOUBLE"
                            + ") TIMESTAMP(created_at) PARTITION BY HOUR WAL");
                    execute(conn, "INSERT INTO " + BASE + " VALUES " + accountRows(DST_INSTANTS.getQuick(0)));
                    long baseRows = ACCOUNT_COUNT;
                    awaitRowCount(conn, BASE, baseRows);

                    execute(conn, createLiveView(VIEW_ZONED, ANCHOR_ZONE));
                    execute(conn, createLiveView(VIEW_PLAIN, null));
                    awaitRowCount(conn, VIEW_ZONED, baseRows);
                    awaitRowCount(conn, VIEW_PLAIN, baseRows);
                    assertGates(conn, VIEW_ZONED, "available", "available");
                    assertGates(conn, VIEW_PLAIN, "available", "available");

                    // One commit per instant, so the cadence seals roots between the rows a
                    // civil day straddles rather than under the whole day at once.
                    for (int i = 1, n = DST_INSTANTS.size(); i < n; i++) {
                        execute(conn, "INSERT INTO " + BASE + " VALUES " + accountRows(DST_INSTANTS.getQuick(i)));
                        baseRows += ACCOUNT_COUNT;
                        awaitRowCount(conn, BASE, baseRows);
                    }
                    awaitRowCount(conn, VIEW_ZONED, baseRows);
                    awaitRowCount(conn, VIEW_PLAIN, baseRows);

                    // Corrections in the middle of one transition day at a time, one minute
                    // deeper each pass. Midday is well above the day's own start and well below
                    // its end, which is exactly where a segment bound taken off the UTC grid
                    // rather than the zone's would place its floor an hour too high on the
                    // spring-forward day and two hours too high on the fall-back one. The two
                    // days run as separate phases so each repair localizes inside one of them
                    // rather than inside an interval spanning both.
                    final StringSink readings = new StringSink();
                    // Both civil days carry both bounds: the 23-hour one and the 25-hour one.
                    // Read off the plan rather than assumed, for the same reason the
                    // non-midnight case reads it.
                    assertSegmentBounds("2026-03-29T12:", "2026-03-28T23:00:00.000000Z", "2026-03-29T22:00:00.000000Z");
                    assertSegmentBounds("2026-10-25T12:", "2026-10-24T22:00:00.000000Z", "2026-10-25T23:00:00.000000Z");
                    baseRows = trickleUntilLocalized(conn, "2026-03-29T12:", baseRows, readings);
                    baseRows = trickleUntilLocalized(conn, "2026-10-25T12:", baseRows, readings);

                    // The rows, hand-computed off the zone's rules rather than off a second
                    // copy of the server's arithmetic.
                    Assert.assertEquals(
                            "the zone-anchored view must reset on Berlin local midnight, readings:\n" + readings,
                            ZONED_TRACE,
                            trace(conn, VIEW_ZONED)
                    );
                    Assert.assertEquals(
                            "the no-zone control must reset on UTC midnight, readings:\n" + readings,
                            PLAIN_TRACE,
                            trace(conn, VIEW_PLAIN)
                    );

                    // And every other account, corrections included, against a from-base
                    // recompute over the same floor.
                    assertMatchesRecompute(conn, VIEW_ZONED, ANCHOR_ZONE);
                    assertMatchesRecompute(conn, VIEW_PLAIN, null);
                }
            }
        });
    }

    @Test
    public void testANonMidnightZoneAnchorSurvivesBothDaylightSavingTransitions() throws Exception {
        anchorTime = NON_MIDNIGHT_ANCHOR_TIME;
        assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startServer()) {
                Assert.assertTrue(
                        "the server must be running the live view refresh pool this case reads",
                        serverMain.getEngine().getConfiguration().isLiveViewRefreshEnabled()
                );
                try (Connection conn = getConnection("admin", "quest", PG_PORT)) {
                    execute(conn, "CREATE TABLE " + BASE + " ("
                            + "created_at TIMESTAMP, "
                            + "account_id SYMBOL NOCACHE INDEX CAPACITY 4, "
                            + "amount DOUBLE"
                            + ") TIMESTAMP(created_at) PARTITION BY HOUR WAL");
                    execute(conn, "INSERT INTO " + BASE + " VALUES "
                            + accountRows(NON_MIDNIGHT_DST_INSTANTS.getQuick(0)));
                    long baseRows = ACCOUNT_COUNT;
                    awaitRowCount(conn, BASE, baseRows);

                    execute(conn, createLiveView(VIEW_ZONED, ANCHOR_ZONE));
                    execute(conn, createLiveView(VIEW_PLAIN, null));
                    awaitRowCount(conn, VIEW_ZONED, baseRows);
                    awaitRowCount(conn, VIEW_PLAIN, baseRows);
                    // A non-midnight zoned anchor still compiles to a segment plan, which the
                    // localized repairs below read their bounds from.
                    assertGates(conn, VIEW_ZONED, "available", "available");
                    assertGates(conn, VIEW_PLAIN, "available", "available");

                    // One commit per instant, so the cadence seals roots between the rows a
                    // segment straddles rather than under a whole segment at once.
                    for (int i = 1, n = NON_MIDNIGHT_DST_INSTANTS.size(); i < n; i++) {
                        execute(conn, "INSERT INTO " + BASE + " VALUES "
                                + accountRows(NON_MIDNIGHT_DST_INSTANTS.getQuick(i)));
                        baseRows += ACCOUNT_COUNT;
                        awaitRowCount(conn, BASE, baseRows);
                    }
                    awaitRowCount(conn, VIEW_ZONED, baseRows);
                    awaitRowCount(conn, VIEW_PLAIN, baseRows);

                    // What each trickle below stands on, read off the plan itself. These
                    // are pure arithmetic over the zone table - the same answer on every
                    // run - while the route a live server takes for the same correction is
                    // not, so the premise is asserted where it is deterministic.
                    assertSegmentBounds(NON_MIDNIGHT_GAP_DAY_HOUR, "2026-03-29T01:00:00.000000Z", "2026-03-30T00:30:00.000000Z");
                    assertSegmentBounds(NON_MIDNIGHT_FALL_BACK_EVE_HOUR, "2026-10-24T00:30:00.000000Z", "2026-10-25T00:30:00.000000Z");
                    assertSegmentBounds(NON_MIDNIGHT_ORDINARY_HOUR, "2026-03-30T00:30:00.000000Z", "2026-03-31T00:30:00.000000Z");

                    final StringSink readings = new StringSink();
                    baseRows = trickleUntilLocalized(conn, NON_MIDNIGHT_GAP_DAY_HOUR, baseRows, readings);
                    baseRows = trickleUntilLocalized(conn, NON_MIDNIGHT_FALL_BACK_EVE_HOUR, baseRows, readings);
                    baseRows = trickleUntilLocalized(conn, NON_MIDNIGHT_ORDINARY_HOUR, baseRows, readings);

                    Assert.assertEquals(
                            "the 02:30 zone-anchored view must reset on Berlin local 02:30, readings:\n"
                                    + readings,
                            NON_MIDNIGHT_ZONED_TRACE,
                            trace(conn, VIEW_ZONED)
                    );
                    Assert.assertEquals(
                            "the no-zone control must reset on 02:30 UTC, readings:\n" + readings,
                            NON_MIDNIGHT_PLAIN_TRACE,
                            trace(conn, VIEW_PLAIN)
                    );

                    // And every other account, corrections included, against a from-base
                    // recompute over the same floor. This is the assertion that reads the
                    // corrected account, which is the one a broken fallback moves.
                    assertMatchesRecompute(conn, VIEW_ZONED, ANCHOR_ZONE);
                    assertMatchesRecompute(conn, VIEW_PLAIN, null);
                }
            }
        });
    }

    private static void assertGates(
            Connection conn,
            String view,
            String expectedSegmentGate,
            String expectedKeyedScanGate
    ) throws SQLException {
        try (
                Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery(
                        "SELECT checkpoint_segment_repair_gate, checkpoint_keyed_scan_gate"
                                + " FROM live_views() WHERE view_name = '" + view + "'"
                )
        ) {
            Assert.assertTrue("live_views() must carry a row for '" + view + "'", rs.next());
            Assert.assertEquals(view + " segment repair gate", expectedSegmentGate, rs.getString(1));
            Assert.assertEquals(view + " keyed scan gate", expectedKeyedScanGate, rs.getString(2));
        }
    }

    /**
     * Polls until {@code view} has flushed the base up to {@code baseSeqTxn}. The flush that
     * gets it there seals the cadence's root, when one is due, at its own last row before the
     * view refreshes anything newer. The view's row count cannot say that: a read serves the
     * in-memory lead as well as the table, so the count matches the base up to a whole FLUSH
     * EVERY interval before the flush lands.
     */
    private static void awaitFlushed(Connection conn, String view, long baseSeqTxn) throws Exception {
        TestUtils.assertEventually(
                () -> {
                    final long consumed = queryLong(
                            conn,
                            "SELECT lv_consumed_seqtxn FROM live_views() WHERE view_name = '" + view + "'"
                    );
                    Assert.assertTrue(
                            view + " must flush base seqTxn " + baseSeqTxn + ", flushed " + consumed,
                            consumed >= baseSeqTxn
                    );
                },
                60
        );
    }

    /**
     * Polls until {@code table} holds {@code expected} rows. Ingestion is asynchronous on a
     * running server twice over - the WAL apply job for the base, the refresh pool for a view -
     * so every count this case reads is a poll rather than a snapshot.
     */
    private static void awaitRowCount(Connection conn, String table, long expected) throws Exception {
        TestUtils.assertEventually(
                () -> Assert.assertEquals(
                        table + " row count",
                        expected,
                        queryLong(conn, "SELECT count() FROM " + table)
                ),
                60
        );
    }

    private static void execute(Connection conn, String sql) throws SQLException {
        try (Statement stmt = conn.createStatement()) {
            stmt.execute(sql);
        }
    }

    private static long queryLong(Connection conn, String sql) throws SQLException {
        try (Statement stmt = conn.createStatement(); ResultSet rs = stmt.executeQuery(sql)) {
            Assert.assertTrue("query returned no row: " + sql, rs.next());
            return rs.getLong(1);
        }
    }

    private static TestServerMain startServer() {
        return startWithEnvVariables(
                PropertyKey.CAIRO_LIVE_VIEW_ENABLED.getEnvVarName(), "true",
                PropertyKey.LIVE_VIEW_REFRESH_WORKER_COUNT.getEnvVarName(), "2",
                PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS.getEnvVarName(), String.valueOf(CHECKPOINT_ROWS),
                PropertyKey.HTTP_MIN_ENABLED.getEnvVarName(), "false"
        );
    }

    /**
     * The rows of one anchor day's {@code hour} from {@code firstMinute} to {@code lastMinute}
     * inclusive, as one INSERT tuple list. One row lands per minute and the accounts take the
     * minutes in turn, so minutes 1 to {@link #HEAD_MINUTE} hold {@link #ROWS_PER_ACCOUNT_PER_HOUR}
     * rows of every account.
     */
    private static String hourRows(int hour, int firstMinute, int lastMinute) {
        final StringBuilder rows = new StringBuilder();
        for (int minute = firstMinute; minute <= lastMinute; minute++) {
            if (rows.length() > 0) {
                rows.append(", ");
            }
            rows.append(row(hour, minute, (minute - 1) % ACCOUNT_COUNT + 1));
        }
        return rows.toString();
    }

    /**
     * One INSERT tuple list holding one row per account at {@code instant}, so a whole commit
     * lands on a single point of the timeline and the traces count commits rather than rows.
     */
    private static String accountRows(String instant) {
        final StringBuilder rows = new StringBuilder();
        for (int account = 1; account <= ACCOUNT_COUNT; account++) {
            if (rows.length() > 0) {
                rows.append(", ");
            }
            rows.append("('").append(instant).append("', 'acct-").append(account).append("', 1.0)");
        }
        return rows.toString();
    }

    /**
     * The instant pass {@code pass} of a trickle corrects, inside the hour
     * {@code hourPrefix} names. Read both by the INSERT the pass makes and by the premise
     * assertion that asks the plan what segment it lands in, so the two cannot drift.
     */
    private static String correctionInstant(String hourPrefix, int pass) {
        return hourPrefix + String.format("%02d", TRICKLE_FIRST_MINUTE - pass) + ":00.000000Z";
    }

    /**
     * One correction of pass {@code pass} inside the hour {@code hourPrefix} names, on the
     * account no trace follows.
     */
    private static String trickleRow(String hourPrefix, int pass) {
        return "('" + correctionInstant(hourPrefix, pass) + "', 'acct-" + TRICKLE_ACCOUNT + "', 1.0)";
    }

    private static String row(int hour, int minute, int account) {
        return "('2026-01-05T" + String.format("%02d", hour) + ":" + String.format("%02d", minute)
                + ":00.000000Z', 'acct-" + account + "', 1.0)";
    }

    private static int rowsPerHour() {
        return ACCOUNT_COUNT * ROWS_PER_ACCOUNT_PER_HOUR;
    }

    /**
     * {@code TRACE_ACCOUNT}'s rows of {@code view}, one per line as
     * {@code <timestamp>\t<cumulative_count>}. Reading the count rather than the sum keeps the
     * expected values integers, and since every row carries an amount of one the two carry the
     * same information.
     */
    private static String trace(Connection conn, String view) throws SQLException {
        final StringSink sink = new StringSink();
        try (
                Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery(
                        "SELECT created_at::varchar, cumulative_count FROM " + view
                                + " WHERE account_id = '" + TRACE_ACCOUNT + "' ORDER BY created_at"
                )
        ) {
            while (rs.next()) {
                sink.put(rs.getString(1)).put('\t').put(rs.getLong(2)).put('\n');
            }
        }
        return sink.toString();
    }

    /**
     * The view has to equal a from-base recompute bucketed on the same daily anchor its own
     * window carries, which is a different floor function once a zone is named.
     */
    private void assertMatchesRecompute(Connection conn, String view, String anchorZone) throws SQLException {
        final String origin = "'1970-01-01T" + anchorTime + ":00.000000Z'::timestamp";
        final String bucket = anchorZone == null
                ? "timestamp_floor('1d', created_at, " + origin + ")"
                : "timestamp_floor_utc('1d', created_at, " + origin + ", '+00:00', '" + anchorZone + "')";
        final String recompute = "SELECT created_at, account_id, "
                + "sum(amount) OVER (PARTITION BY account_id, bucket ORDER BY created_at "
                + "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cumulative_sum, "
                + "count(account_id) OVER (PARTITION BY account_id, bucket ORDER BY created_at "
                + "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cumulative_count "
                + "FROM (SELECT created_at, account_id, amount, " + bucket + " AS bucket FROM " + BASE + ")";
        final String stored = "SELECT created_at, account_id, cumulative_sum, cumulative_count FROM " + view;
        Assert.assertEquals(
                view + " has rows the recompute does not",
                0,
                queryLong(conn, "SELECT count() FROM ((" + stored + ") EXCEPT (" + recompute + "))")
        );
        Assert.assertEquals(
                view + " is missing rows the recompute has",
                0,
                queryLong(conn, "SELECT count() FROM ((" + recompute + ") EXCEPT (" + stored + "))")
        );
    }

    /**
     * Asserts the bounds {@link LiveViewCheckpointAnchorPlan} reports for the segment every
     * correction of the trickle at {@code hourPrefix} lands in - the premise that trickle's
     * own assertions rest on, and the one part of it that does not depend on timing.
     * <p>
     * The plan is built at microsecond precision because the base table's {@code TIMESTAMP}
     * column is; {@code LiveViewCheckpointTimeZoneAnchorPlanTest} pins both precisions.
     */
    private void assertSegmentBounds(String hourPrefix, String expectedStart, String expectedEnd) {
        final LiveViewCheckpointAnchorPlan plan = LiveViewCheckpointAnchorPlan.ofTimeZone(
                'd',
                1,
                MicrosTimestampDriver.floor("1970-01-01T" + anchorTime + ":00.000000Z"),
                ColumnType.TIMESTAMP_MICRO,
                ANCHOR_ZONE
        );
        Assert.assertNotNull(
                "ANCHOR DAILY '" + anchorTime + "' '" + ANCHOR_ZONE + "' must carry a segment plan",
                plan
        );
        // Every pass of the trickle, not just the first: the passes walk one minute deeper
        // each time, and a segment boundary between two of them would put them in different
        // segments.
        for (int pass = 1; pass <= TRICKLE_PASSES; pass++) {
            final String instant = correctionInstant(hourPrefix, pass);
            final long ts = MicrosTimestampDriver.floor(instant);
            Assert.assertEquals("segment start at " + instant, MicrosTimestampDriver.floor(expectedStart), plan.getSegmentStart(ts));
            Assert.assertEquals("segment end at " + instant, MicrosTimestampDriver.floor(expectedEnd), plan.getSegmentEndExclusive(ts));
        }
    }

    /**
     * Reads {@code view} once the repair of the latest correction has published its counters,
     * which the view's row count cannot say either. The repair applies its rows first and
     * bumps the {@code o3_*} counters only after it has advanced the consumed seqTxn, sealed
     * the head and cleared its marker, so a reading taken the moment the count matches can
     * still carry the previous repair's counters and disposition. Every correction here
     * replays at least the row it inserted, so both the scan counter and the replayed rows
     * moving past {@code previous} are that repair's own publication.
     */
    private Reading awaitRepairReading(Connection conn, String view, Reading previous) throws Exception {
        TestUtils.assertEventually(
                () -> {
                    final Reading reading = read(conn, view);
                    Assert.assertTrue(
                            view + " must publish the latest correction's repair, previous: " + previous
                                    + " current: " + reading,
                            reading.replayScanRows > previous.replayScanRows
                                    && reading.resumeReplayRows + reading.boundaryReplayRows
                                    > previous.resumeReplayRows + previous.boundaryReplayRows
                    );
                },
                60
        );
        // Read again rather than keep the poll's row. read() takes the disposition ahead of the
        // counters, so the row that showed them moving read its disposition before they moved;
        // this one reads it after, and the repair publishes it in the statement that follows
        // its last counter bump.
        return read(conn, view);
    }

    private String createLiveView(String view, String anchorZone) {
        return "CREATE LIVE VIEW " + view + " FLUSH EVERY 100ms START FROM BEGINNING AS "
                + "SELECT created_at, account_id, "
                + "sum(amount) OVER w AS cumulative_sum, "
                + "count(account_id) OVER w AS cumulative_count "
                + "FROM " + BASE + " "
                + "WINDOW w AS (PARTITION BY account_id ORDER BY created_at "
                + "ANCHOR DAILY '" + anchorTime + "'" + (anchorZone != null ? " '" + anchorZone + "'" : "") + ")";
    }

    /**
     * Trickles corrections into the hour {@code hourPrefix} names until the zone-anchored
     * view's repair settles on a localized rebuild, and returns the base row count that leaves.
     * <p>
     * Settling is the route half of this case's claim. A rebuild that reports
     * {@code localized rebuild} with no denial read {@code [L, H)} off the anchor's own segment
     * bounds - the ones the zone's transition table produced. Every other outcome here is the
     * conservative path: a denial, and a read from the view's own {@code START FROM} boundary
     * that would deliver the same rows without the segment arithmetic ever being consulted. The
     * row assertions cannot tell those two apart, so this one has to.
     * <p>
     * <b>The caller owes this a segment the plan carries both bounds for</b>, asserted with
     * {@link #assertSegmentBounds(String, String, String)} rather than assumed.
     * {@code LiveViewCheckpointSegmentChangeSet.addRow} declines a row whose segment has no
     * representable start or end, so the decomposition never runs, and the union-range plan
     * behind it derives {@code H = EOF} - which prices the rebuild as everything above
     * {@code L} and hands the repair to a resume from any anchor the ladder happens to hold
     * below the correction.
     */
    private long trickleUntilLocalized(
            Connection conn,
            String hourPrefix,
            long baseRows,
            StringSink readings
    ) throws Exception {
        int settled = 0;
        for (int pass = 1; pass <= TRICKLE_PASSES; pass++) {
            execute(conn, "INSERT INTO " + BASE + " VALUES " + trickleRow(hourPrefix, pass));
            baseRows++;
            awaitRowCount(conn, BASE, baseRows);
            awaitRowCount(conn, VIEW_ZONED, baseRows);
            awaitRowCount(conn, VIEW_PLAIN, baseRows);

            final Reading zoned = read(conn, VIEW_ZONED);
            final Reading plain = read(conn, VIEW_PLAIN);
            readings.put(hourPrefix).put(" pass ").put(pass)
                    .put(": zoned=").put(zoned.toString())
                    .put(" plain=").put(plain.toString()).put('\n');

            // The denial that used to be reported on every repair of a zoned anchor, forever.
            // It is a compile-time property of the anchor's shape, so one sighting at any pass
            // is the gap rather than a slow ladder.
            Assert.assertNotEquals(
                    "the zone anchor's dependency must stay covered across a transition, readings:\n"
                            + readings,
                    "incomplete dependency",
                    zoned.denial
            );
            Assert.assertEquals("active", zoned.status);
            Assert.assertEquals("active", plain.status);

            settled = "localized rebuild".equals(zoned.disposition) ? settled + 1 : 0;
            if (settled == SETTLED_PASSES) {
                break;
            }
        }
        Assert.assertEquals(
                "corrections at " + hourPrefix + " must settle on a localized rebuild - anything"
                        + " else is the conservative path, which reads from the view's own boundary"
                        + " and never consults the zone's segment bounds, readings:\n" + readings,
                SETTLED_PASSES,
                settled
        );
        return baseRows;
    }

    private Reading read(Connection conn, String view) throws SQLException {
        try (
                Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery(
                        "SELECT view_status, checkpoint_repair_last_disposition,"
                                + " checkpoint_repair_last_denial, o3_resume_replay_rows,"
                                + " o3_boundary_replay_rows, o3_replay_scan_rows"
                                + " FROM live_views() WHERE view_name = '" + view + "'"
                )
        ) {
            Assert.assertTrue("live_views() must carry a row for '" + view + "'", rs.next());
            final Reading reading = new Reading();
            reading.status = rs.getString(1);
            reading.disposition = rs.getString(2);
            reading.denial = rs.getString(3);
            reading.resumeReplayRows = rs.getLong(4);
            reading.boundaryReplayRows = rs.getLong(5);
            reading.replayScanRows = rs.getLong(6);
            return reading;
        }
    }

    /**
     * One {@code live_views()} row, at the columns the soak protocol reads.
     */
    private static class Reading {
        private long boundaryReplayRows;
        private String denial;
        private String disposition;
        private long replayScanRows;
        private long resumeReplayRows;
        private String status;

        @Override
        public String toString() {
            return "[" + status + " " + disposition + " / " + denial
                    + " resumed=" + resumeReplayRows
                    + " rebuilt=" + boundaryReplayRows
                    + " scanned=" + replayScanRows + "]";
        }
    }
}
