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

package io.questdb.test.cairo.mv;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.mv.ForwardingMatViewStateStore;
import io.questdb.cairo.mv.MatViewRefreshJob;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.mv.MatViewStateStore;
import io.questdb.cairo.mv.MatViewStateStoreImpl;
import io.questdb.cairo.mv.MatViewTimerJob;
import io.questdb.cairo.mv.NoOpMatViewStateStore;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.wal.ApplyWal2TableJob;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.mp.Job;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.QueryAssertion;
import io.questdb.test.tools.ExhaustedReaderPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Sequential model fuzz of user backfill into a materialized view with REFRESH LIMIT. A round runs random operations
 * one at a time on a base table and a REFRESH MANUAL view over it: base rows ahead of and behind the base's newest row,
 * a drop of the newest base partition, a base TRUNCATE and reload of older rows, clock steps both ways, backfills
 * around {@code backfill_max_ts}, REFRESH FULL and INCREMENTAL, SUSPEND and RESUME of the view's WAL, its apply, and
 * REFRESH LIMIT changes. A refresh sometimes runs base rows, clock steps, backfills and a limit shrink in its seams: at
 * its base snapshot, before and after it publishes its running floor, and between its batch commits. Each backfill
 * carries a symbol of its own, so the model knows every accepted and refused row.
 * <p>
 * The round's model follows what bounds a refresh's range under REFRESH LIMIT L, in hours: an accepted backfill
 * records its bucket end plus the limit of its check in the accepted-backfill frontier, and the view's WAL apply
 * records the same in the backfill frontier; a refresh stages the floor of
 * {@code max(min(max(base_ts, the view's newest row), now) - L, backfill frontier - L, the floor committed under L)},
 * commits it once it writes rows, and replaces from that boundary raised by the accepted-backfill frontier minus L.
 * After each refresh, the floor it committed, if any, is the one the model staged for it.
 * <p>
 * Oracle, at the end of a round, after the view's WAL applied and a last REFRESH FULL:
 * <ul>
 * <li>every accepted backfill is in the view exactly once, at its timestamp, and no refused one is; an ALTER that
 * extends the limit may overwrite the backfills accepted before it, as documented, so those count at most once;</li>
 * <li>the view's accepted-backfill frontier, its backfill frontier and the last FULL's published floor are the
 * model's;</li>
 * <li>the buckets from the lower bound of the last FULL's range, by the model, equal the view's SQL on the base.</li>
 * </ul>
 * The budget: {@code questdb.fuzz.matview.backfill.rounds} rounds per test. The restart test ends each round with a
 * restart and the last FULL before the view's WAL applies, so the boot load has to seed the frontier.
 * <p>
 * The period rounds run a view with a {@code PERIOD} of 6 hours or a day on the UTC grid, with a DELAY of up to 2
 * hours, refreshed IMMEDIATE, EVERY 1h or MANUAL, and MatViewTimerJob on the test clock. Their operations: base rows
 * ahead of and behind the newest one, clock steps forward, rarely back, the clock moved to the end of a period plus its
 * delay and the period refresh run there, backfills around {@code backfill_max_ts}, also in the seams of the period
 * refresh, REFRESH INCREMENTAL and FULL, SUSPEND and RESUME of the view's WAL, REFRESH LIMIT shrinks and rarer
 * extends, a backfill near {@code backfill_max_ts} followed by a shrink, and ALTER ... SET REFRESH that changes the
 * LENGTH, switches between MANUAL and a period timer, or adds or removes the period. A view with a period timer needs a
 * REFRESH LIMIT that covers its LENGTH plus DELAY, and the round asserts the DDL refusal of every limit and definition
 * that does not. A restart round ends with a restart while the view's WAL holds accepted backfills, then either a
 * period refresh before the WAL applies them, or the WAL applies them, and a FULL refresh of the view without a period
 * and ALTER ... SET REFRESH IMMEDIATE PERIOD make the next period refresh start at the base's first row. The period
 * rounds drop no base partition: a period refresh recomputes only the buckets of the base's partitions, and the view
 * rows of a dropped one would differ from the base there.
 * <p>
 * The period round's model records positions, never anchors: the highest bucket end of the backfills accepted since the
 * engine started, plus, after a restart, of those its view's WAL had not applied, and of the backfills the view's WAL
 * applied. Oracle:
 * <ul>
 * <li>{@code backfill_max_ts} is the floor of the earliest of {@code min(max(base_ts), now) - LIMIT}, the committed and
 * the running refresh floors and, for a period view, {@code min(lastPeriodHi, start of the incomplete period)}; a
 * backfill is accepted exactly when its bucket ends at or below it;</li>
 * <li>the view's state holds the model's two positions;</li>
 * <li>after the period refresh at a period's end, the buckets from the floor of the highest of the previous
 * lastPeriodHi, or the base's first row, and the two positions up to the new lastPeriodHi equal the view's SQL on the
 * base. The round checks an IMMEDIATE view, on which only the period refresh runs then, and an EVERY view when one
 * period completed and the clock stands at or above every earlier one: the incremental refresh that its timer runs at
 * the same time then computes the period whole too, given the limit the DDL enforces, where it could otherwise leave
 * part of the period out, see #8725. A MANUAL view is not checked;</li>
 * <li>at the end, every accepted backfill is in the view exactly once, at its timestamp, and no refused one is; an
 * ALTER that extends the limit may overwrite the backfills accepted before it, as documented, so those count at most
 * once.</li>
 * </ul>
 * <p>
 * The unlimited rounds run a REFRESH MANUAL view that starts without REFRESH LIMIT. Their operations: base rows ahead of
 * and behind the newest one, clock steps, backfills while the view has a limit, REFRESH FULL and INCREMENTAL, and ALTER
 * ... SET REFRESH LIMIT that adds a limit or removes it. A refresh that starts without a limit adds one in one of its
 * seams, so that the check takes backfill while the refresh runs on the definition it read: between a FULL's two reads
 * of the definition, at its base snapshot, before and after a refresh publishes the floor of its lowest bucket, and
 * between its batch commits. Backfills follow in its seams, inside the base's range, in its gaps, below its first row
 * and around {@code backfill_max_ts}. Oracle, after every refresh and at the end, once the view's WAL applied: every
 * accepted backfill is in the view exactly once, at its timestamp, and no refused one is, and every refusal is the
 * managed-zone refusal; an ALTER that removes the limit may overwrite the backfills accepted before it, as documented,
 * so those count at most once. An ALTER that adds the limit sometimes waits in the view's WAL while a backfill through a
 * WAL writer of the view, a handle past the backfill gate as a cached ILP or QWP table handle is, meets the commit-time
 * check, which refuses it with the refusal a later write can pass; an ALTER that adds the limit and one that removes it
 * sometimes apply in one WAL apply run, after which a backfill gets the refusal no later write can pass; and a round
 * sometimes ends with a restart while an ALTER that adds the limit waits in the view's WAL, sometimes followed by one that
 * removes it or by ALTER ... AS, where the restarted engine refuses a backfill as one a later write can pass until the
 * WAL applies, and then as the final limit decides.
 * <p>
 * The unlimited period rounds run a REFRESH IMMEDIATE view that starts without REFRESH LIMIT and without a period. It
 * gets a PERIOD of 6 hours or a day on the UTC grid, with a DELAY of up to 2 hours, by ALTER ... SET REFRESH while it
 * has no limit, which leaves lastPeriodHi unset, so the period timer's first refresh after it reads no limit and starts
 * at the base's first row. Their operations: base rows and the refreshes of their commits, clock steps forward,
 * backfills while the view has a limit, the period timer's refresh at the end of a period, ALTER that adds the period,
 * ALTER that removes it with a REFRESH FULL, which clears lastPeriodHi, and ALTER ... SET REFRESH LIMIT that adds a limit
 * that covers the LENGTH plus DELAY, or removes it. A period refresh that starts without a limit adds one before or right
 * after it publishes the floor of its lowest bucket, where it plans again under the limit, or between its batch commits,
 * a backfill follows in the same seam, and more in its other seams. Same oracle as the unlimited rounds.
 * <p>
 * In every round, a quarter of the backfills, those in a refresh's seams included, run while queries hold every pooled
 * reader of the view, see {@link BackfillInserter}. The check accepts and refuses by the same rules then. Before the
 * view's first refresh and after a restart, it looks for read-only partitions in the view's files instead. A refresh
 * finds none, which spares the checks after it the look; {@link MatViewSealedZoneTest} fuzzes a view with read-only
 * partitions.
 */
public class MatViewBackfillProtectionFuzzTest extends AbstractCairoTest {
    private static final long HOUR_MICROS = 3_600_000_000L;
    private static final int[] LIMIT_HOURS = {1, 2, 3, 6};
    private static final Log LOG = LogFactory.getLog(MatViewBackfillProtectionFuzzTest.class);
    // the refusal of a view without REFRESH LIMIT and none on its way
    private static final String GATE_REFUSAL = "cannot modify materialized view [view=price_1h]";
    private static final String MANAGED_ZONE_REFUSAL = "backfill row falls in or past the managed zone of materialized view [view=price_1h";
    private static final long MINUTE_MICROS = 60_000_000L;
    private static final String PERIOD_BACKFILL_MAX_TS_SQL = "SELECT backfill_max_ts FROM materialized_views() WHERE view_name = 'price_1h'";
    private static final int PERIOD_EVERY = 1;
    private static final int PERIOD_IMMEDIATE = 0;
    private static final String PERIOD_LIMIT_REFUSAL = "REFRESH LIMIT must cover PERIOD LENGTH plus DELAY";
    // the refusal of a view without REFRESH LIMIT that gains one once its WAL applies an ALTER
    private static final String PENDING_LIMIT_REFUSAL = "cannot modify materialized view until its REFRESH LIMIT applies [view=price_1h]";
    // a REFRESH LIMIT below, at and above LENGTH plus DELAY of each period the round draws
    private static final int[] PERIOD_LIMIT_HOURS = {1, 3, 6, 7, 8, 12, 24, 25, 26, 30, 48};
    private static final int PERIOD_MANUAL = 2;
    private static final String ROUNDS_PROPERTY = "questdb.fuzz.matview.backfill.rounds";
    private static final long START_MICROS = parseFloorPartialTimestamp("2024-09-12T00:00:00.000000Z");
    private static final int STEPS_PER_PERIOD_ROUND = 40;
    private static final int STEPS_PER_ROUND = 30;
    // fewer than an unlimited round's: a third of them moves the clock to the end of a period, a day on for a daily
    // period, and every FULL and every period refresh from the base's first row recomputes the base's whole span, one
    // bucket per commit
    private static final int STEPS_PER_UNLIMITED_PERIOD_ROUND = 20;
    private static final int STEPS_PER_UNLIMITED_ROUND = 30;
    // The seams of a refresh in an unlimited round, see unlimitedRoundRefresh(): between a FULL's two reads of the
    // definition, at a FULL's base snapshot, before the publication of the lowest bucket's floor, right after it, at a
    // batch commit, and at the REFRESH LIMIT protocol's own publication.
    private static final int UNLIMITED_SEAM_AFTER_LOWEST_BUCKET_PUBLICATION = 3;
    private static final int UNLIMITED_SEAM_BATCH = 4;
    private static final int UNLIMITED_SEAM_BEFORE_PUBLICATION = 2;
    private static final int UNLIMITED_SEAM_BETWEEN_FULL_READS = 0;
    private static final int UNLIMITED_SEAM_LIMIT_PROTOCOL_PUBLICATION = 5;
    private static final int UNLIMITED_SEAM_SNAPSHOT = 1;
    private static final String VIEW_SQL = "SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h";

    @Override
    @Before
    public void setUp() {
        super.setUp();
        // SUSPEND WAL holds backfills unapplied
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        // one bucket per query step and one row per batch, so a refresh commits between its buckets
        setProperty(PropertyKey.CAIRO_MAT_VIEW_ROWS_PER_QUERY_ESTIMATE, 1);
        setProperty(PropertyKey.CAIRO_MAT_VIEW_INSERT_AS_SELECT_BATCH_SIZE, 1);
    }

    @Test
    public void testBackfillSurvivesRefreshesFuzz() throws Exception {
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final BackfillInserter inserter = new BackfillInserter(TestUtils.generateRandom(LOG));
        final int rounds = Integer.getInteger(ROUNDS_PROPERTY, 3);
        final ShapeCounts counts = new ShapeCounts();
        assertMemoryLeak(() -> {
            for (int round = 0; round < rounds; round++) {
                LOG.info().$("fuzz: backfill protection round ").$(round).$();
                runRound(rnd, inserter, counts, false);
            }
        });
        LOG.info().$("fuzz: backfill protection shapes ").$(counts.toString()).$();
    }

    @Test
    public void testBackfillSurvivesRestartFuzz() throws Exception {
        // Rounds that end with a restart while the view's WAL holds accepted backfills, which each round makes sure of,
        // and the last FULL before the view's WAL applies them.
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final BackfillInserter inserter = new BackfillInserter(TestUtils.generateRandom(LOG));
        final int rounds = Integer.getInteger(ROUNDS_PROPERTY, 3);
        final ShapeCounts counts = new ShapeCounts();
        assertMemoryLeak(() -> {
            for (int round = 0; round < rounds; round++) {
                LOG.info().$("fuzz: backfill protection restart round ").$(round).$();
                runRound(rnd, inserter, counts, true);
            }
        });
        LOG.info().$("fuzz: backfill protection shapes ").$(counts.toString()).$();
        Assert.assertEquals(counts.toString(), rounds, counts.restartWithUnappliedBackfill);
    }

    @Test
    public void testBackfillSurvivesUnappliedLimitChangeRestartAndPromoteFuzz() throws Exception {
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final int rounds = Integer.getInteger(ROUNDS_PROPERTY, 12);
        final UnappliedLimitChangeShapeCounts counts = new UnappliedLimitChangeShapeCounts();
        assertMemoryLeak(() -> {
            for (int round = 0; round < rounds; round++) {
                LOG.info().$("fuzz: unapplied limit change restart/promote round ").$(round).$();
                runUnappliedLimitChangeRound(rnd, counts, round);
            }
        });
        LOG.info().$("fuzz: unapplied limit change shapes ").$(counts.toString()).$();
    }

    @Test
    public void testBackfillSurvivesUnlimitedRefreshFuzz() throws Exception {
        // The unlimited rounds, see the class comment.
        final Rnd rnd = TestUtils.generateRandom(LOG);
        // A separate Rnd for the shapes of a limit that waits in the view's WAL keeps the rounds each seed of rnd draws.
        final Rnd pendingLimitRnd = TestUtils.generateRandom(LOG);
        final BackfillInserter inserter = new BackfillInserter(TestUtils.generateRandom(LOG));
        final int rounds = Integer.getInteger(ROUNDS_PROPERTY, 3);
        final UnlimitedShapeCounts counts = new UnlimitedShapeCounts();
        assertMemoryLeak(() -> {
            for (int round = 0; round < rounds; round++) {
                LOG.info().$("fuzz: unlimited backfill protection round ").$(round).$();
                runUnlimitedRound(rnd, pendingLimitRnd, inserter, counts);
            }
        });
        LOG.info().$("fuzz: unlimited backfill protection shapes ").$(counts.toString()).$();
    }

    @Test
    public void testBackfillSurvivesUnlimitedPeriodRefreshFuzz() throws Exception {
        // The unlimited period rounds, see the class comment.
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final BackfillInserter inserter = new BackfillInserter(TestUtils.generateRandom(LOG));
        final int rounds = Integer.getInteger(ROUNDS_PROPERTY, 3);
        final UnlimitedShapeCounts counts = new UnlimitedShapeCounts();
        assertMemoryLeak(() -> {
            for (int round = 0; round < rounds; round++) {
                LOG.info().$("fuzz: unlimited period backfill protection round ").$(round).$();
                runUnlimitedPeriodRound(rnd, inserter, counts);
            }
        });
        LOG.info().$("fuzz: unlimited period backfill protection shapes ").$(counts.toString()).$();
    }

    @Test
    public void testFuzzReachesEveryShape() throws Exception {
        // Pins that the generator reaches each shape the protocol guards, over a fixed seed: a refresh after the anchor
        // moved back below an accepted, unapplied backfill's; backfills accepted and refused while a refresh runs; a
        // limit shrink while a refresh runs. testBackfillSurvivesRestartFuzz pins the restart with an unapplied
        // accepted backfill on every run.
        // The period rounds, over a fixed seed of their own, reach: a backfill that the period cap refuses and the own
        // floor would accept; a period refresh whose fold of an accepted position raised its lower bound; a checked
        // period refresh after ALTER ... SET REFRESH ... PERIOD on a view that held backfills; backfills during a
        // period refresh; a period computed whole after a limit shrink that followed a backfill near
        // backfill_max_ts; and a period refresh after a restart whose fold raised its lower bound. The unlimited rounds,
        // over a fixed seed of their own, reach a limit added while a refresh that read none runs: between a FULL's two
        // reads of the definition, before and right after an incremental refresh publishes its lowest bucket's floor,
        // where it plans again under the limit, and where a refresh runs to its end without one; and backfills
        // accepted and refused while such a refresh runs. The unlimited period rounds, over a fixed seed of their own,
        // reach the same for the period timer's refresh: a limit added in its seams, before and right after it publishes
        // its lowest bucket's floor, where it plans again under the limit, and between its batch commits, and backfills
        // accepted and refused while it runs, among them backfills that a refresh starting at the base's first row would
        // replace if it did not plan again under the limit. The unlimited rounds' shapes of a limit that waits in the view's
        // WAL, over a fixed seed of their own, reach a backfill refused while an ALTER that adds the limit waits, ALTERs
        // that add and remove the limit in one WAL apply run, and a restart while one that adds it waits. The backfills
        // of all of them, over a fixed seed of their own, reach ones accepted and refused while queries hold every
        // pooled reader of the view. All run in one block: the restart opens a second engine on the table registry
        // file, which the leak check's reset of the registry leaves unreadable to it.
        final ShapeCounts counts = new ShapeCounts();
        final Rnd rnd = new Rnd(4242, 42);
        final PeriodShapeCounts periodCounts = new PeriodShapeCounts();
        final Rnd periodRnd = new Rnd(4243, 43);
        final UnlimitedShapeCounts unlimitedCounts = new UnlimitedShapeCounts();
        final Rnd unlimitedRnd = new Rnd(4244, 44);
        final Rnd pendingLimitRnd = new Rnd(4246, 46);
        final UnlimitedShapeCounts unlimitedPeriodCounts = new UnlimitedShapeCounts();
        final Rnd unlimitedPeriodRnd = new Rnd(4245, 45);
        final UnappliedLimitChangeShapeCounts unappliedLimitCounts = new UnappliedLimitChangeShapeCounts();
        final Rnd unappliedLimitRnd = new Rnd(4247, 47);
        final BackfillInserter inserter = new BackfillInserter(new Rnd(4249, 49));
        assertMemoryLeak(() -> {
            for (int round = 0; round < 8; round++) {
                runRound(rnd, inserter, counts, false);
            }
            for (int round = 0; round < 12; round++) {
                runPeriodRound(periodRnd, inserter, periodCounts, round % 3 == 2);
            }
            for (int round = 0; round < 8; round++) {
                runUnlimitedRound(unlimitedRnd, pendingLimitRnd, inserter, unlimitedCounts);
            }
            for (int round = 0; round < 8; round++) {
                runUnlimitedPeriodRound(unlimitedPeriodRnd, inserter, unlimitedPeriodCounts);
            }
            for (int round = 0; round < 20; round++) {
                runUnappliedLimitChangeRound(unappliedLimitRnd, unappliedLimitCounts, round);
            }
        });
        LOG.info().$("fuzz: backfill protection shapes ").$(counts.toString()).$();
        LOG.info().$("fuzz: period backfill protection shapes ").$(periodCounts.toString()).$();
        LOG.info().$("fuzz: unlimited backfill protection shapes ").$(unlimitedCounts.toString()).$();
        LOG.info().$("fuzz: unlimited period backfill protection shapes ").$(unlimitedPeriodCounts.toString()).$();
        LOG.info().$("fuzz: unapplied limit change shapes ").$(unappliedLimitCounts.toString()).$();
        LOG.info().$("fuzz: backfill inserter shapes ").$(inserter.toString()).$();
        // the seed gives 3, 15, 13 and 5; the floors are half of each
        Assert.assertTrue(counts.toString(), counts.retreatThenRefreshBeforeApply >= 1);
        Assert.assertTrue(counts.toString(), counts.acceptedDuringRun >= 7);
        Assert.assertTrue(counts.toString(), counts.refusedDuringRun >= 6);
        Assert.assertTrue(counts.toString(), counts.shrinkDuringRun >= 2);
        // the period seed gives 2, 4, 6, 29, 3 and 2; the floors are half of each
        Assert.assertTrue(periodCounts.toString(), periodCounts.refusedAtPeriodCap >= 1);
        Assert.assertTrue(periodCounts.toString(), periodCounts.foldRaisedLowerBound >= 2);
        Assert.assertTrue(periodCounts.toString(), periodCounts.checkedAfterAlterToPeriodWithBackfill >= 3);
        Assert.assertTrue(periodCounts.toString(), periodCounts.backfillDuringPeriodRefresh >= 14);
        Assert.assertTrue(periodCounts.toString(), periodCounts.wholeAfterShrinkNearBackfill >= 1);
        Assert.assertTrue(periodCounts.toString(), periodCounts.foldAfterRestart >= 1);
        // the unlimited seed gives 3, 3, 2, 7, 8 and 12; the floors are half of each
        Assert.assertTrue(unlimitedCounts.toString(), unlimitedCounts.limitAddedBetweenFullReads >= 1);
        Assert.assertTrue(unlimitedCounts.toString(), unlimitedCounts.limitAddedWhilePlanning >= 1);
        Assert.assertTrue(unlimitedCounts.toString(), unlimitedCounts.limitAddedAfterLowestBucketPublication >= 1);
        Assert.assertTrue(unlimitedCounts.toString(), unlimitedCounts.limitAddedAfterPlanning >= 3);
        Assert.assertTrue(unlimitedCounts.toString(), unlimitedCounts.acceptedDuringUnlimitedRun >= 4);
        Assert.assertTrue(unlimitedCounts.toString(), unlimitedCounts.refusedDuringUnlimitedRun >= 6);
        // the pending-limit seed gives 9, 1 and 5; the floors are half of each, at least 1
        Assert.assertTrue(unlimitedCounts.toString(), unlimitedCounts.refusedWhileLimitPending >= 4);
        Assert.assertTrue(unlimitedCounts.toString(), unlimitedCounts.addedThenRemovedInOneRun >= 1);
        Assert.assertTrue(unlimitedCounts.toString(), unlimitedCounts.restartWithPendingLimit >= 2);
        // the unlimited period seed gives 23, 6, 10, 7, 2, 15 and 25; the floors are half of each
        Assert.assertTrue(unlimitedPeriodCounts.toString(), unlimitedPeriodCounts.limitAddedDuringUnlimitedPeriodRefresh >= 11);
        Assert.assertTrue(unlimitedPeriodCounts.toString(), unlimitedPeriodCounts.limitAddedWhilePlanning >= 3);
        Assert.assertTrue(unlimitedPeriodCounts.toString(), unlimitedPeriodCounts.limitAddedAfterLowestBucketPublication >= 5);
        Assert.assertTrue(unlimitedPeriodCounts.toString(), unlimitedPeriodCounts.limitAddedAfterPlanning >= 3);
        Assert.assertTrue(unlimitedPeriodCounts.toString(), unlimitedPeriodCounts.acceptedAboveLowestBucketFloor >= 1);
        Assert.assertTrue(unlimitedPeriodCounts.toString(), unlimitedPeriodCounts.acceptedDuringUnlimitedRun >= 7);
        Assert.assertTrue(unlimitedPeriodCounts.toString(), unlimitedPeriodCounts.refusedDuringUnlimitedRun >= 12);
        Assert.assertTrue(unappliedLimitCounts.toString(), unappliedLimitCounts.addLimit >= 1);
        Assert.assertTrue(unappliedLimitCounts.toString(), unappliedLimitCounts.shrinkLimit >= 1);
        Assert.assertTrue(unappliedLimitCounts.toString(), unappliedLimitCounts.extendLimit >= 1);
        Assert.assertTrue(unappliedLimitCounts.toString(), unappliedLimitCounts.removeLimit >= 1);
        Assert.assertTrue(unappliedLimitCounts.toString(), unappliedLimitCounts.promoteRounds >= 4);
        Assert.assertTrue(unappliedLimitCounts.toString(), unappliedLimitCounts.coldBootRounds >= 4);
        Assert.assertTrue(unappliedLimitCounts.toString(), unappliedLimitCounts.withPreSqlBackfill >= 2);
        Assert.assertTrue(unappliedLimitCounts.toString(), unappliedLimitCounts.withMatViewDefinition >= 2);
        Assert.assertTrue(unappliedLimitCounts.toString(), unappliedLimitCounts.immediateKickstart >= 2);
        Assert.assertTrue(unappliedLimitCounts.toString(), unappliedLimitCounts.fullRefresh >= 2);
        Assert.assertTrue(unappliedLimitCounts.toString(), unappliedLimitCounts.incrementalRefresh >= 2);
        // the inserter's seed gives 77 and 45; the floors are half of each
        Assert.assertTrue(inserter.toString(), inserter.acceptedWithoutFreeReader >= 38);
        Assert.assertTrue(inserter.toString(), inserter.refusedWithoutFreeReader >= 22);
    }

    @Test
    public void testPeriodViewBackfillSurvivesPeriodRefreshesFuzz() throws Exception {
        // The period rounds, see the class comment; every third round on average ends with a restart.
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final BackfillInserter inserter = new BackfillInserter(TestUtils.generateRandom(LOG));
        final int rounds = Integer.getInteger(ROUNDS_PROPERTY, 3);
        final PeriodShapeCounts counts = new PeriodShapeCounts();
        assertMemoryLeak(() -> {
            for (int round = 0; round < rounds; round++) {
                LOG.info().$("fuzz: period backfill protection round ").$(round).$();
                runPeriodRound(rnd, inserter, counts, rnd.nextInt(3) == 0);
            }
        });
        LOG.info().$("fuzz: period backfill protection shapes ").$(counts.toString()).$();
    }

    private static long anchor(long baseMax, long clock) {
        return baseMax == Long.MIN_VALUE ? clock : Math.min(baseMax, clock);
    }

    private static void applyBaseWal(CairoEngine engine) {
        try (ApplyWal2TableJob job = new ApplyWal2TableJob(engine, 0)) {
            job.applyWalDirect(engine.verifyTableName("base_price"), Job.RUNNING_STATUS);
        }
    }

    // Applies the view's WAL into the period round's model: unless the WAL is suspended, it applied every accepted
    // backfill, which raises the applied position to the backfill's bucket end.
    private static void applyPeriodModel(PeriodRound r) {
        if (!r.isViewWalSuspended) {
            for (String sym : r.unapplied) {
                r.appliedBucketEnd = Math.max(r.appliedBucketEnd, bucketEnd(r.accepted.get(sym)));
            }
            r.unapplied.clear();
        }
    }

    // Applies the view's WAL, which is not suspended. The WAL apply advances the backfill frontier by the frontier
    // each unapplied backfill recorded at its check: setLimit() applies the view's WAL with each limit change, after
    // the backfills checked before it, so the apply sees the limit of the check.
    private static void applyViewWal(Round r) {
        drainWalQueue();
        for (String sym : r.unappliedAnchors.keySet()) {
            r.backfillFrontier = Math.max(r.backfillFrontier, r.acceptedBackfillFrontiers.get(sym));
        }
        r.unappliedAnchors.clear();
    }

    // Every accepted backfill is in the view of the given engine exactly once, at its timestamp, and no refused one is;
    // one that an ALTER extending the limit may overwrite counts at most once. The first query leaves out the row of
    // each backfill an ALTER may overwrite at its timestamp, there or not, and must return every other accepted backfill
    // once at its timestamp, and nothing else; the second finds a backfill with more than one row.
    private static void assertBackfillRows(
            Map<String, Long> accepted,
            Set<String> mayBeOverwritten,
            CairoEngine engine,
            SqlExecutionContext context
    ) throws Exception {
        final StringSink sql = new StringSink();
        sql.put("SELECT sym, ts FROM price_1h WHERE sym != 'a'");
        final StringSink expected = new StringSink();
        expected.put("sym\tts\n");
        boolean hasOverwritable = false;
        for (Map.Entry<String, Long> e : new TreeMap<>(accepted).entrySet()) {
            if (mayBeOverwritten.contains(e.getKey())) {
                sql.put(hasOverwritable ? ", '" : " AND concat(sym, '@', ts::long) NOT IN ('").put(e.getKey()).put('@').put(e.getValue()).put('\'');
                hasOverwritable = true;
            } else {
                expected.put(e.getKey()).put('\t').put(ts(e.getValue())).put('\n');
            }
        }
        if (hasOverwritable) {
            sql.put(')');
        }
        sql.put(" ORDER BY sym");
        // a static context: the builder of AbstractCairoTest.assertQuery() without its no-op prepare hook
        new QueryAssertion(engine, context, null, sql).noLeakCheck().returns(expected);
        new QueryAssertion(engine, context, null, "SELECT sym FROM (SELECT sym, count() AS row_count FROM price_1h WHERE sym != 'a') WHERE row_count > 1")
                .noLeakCheck()
                .returns("sym\n");
    }

    // The floor that a refresh under the given limit committed, if it committed one, is the one the model staged for
    // it, and becomes the model's committed floor.
    private static void assertCommittedFloor(Round r, MatViewState state, long stagedBoundary, int limitHours) {
        final long floor = state.getLastRefreshFrozenBoundaryFloor();
        final int floorLimitHours = state.getLastRefreshFrozenBoundaryLimitHoursOrMonths();
        if (floor != r.committedFloor || floorLimitHours != r.committedFloorLimitHours) {
            assertTimestamp("committed floor", hourFloor(stagedBoundary), floor);
            Assert.assertEquals("committed floor's limit", limitHours, floorLimitHours);
            r.committedFloor = floor;
            r.committedFloorLimitHours = floorLimitHours;
            r.committedFloors.add(floorKey(floor, floorLimitHours));
        }
    }

    // A refusal of rows past the boundary, which refreshes, base rows and the clock move on, so a later write of the
    // same rows can pass: it carries the managed-zone marker, not the schema-mismatch marker of a refusal that repeats
    // at every write.
    private static void assertManagedZoneRefusalMarker(CairoException e) {
        Assert.assertTrue(e.isManagedZoneRefusal());
        Assert.assertFalse(e.isSchemaMismatch());
        Assert.assertFalse(e.isCritical());
    }

    // The statement fails on the rule that a view with a period timer needs a REFRESH LIMIT that covers its LENGTH plus
    // DELAY.
    private static void assertPeriodLimitRefused(CairoEngine engine, SqlExecutionContext context, String sql) {
        try {
            engine.execute(sql, context);
            Assert.fail("expected a refusal of " + sql);
        } catch (SqlException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), PERIOD_LIMIT_REFUSAL);
        }
    }

    // The view's state holds the model's positions: the highest bucket end of the backfills accepted since the engine
    // started, and after a restart of those it found unapplied, and of the backfills the view's WAL applied.
    private static void assertPositions(PeriodRound r, MatViewState state) {
        assertTimestamp("accepted backfill bucket end", r.acceptedBucketEnd, state.getAcceptedBackfillBucketEnd());
        assertTimestamp("applied backfill bucket end", r.appliedBucketEnd, state.getBackfillBucketEnd());
    }

    private static void assertTimestamp(String what, long expected, long actual) {
        Assert.assertEquals(what + ": expected " + ts(expected) + ", actual " + ts(actual), expected, actual);
    }

    private static long bucketEnd(long ts) {
        return hourFloor(ts) + HOUR_MICROS;
    }

    // The boundary that a refresh under the given limit stages its floor from, before it folds the accepted-backfill
    // frontier: the anchor min(max(base_ts, the view's newest row), now) minus the limit, raised by the backfill
    // frontier minus the limit and by the floor committed under the same limit. It reads the newest rows from the
    // tables' readers, as the refresh does.
    private static long computeStagedBoundary(Round r, CairoEngine engine, int limitHours) {
        final long baseMax;
        try (TableReader reader = engine.getReader("base_price")) {
            baseMax = reader.getMaxTimestamp();
        }
        final long viewMax;
        try (TableReader reader = engine.getReader("price_1h")) {
            viewMax = reader.getMaxTimestamp();
        }
        final long dataFrontier = viewMax != Long.MIN_VALUE && (baseMax == Long.MIN_VALUE || viewMax > baseMax) ? viewMax : baseMax;
        final long limit = limitHours * HOUR_MICROS;
        long boundary = anchor(dataFrontier, r.clock) - limit;
        if (r.backfillFrontier != Long.MIN_VALUE) {
            boundary = Math.max(boundary, r.backfillFrontier - limit);
        }
        if (r.committedFloor != Numbers.LONG_NULL && r.committedFloorLimitHours == limitHours) {
            boundary = Math.max(boundary, r.committedFloor);
        }
        return boundary;
    }

    // Counts the backfills that the seams of a refresh accepted before it published the floor of its lowest bucket and
    // that lie above it: the refresh replaces their buckets unless it plans again under the limit that their check read.
    private static void countAcceptedAboveLowestBucketFloor(Round r, UnlimitedShapeCounts counts, int firstSym, long floor) {
        if (floor == Numbers.LONG_NULL) {
            return;
        }
        for (int sym = firstSym; sym < r.nextSym; sym++) {
            final Long ts = r.accepted.get("b" + sym);
            if (ts != null && bucketEnd(ts) > floor) {
                counts.acceptedAboveLowestBucketFloor++;
            }
        }
    }

    // Runs the WAL apply and the refresh job until both are idle, and applies the view's WAL into the model.
    private static void drainPeriodRound(PeriodRound r, CairoEngine engine) {
        drainWalAndMatViewQueues(engine);
        applyPeriodModel(r);
    }

    // Which seams of a refresh in an unlimited round backfill, by the seam's index.
    private static boolean[] drawBackfillSeams(Rnd rnd) {
        final boolean[] isBackfillSeam = new boolean[UNLIMITED_SEAM_LIMIT_PROTOCOL_PUBLICATION + 1];
        for (int i = 0; i < isBackfillSeam.length; i++) {
            isBackfillSeam[i] = rnd.nextBoolean();
        }
        return isBackfillSeam;
    }

    // The seam where an incremental or period refresh that starts without a limit adds one: before or right after it
    // publishes the floor of its lowest bucket, where it plans again under the limit, or between its batch commits.
    private static int drawIncrementalAlterSeam(Rnd rnd) {
        return switch (rnd.nextInt(3)) {
            case 0 -> UNLIMITED_SEAM_BEFORE_PUBLICATION;
            case 1 -> UNLIMITED_SEAM_AFTER_LOWEST_BUCKET_PUBLICATION;
            default -> UNLIMITED_SEAM_BATCH;
        };
    }

    // A REFRESH LIMIT that covers the LENGTH plus DELAY of the period, as a view with a period timer needs, or up to 2
    // hours more.
    private static int drawPeriodLimitHours(Rnd rnd, int lengthHours, int delayHours) {
        return lengthHours + delayHours + rnd.nextInt(3);
    }

    // backfill_max_ts by its definition: the bucket floor of min(max(base_ts), now) - LIMIT, lowered to the committed
    // and the running refresh floors and, for a period view, to the period cap.
    private static long expectedBackfillMaxTs(PeriodRound r, MatViewState state, long baseMax) {
        long floor = hourFloor(anchor(baseMax, r.clock) - r.limitHours * HOUR_MICROS);
        final long committedFloor = state.getLastRefreshFrozenBoundaryFloor();
        if (committedFloor != Numbers.LONG_NULL) {
            floor = Math.min(floor, committedFloor);
        }
        final long runningFloor = state.getRunningRefreshFrozenBoundaryFloor();
        if (runningFloor != Numbers.LONG_NULL) {
            floor = Math.min(floor, runningFloor);
        }
        return r.lengthHours > 0 ? Math.min(floor, periodCap(r, state)) : floor;
    }

    private static String floorKey(long floor, int limitHours) {
        return ts(floor) + " under " + limitHours + "h";
    }

    private static long hourFloor(long ts) {
        return ts - ts % HOUR_MICROS;
    }

    // The start of the period that holds now - DELAY on the UTC grid of the LENGTH: the first period that is not
    // complete.
    private static long incompletePeriodStart(PeriodRound r) {
        final long ts = r.clock - r.delayHours * HOUR_MICROS;
        return ts - Math.floorMod(ts, r.lengthHours * HOUR_MICROS);
    }

    // Whether the DDL refuses the limit for the refresh: a view with a period timer needs a limit that covers the
    // LENGTH plus the DELAY. The period is on UTC, whose clock never steps back, so there is no margin for it.
    private static boolean isLimitRefused(int refreshType, int lengthHours, int delayHours, int limitHours) {
        return refreshType != PERIOD_MANUAL && lengthHours > 0 && limitHours < lengthHours + delayHours;
    }

    private static boolean isPeriodLimitCandidate(PeriodRound r, int limitHours, boolean isShrink, boolean isRefusalDrawn) {
        return (isShrink ? limitHours < r.limitHours : limitHours > r.limitHours)
                && (isRefusalDrawn || !isLimitRefused(r.refreshType, r.lengthHours, r.delayHours, limitHours));
    }

    // The period cap of backfill_max_ts: the bucket floor of the earlier of lastPeriodHi and the start of the incomplete
    // period.
    private static long periodCap(PeriodRound r, MatViewState state) {
        long lo = incompletePeriodStart(r);
        final long lastPeriodHi = state.getLastPeriodHi();
        if (lastPeriodHi != Numbers.LONG_NULL) {
            lo = Math.min(lo, lastPeriodHi);
        }
        return hourFloor(lo);
    }

    private static long readLong(CairoEngine engine, SqlExecutionContext context, String sql) throws Exception {
        try (
                RecordCursorFactory factory = engine.select(sql, context);
                RecordCursor cursor = factory.getCursor(context)
        ) {
            Assert.assertTrue(cursor.hasNext());
            return cursor.getRecord().getLong(0);
        }
    }

    // The timestamp in the first column of the query's only row, Long.MIN_VALUE for NULL.
    private static long readTimestamp(CairoEngine engine, SqlExecutionContext context, String sql) throws Exception {
        try (
                RecordCursorFactory factory = engine.select(sql, context);
                RecordCursor cursor = factory.getCursor(context)
        ) {
            Assert.assertTrue(cursor.hasNext());
            return cursor.getRecord().getTimestamp(0);
        }
    }

    private static String refreshClause(int refreshType, int lengthHours, int delayHours) {
        final StringSink sink = new StringSink();
        switch (refreshType) {
            case PERIOD_IMMEDIATE -> sink.put("IMMEDIATE");
            case PERIOD_EVERY -> sink.put("EVERY 1h");
            default -> sink.put("MANUAL");
        }
        if (lengthHours > 0) {
            sink.put(" PERIOD (LENGTH ").put(lengthHours == 24 ? "1d" : lengthHours + "h");
            if (delayHours > 0) {
                sink.put(" DELAY ").put(delayHours).put('h');
            }
            sink.put(')');
        }
        return sink.toString();
    }

    private static String ts(long micros) {
        if (micros == Numbers.LONG_NULL) {
            return "none";
        }
        final StringSink sink = new StringSink();
        MicrosFormatUtils.appendDateTimeUSec(sink, micros);
        return sink.toString();
    }

    private static MatViewState viewState(CairoEngine engine) {
        final MatViewState state = engine.getMatViewStateStore().getViewState(engine.verifyTableName("price_1h"));
        Assert.assertNotNull(state);
        return state;
    }

    // Asserts the oracle on the view of the given engine, after its WAL applied and a last FULL ran, which replaced the
    // buckets from replacedLo by the model, or none for LONG_NULL.
    private void assertOracle(Round r, CairoEngine engine, SqlExecutionContext context, long replacedLo) throws Exception {
        assertBackfillRows(r.accepted, r.mayBeOverwritten, engine, context);
        // the buckets the last FULL replaced, by the model, equal the view's SQL on the base
        if (replacedLo != Numbers.LONG_NULL) {
            final long baseMax = readTimestamp(engine, context, "SELECT max(ts) FROM base_price");
            final String range = "ts >= '" + ts(replacedLo) + "' AND ts < '" + ts(bucketEnd(baseMax)) + "'";
            TestUtils.assertSqlCursors(
                    engine,
                    context,
                    "SELECT sym, last(price) AS price, ts FROM base_price WHERE " + range + " SAMPLE BY 1h",
                    "SELECT sym, price, ts FROM price_1h WHERE " + range,
                    LOG
            );
        }
    }

    // A backfill in the band around backfill_max_ts, from three buckets below to three above its floor.
    private void backfill(Rnd rnd, Round r, boolean isDuringRun, ShapeCounts counts) throws Exception {
        // backfill_max_ts is set under the view's limit: the draw below starts from it
        assertQuery("SELECT backfill_max_ts IS NOT NULL AS has_backfill_max_ts FROM materialized_views() WHERE view_name = 'price_1h'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("has_backfill_max_ts\ntrue\n");
        final long backfillMaxTs = readTimestamp(engine, sqlExecutionContext, "SELECT backfill_max_ts FROM materialized_views() WHERE view_name = 'price_1h'");
        final long ts = backfillMaxTs + (rnd.nextInt(7) - 3) * HOUR_MICROS - (1 + rnd.nextInt(59)) * MINUTE_MICROS;
        if (ts < 0) {
            return;
        }
        final String sym = "b" + r.nextSym++;
        final long anchorAtCheck = anchor(readTimestamp(engine, sqlExecutionContext, "SELECT max(ts) FROM base_price"), r.clock);
        try {
            r.inserter.insert(engine, sqlExecutionContext, "INSERT INTO price_1h VALUES ('" + sym + "', 99.0, '" + ts(ts) + "')");
            r.accepted.put(sym, ts);
            r.acceptedBackfillFrontiers.put(sym, bucketEnd(ts) + r.limitHours * HOUR_MICROS);
            r.unappliedAnchors.put(sym, anchorAtCheck);
            if (isDuringRun) {
                counts.acceptedDuringRun++;
            }
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), MANAGED_ZONE_REFUSAL);
            assertManagedZoneRefusalMarker(e);
            r.refused.add(sym);
            if (isDuringRun) {
                counts.refusedDuringRun++;
            }
        }
    }

    // A backfill in the bucket that ends at backfill_max_ts, which the check accepts unless a refresh runs.
    private void backfillAtFloor(Round r) throws Exception {
        final long backfillMaxTs = readTimestamp(engine, sqlExecutionContext, "SELECT backfill_max_ts FROM materialized_views() WHERE view_name = 'price_1h'");
        final long ts = backfillMaxTs - 30 * MINUTE_MICROS;
        if (ts < 0) {
            return;
        }
        final String sym = "b" + r.nextSym++;
        final long anchorAtCheck = anchor(readTimestamp(engine, sqlExecutionContext, "SELECT max(ts) FROM base_price"), r.clock);
        r.inserter.insert(engine, sqlExecutionContext, "INSERT INTO price_1h VALUES ('" + sym + "', 99.0, '" + ts(ts) + "')");
        r.accepted.put(sym, ts);
        r.acceptedBackfillFrontiers.put(sym, bucketEnd(ts) + r.limitHours * HOUR_MICROS);
        r.unappliedAnchors.put(sym, anchorAtCheck);
    }

    private void baseInsert(Rnd rnd, Round r) throws Exception {
        final long baseMax = readTimestamp(engine, sqlExecutionContext, "SELECT max(ts) FROM base_price");
        final long ts;
        if (baseMax != Long.MIN_VALUE && rnd.nextInt(4) == 0) {
            // out of order, into the frozen or the managed zone
            ts = Math.max(0, baseMax - (1 + rnd.nextInt(6 * 60)) * MINUTE_MICROS);
        } else {
            ts = Math.max(baseMax == Long.MIN_VALUE ? 0 : baseMax, r.clock - 3 * HOUR_MICROS) + (1 + rnd.nextInt(90)) * MINUTE_MICROS;
        }
        execute("INSERT INTO base_price VALUES ('a', " + (r.nextPrice++) + ".0, '" + ts(ts) + "')");
        applyBaseWal(engine);
    }

    private void dropNewestPartition() throws Exception {
        final long partitionCount = readLong(engine, sqlExecutionContext, "SELECT count() FROM table_partitions('base_price')");
        if (partitionCount < 2) {
            return;
        }
        final long baseMax = readTimestamp(engine, sqlExecutionContext, "SELECT max(ts) FROM base_price");
        execute("ALTER TABLE base_price DROP PARTITION LIST '" + ts(baseMax).substring(0, 10) + "'");
        applyBaseWal(engine);
    }

    // The last FULL of a round, on the given engine; a restart round runs it on the restarted engine, before the view's
    // WAL applies the backfills that the restart found. Checks the view's frontiers and the FULL's floors against the
    // model, and returns the lower bound of the buckets the FULL replaced by the model, or LONG_NULL for none.
    private long lastFull(Round r, CairoEngine engine, SqlExecutionContext context, boolean isRestarted) throws Exception {
        final MatViewState state = viewState(engine);
        // every accepted backfill's frontier; after a restart, the boot load's seed from the unapplied ones
        long acceptedBackfillFrontier = Long.MIN_VALUE;
        for (Map.Entry<String, Long> e : r.acceptedBackfillFrontiers.entrySet()) {
            if (!isRestarted || r.unappliedAnchors.containsKey(e.getKey())) {
                acceptedBackfillFrontier = Math.max(acceptedBackfillFrontier, e.getValue());
            }
        }
        assertTimestamp("accepted-backfill frontier", acceptedBackfillFrontier, state.getAcceptedBackfillFrontier());
        assertTimestamp("backfill frontier", r.backfillFrontier, state.getBackfillFrontier());
        if (isRestarted) {
            // The boot load reads the committed floor from the view's state file, which holds the floor that the view's
            // state held when the WAL apply last wrote the file: one that a refresh of the round committed, or none.
            final long floor = state.getLastRefreshFrozenBoundaryFloor();
            final int floorLimitHours = state.getLastRefreshFrozenBoundaryLimitHoursOrMonths();
            Assert.assertTrue(
                    "restarted floor " + floorKey(floor, floorLimitHours) + " not among " + r.committedFloors,
                    r.committedFloors.contains(floorKey(floor, floorLimitHours))
            );
            r.committedFloor = floor;
            r.committedFloorLimitHours = floorLimitHours;
        }
        final long baseMin;
        final long baseMax;
        try (TableReader reader = engine.getReader("base_price")) {
            baseMin = reader.getMinTimestamp();
            baseMax = reader.getMaxTimestamp();
        }
        final long stagedBoundary = computeStagedBoundary(r, engine, r.limitHours);
        final long[] publishedFloor = {Numbers.LONG_NULL};
        engine.execute("REFRESH MATERIALIZED VIEW price_1h FULL", context);
        try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
            job.setOnRunningRefreshFloorPublishedForTesting(() -> publishedFloor[0] = state.getRunningRefreshFrozenBoundaryFloor());
            drainMatViewQueue(job);
        }
        // the FULL publishes the floor it staged when a base row lies at or past its staged boundary
        assertTimestamp("published floor", Math.max(baseMin, stagedBoundary) <= baseMax ? hourFloor(stagedBoundary) : Numbers.LONG_NULL, publishedFloor[0]);
        assertCommittedFloor(r, state, stagedBoundary, r.limitHours);
        // and replaces the buckets from its staged boundary raised by the accepted-backfill frontier minus the limit
        long boundary = stagedBoundary;
        if (acceptedBackfillFrontier != Long.MIN_VALUE) {
            boundary = Math.max(boundary, acceptedBackfillFrontier - r.limitHours * HOUR_MICROS);
        }
        final long lo = Math.max(baseMin, boundary);
        return lo <= baseMax ? hourFloor(lo) : Numbers.LONG_NULL;
    }

    // ALTER ... SET REFRESH: another LENGTH, a period added to a view without one, a switch between MANUAL and a period
    // timer with the period kept, or the period added or removed. A definition that the limit does not cover for a
    // period timer is refused. The change applies only with the view's WAL.
    private void periodAlterRefresh(Rnd rnd, PeriodRound r, CairoEngine engine, SqlExecutionContext context, PeriodShapeCounts counts) throws Exception {
        if (r.isViewWalSuspended) {
            return;
        }
        int refreshType = r.refreshType;
        int lengthHours = r.lengthHours;
        int delayHours = r.delayHours;
        switch (rnd.nextInt(3)) {
            case 0 -> {
                lengthHours = lengthHours == 6 ? 24 : 6;
                delayHours = rnd.nextInt(3);
            }
            case 1 ->
                    refreshType = refreshType != PERIOD_MANUAL ? PERIOD_MANUAL : (rnd.nextBoolean() ? PERIOD_IMMEDIATE : PERIOD_EVERY);
            default -> {
                lengthHours = lengthHours == 0 ? (rnd.nextBoolean() ? 6 : 24) : 0;
                delayHours = lengthHours == 0 ? 0 : rnd.nextInt(3);
            }
        }
        periodAlterRefresh(r, engine, context, counts, refreshType, lengthHours, delayHours);
    }

    // ALTER ... SET REFRESH IMMEDIATE PERIOD with a LENGTH and DELAY that the limit covers, when it covers 6 hours.
    // Returns whether the view has the period now.
    private boolean periodAlterToImmediatePeriod(
            Rnd rnd,
            PeriodRound r,
            CairoEngine engine,
            SqlExecutionContext context,
            PeriodShapeCounts counts
    ) throws Exception {
        if (r.isViewWalSuspended || r.limitHours < 6) {
            return false;
        }
        final int lengthHours = r.limitHours >= 24 && rnd.nextBoolean() ? 24 : 6;
        periodAlterRefresh(r, engine, context, counts, PERIOD_IMMEDIATE, lengthHours, rnd.nextInt(Math.min(3, r.limitHours - lengthHours + 1)));
        return true;
    }

    // ALTER ... SET REFRESH to the given definition. The refreshes that base commits queued run first, under the
    // definition they were queued for, so that the period refresh, not an incremental refresh, is the first to run
    // under the new one unless the base commits again.
    private void periodAlterRefresh(
            PeriodRound r,
            CairoEngine engine,
            SqlExecutionContext context,
            PeriodShapeCounts counts,
            int refreshType,
            int lengthHours,
            int delayHours
    ) throws Exception {
        drainPeriodRound(r, engine);
        final String sql = "ALTER MATERIALIZED VIEW price_1h SET REFRESH " + refreshClause(refreshType, lengthHours, delayHours);
        LOG.info().$("fuzz: period alter [sql=").$(sql).I$();
        if (isLimitRefused(refreshType, lengthHours, delayHours, r.limitHours)) {
            assertPeriodLimitRefused(engine, context, sql);
            counts.limitRefusals++;
            return;
        }
        engine.execute(sql, context);
        if (lengthHours > 0 && r.lengthHours == 0 && !r.accepted.isEmpty()) {
            r.isAlteredToPeriodWithBackfill = true;
        }
        r.refreshType = refreshType;
        r.lengthHours = lengthHours;
        r.delayHours = delayHours;
        drainWalQueue(engine);
        applyPeriodModel(r);
    }

    // A backfill from maxBucketOffset buckets below the bucket that ends at backfill_max_ts to as many above it, or, now
    // and then, in a bucket above the period cap that the floor without the cap takes. The check accepts it exactly when
    // its bucket ends at or below backfill_max_ts, which is the floor by its definition.
    private void periodBackfill(
            Rnd rnd,
            PeriodRound r,
            CairoEngine engine,
            SqlExecutionContext context,
            boolean isDuringRefresh,
            PeriodShapeCounts counts,
            int maxBucketOffset
    ) throws Exception {
        final MatViewState state = viewState(engine);
        final long baseMax = readTimestamp(engine, context, "SELECT max(ts) FROM base_price");
        final long backfillMaxTs = expectedBackfillMaxTs(r, state, baseMax);
        assertQuery(PERIOD_BACKFILL_MAX_TS_SQL)
                .withEngine(engine)
                .withContext(context)
                .noLeakCheck()
                .noRandomAccess()
                .returns("backfill_max_ts\n" + ts(backfillMaxTs) + '\n');
        // the floor without the period cap
        final PeriodRound uncappedRound = new PeriodRound(r.inserter);
        uncappedRound.clock = r.clock;
        uncappedRound.limitHours = r.limitHours;
        final long uncappedFloor = expectedBackfillMaxTs(uncappedRound, state, baseMax);
        int bucketOffset = rnd.nextInt(2 * maxBucketOffset + 1) - maxBucketOffset;
        if (maxBucketOffset > 0 && uncappedFloor > backfillMaxTs && rnd.nextInt(4) == 0) {
            bucketOffset = 1 + rnd.nextInt((int) ((uncappedFloor - backfillMaxTs) / HOUR_MICROS));
        }
        final long ts = backfillMaxTs + bucketOffset * HOUR_MICROS - (1 + rnd.nextInt(59)) * MINUTE_MICROS;
        if (ts < 0) {
            return;
        }
        final String sym = "b" + r.nextSym++;
        final boolean isAcceptable = bucketEnd(ts) <= backfillMaxTs;
        if (isDuringRefresh && r.refreshType == PERIOD_IMMEDIATE) {
            // at a period's end, only the period refresh runs on an IMMEDIATE view
            counts.backfillDuringPeriodRefresh++;
        }
        try {
            r.inserter.insert(engine, context, "INSERT INTO price_1h VALUES ('" + sym + "', 99.0, '" + ts(ts) + "')");
            Assert.assertTrue("backfill accepted above backfill_max_ts " + ts(backfillMaxTs) + ": " + sym + " at " + ts(ts), isAcceptable);
            r.accepted.put(sym, ts);
            r.unapplied.add(sym);
            r.acceptedBucketEnd = Math.max(r.acceptedBucketEnd, bucketEnd(ts));
            if (Math.abs(bucketOffset) <= 2) {
                r.isNearBackfillAccepted = true;
            }
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), MANAGED_ZONE_REFUSAL);
            assertManagedZoneRefusalMarker(e);
            Assert.assertFalse("backfill refused at or below backfill_max_ts " + ts(backfillMaxTs) + ": " + sym + " at " + ts(ts), isAcceptable);
            r.refused.add(sym);
            if (bucketEnd(ts) <= uncappedFloor) {
                counts.refusedAtPeriodCap++;
            }
        }
    }

    private void periodBaseInsert(Rnd rnd, PeriodRound r, CairoEngine engine, SqlExecutionContext context) throws Exception {
        final long baseMax = readTimestamp(engine, context, "SELECT max(ts) FROM base_price");
        final long ts;
        if (baseMax != Long.MIN_VALUE && rnd.nextInt(4) == 0) {
            // out of order, into a computed period, the frozen zone or the incomplete period
            ts = Math.max(0, baseMax - (1 + rnd.nextInt(6 * 60)) * MINUTE_MICROS);
        } else {
            ts = Math.max(baseMax == Long.MIN_VALUE ? 0 : baseMax, r.clock - 3 * HOUR_MICROS) + (1 + rnd.nextInt(90)) * MINUTE_MICROS;
        }
        engine.execute("INSERT INTO base_price VALUES ('a', " + (r.nextPrice++) + ".0, '" + ts(ts) + "')", context);
        applyBaseWal(engine);
    }

    // Runs the refreshes that base commits queued, moves the clock to the end of the incomplete period plus its delay,
    // and up to an hour on, ticks the timer and runs the refreshes it queues, a REFRESH INCREMENTAL for a MANUAL view,
    // with backfills in the refresh's seams. Then checks the period that the refresh computed against the base, see the
    // class comment. A view without a period gets a clock step and a timer tick. isResumingBeforeCheck resumes a
    // suspended view's WAL before the check, after the refresh ran.
    private void periodEnd(
            Rnd rnd,
            PeriodRound r,
            CairoEngine engine,
            SqlExecutionContext context,
            MatViewTimerJob timerJob,
            PeriodShapeCounts counts,
            boolean isResumingBeforeCheck
    ) throws Exception {
        if (r.isViewWalSuspended && !isResumingBeforeCheck && rnd.nextBoolean()) {
            engine.execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL", context);
            r.isViewWalSuspended = false;
        }
        drainPeriodRound(r, engine);
        if (r.lengthHours == 0) {
            r.clock += (1 + rnd.nextInt(180)) * MINUTE_MICROS;
            setClock(r);
            drainMatViewTimerQueue(timerJob);
            drainPeriodRound(r, engine);
            return;
        }
        final long periodLo = incompletePeriodStart(r);
        r.clock = periodLo + (r.lengthHours + r.delayHours) * HOUR_MICROS + rnd.nextInt(60) * MINUTE_MICROS;
        setClock(r);
        // an incremental refresh at the period's end folds the anchors of the backfills checked at a later clock
        final boolean isClockBelowEarlier = r.clock < r.maxClock;
        final MatViewState state = viewState(engine);
        final long prevHi = state.getLastPeriodHi();
        final long periodRefreshLo = prevHi != Numbers.LONG_NULL ? prevHi : readTimestamp(engine, context, "SELECT min(ts) FROM base_price");
        if (r.refreshType == PERIOD_MANUAL) {
            engine.execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL", context);
        }
        drainMatViewTimerQueue(timerJob);
        final Throwable[] seamFailure = new Throwable[1];
        try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
            if (rnd.nextBoolean()) {
                job.setOnBeforeRunningRefreshFloorPublishForTesting(guarded(seamFailure, () -> {
                    job.setOnBeforeRunningRefreshFloorPublishForTesting(null);
                    periodBackfill(rnd, r, engine, context, true, counts, 3);
                }));
            }
            if (rnd.nextBoolean()) {
                job.setOnRunningRefreshFloorPublishedForTesting(guarded(seamFailure, () -> {
                    job.setOnRunningRefreshFloorPublishedForTesting(null);
                    periodBackfill(rnd, r, engine, context, true, counts, 3);
                }));
            }
            if (rnd.nextBoolean()) {
                job.setOnBatchCommittedForTesting(guarded(seamFailure, () -> {
                    job.setOnBatchCommittedForTesting(null);
                    periodBackfill(rnd, r, engine, context, true, counts, 3);
                }));
            }
            drainMatViewQueue(job);
        }
        if (seamFailure[0] != null) {
            throw new AssertionError(seamFailure[0]);
        }
        assertPositions(r, state);
        final long newHi = state.getLastPeriodHi();
        // The period refresh starts at the highest of the period's lower bound and the two positions, which a backfill
        // accepted in its seams raises no further than the floor it published.
        final long lo = hourFloor(Math.max(periodRefreshLo, Math.max(state.getBackfillBucketEnd(), state.getAcceptedBackfillBucketEnd())));
        if (isResumingBeforeCheck && r.isViewWalSuspended) {
            engine.execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL", context);
            r.isViewWalSuspended = false;
        }
        drainWalQueue(engine);
        applyPeriodModel(r);
        final boolean isCheckable = r.refreshType == PERIOD_IMMEDIATE
                || (r.refreshType == PERIOD_EVERY && prevHi == periodLo && !isClockBelowEarlier);
        LOG.info().$("fuzz: period end [clock=").$(ts(r.clock))
                .$(", prevHi=").$(ts(prevHi))
                .$(", newHi=").$(ts(newHi))
                .$(", lo=").$(ts(lo))
                .$(", periodRefreshLo=").$(ts(periodRefreshLo))
                .$(", checkable=").$(isCheckable)
                .$(", suspended=").$(r.isViewWalSuspended)
                .I$();
        if (
                isCheckable
                        && !r.isViewWalSuspended
                        && newHi != Numbers.LONG_NULL
                        && (prevHi == Numbers.LONG_NULL || newHi > prevHi)
                        && lo < newHi
        ) {
            final String range = "ts >= '" + ts(lo) + "' AND ts < '" + ts(newHi) + "'";
            TestUtils.assertSqlCursors(
                    engine,
                    context,
                    "SELECT sym, last(price) AS price, ts FROM base_price WHERE " + range + " SAMPLE BY 1h",
                    "SELECT sym, price, ts FROM price_1h WHERE sym = 'a' AND " + range,
                    LOG
            );
            counts.periodRefreshChecked++;
            if (lo > hourFloor(periodRefreshLo)) {
                counts.foldRaisedLowerBound++;
                if (r.isRestarted) {
                    counts.foldAfterRestart++;
                }
            } else if (r.isShrunkAfterNearBackfill) {
                counts.wholeAfterShrinkNearBackfill++;
            }
            if (prevHi == Numbers.LONG_NULL && r.isAlteredToPeriodWithBackfill) {
                counts.checkedAfterAlterToPeriodWithBackfill++;
            }
        }
        if (newHi != prevHi) {
            r.isAlteredToPeriodWithBackfill = false;
            r.isNearBackfillAccepted = false;
            r.isShrunkAfterNearBackfill = false;
        }
    }

    // Ends a period round with a restart while the view's WAL holds accepted backfills, which it makes sure of. On the
    // restarted engine, either a period refresh runs before the WAL applies them, or the WAL applies them, and ALTER ...
    // SET REFRESH and a period refresh follow. Then the WAL applies the rest, and the round's oracle runs.
    private void periodRestart(Rnd rnd, PeriodRound r, PeriodShapeCounts counts) throws Exception {
        if (!r.isViewWalSuspended) {
            execute("ALTER MATERIALIZED VIEW price_1h SUSPEND WAL");
            r.isViewWalSuspended = true;
        }
        for (int attempt = 0; attempt < 3 && r.unapplied.isEmpty(); attempt++) {
            // the bucket that ends at backfill_max_ts, which the check accepts
            periodBackfill(rnd, r, engine, sqlExecutionContext, false, counts, 0);
        }
        if (!r.unapplied.isEmpty()) {
            counts.restartWithUnappliedBackfill++;
        }
        engine.releaseInactive();
        engine.releaseAllWriters();
        try (
                CairoEngine restarted = new CairoEngine(configuration);
                SqlExecutionContext context = TestUtils.createSqlExecutionCtx(restarted)
        ) {
            restarted.load();
            restarted.buildViewGraphs();
            // the boot load seeds the accepted position from the backfills that the view's WAL holds unapplied
            r.acceptedBucketEnd = Long.MIN_VALUE;
            for (String sym : r.unapplied) {
                r.acceptedBucketEnd = Math.max(r.acceptedBucketEnd, bucketEnd(r.accepted.get(sym)));
            }
            r.isRestarted = true;
            assertPositions(r, viewState(restarted));
            final MatViewTimerJob timerJob = new MatViewTimerJob(restarted);
            // SUSPEND WAL lives in memory, so the restarted engine applies the view's WAL unless suspended again
            if (rnd.nextBoolean()) {
                restarted.execute("ALTER MATERIALIZED VIEW price_1h SUSPEND WAL", context);
                periodEnd(rnd, r, restarted, context, timerJob, counts, true);
            } else {
                // The view's WAL applies the backfills, which raises the applied position, persisted from then on. The
                // view then gets a period with lastPeriodHi unset, which a FULL refresh of the view without a period
                // leaves, so its first period refresh starts at the base's first row and folds the position.
                r.isViewWalSuspended = false;
                drainPeriodRound(r, restarted);
                if (r.limitHours < 6) {
                    periodSetLimit(r, restarted, context, 6 + rnd.nextInt(3));
                }
                if (r.lengthHours > 0) {
                    periodAlterRefresh(r, restarted, context, counts, PERIOD_IMMEDIATE, 0, 0);
                }
                restarted.execute("REFRESH MATERIALIZED VIEW price_1h FULL", context);
                drainPeriodRound(r, restarted);
                periodAlterToImmediatePeriod(rnd, r, restarted, context, counts);
                periodEnd(rnd, r, restarted, context, timerJob, counts, true);
            }
            if (r.isViewWalSuspended) {
                restarted.execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL", context);
                r.isViewWalSuspended = false;
            }
            drainPeriodRound(r, restarted);
            assertPositions(r, viewState(restarted));
            assertBackfillRows(r.accepted, r.mayBeOverwritten, restarted, context);
        }
    }

    // ALTER ... SET REFRESH LIMIT to a shorter limit, or a longer one, which the DDL refuses below the LENGTH plus DELAY
    // of a period timer; isRefusalDrawn draws such a limit too. An extend may overwrite the backfills accepted before
    // it, as documented. The change applies only with the view's WAL.
    private void periodSetLimit(
            Rnd rnd,
            PeriodRound r,
            CairoEngine engine,
            SqlExecutionContext context,
            PeriodShapeCounts counts,
            boolean isShrink,
            boolean isRefusalDrawn
    ) throws Exception {
        if (r.isViewWalSuspended) {
            return;
        }
        int candidateCount = 0;
        for (int limitHours : PERIOD_LIMIT_HOURS) {
            if (isPeriodLimitCandidate(r, limitHours, isShrink, isRefusalDrawn)) {
                candidateCount++;
            }
        }
        if (candidateCount == 0) {
            return;
        }
        int limitHours = 0;
        for (int i = 0, candidate = rnd.nextInt(candidateCount); i < PERIOD_LIMIT_HOURS.length; i++) {
            if (isPeriodLimitCandidate(r, PERIOD_LIMIT_HOURS[i], isShrink, isRefusalDrawn) && candidate-- == 0) {
                limitHours = PERIOD_LIMIT_HOURS[i];
                break;
            }
        }
        if (isLimitRefused(r.refreshType, r.lengthHours, r.delayHours, limitHours)) {
            assertPeriodLimitRefused(engine, context, "ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT " + limitHours + " HOURS");
            counts.limitRefusals++;
            return;
        }
        if (limitHours < r.limitHours && r.isNearBackfillAccepted) {
            r.isShrunkAfterNearBackfill = true;
        }
        periodSetLimit(r, engine, context, limitHours);
    }

    // ALTER ... SET REFRESH LIMIT to a limit that the DDL takes. An extend may overwrite the backfills accepted before
    // it, as documented.
    private void periodSetLimit(PeriodRound r, CairoEngine engine, SqlExecutionContext context, int limitHours) throws Exception {
        engine.execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT " + limitHours + " HOURS", context);
        if (limitHours > r.limitHours) {
            r.mayBeOverwritten.addAll(r.accepted.keySet());
        }
        r.limitHours = limitHours;
        drainWalQueue(engine);
        applyPeriodModel(r);
    }

    private void refresh(Rnd rnd, Round r, ShapeCounts counts) throws Exception {
        final long anchorNow = anchor(readTimestamp(engine, sqlExecutionContext, "SELECT max(ts) FROM base_price"), r.clock);
        for (Long anchorAtCheck : r.unappliedAnchors.values()) {
            if (anchorAtCheck > anchorNow) {
                counts.retreatThenRefreshBeforeApply++;
                break;
            }
        }
        final boolean isFull = rnd.nextBoolean();
        // the limit the refresh runs with, and the boundary it stages its floor from
        final int runLimitHours = r.limitHours;
        final long[] runStagedBoundary = {computeStagedBoundary(r, engine, runLimitHours)};
        execute("REFRESH MATERIALIZED VIEW price_1h " + (isFull ? "FULL" : "INCREMENTAL"));
        final Throwable[] seamFailure = new Throwable[1];
        try (MatViewRefreshJob job = createMatViewRefreshJob()) {
            if (isFull && !r.isViewWalSuspended && r.limitHours > LIMIT_HOURS[0] && rnd.nextInt(3) == 0) {
                // a limit shrink after the FULL read its definition; it applies only with the view's WAL
                job.setOnBaseReaderSnapshotForTesting(guarded(seamFailure, () -> {
                    job.setOnBaseReaderSnapshotForTesting(null);
                    int limitHours = r.limitHours;
                    while (limitHours >= r.limitHours) {
                        limitHours = LIMIT_HOURS[rnd.nextInt(LIMIT_HOURS.length)];
                    }
                    setLimit(r, limitHours);
                    // the view's WAL applied before the FULL reads the view's newest row and the backfill frontier
                    runStagedBoundary[0] = computeStagedBoundary(r, engine, runLimitHours);
                    counts.shrinkDuringRun++;
                    backfill(rnd, r, true, counts);
                }));
            }
            if (rnd.nextInt(3) == 0) {
                job.setOnBeforeRunningRefreshFloorPublishForTesting(guarded(seamFailure, () -> {
                    job.setOnBeforeRunningRefreshFloorPublishForTesting(null);
                    if (rnd.nextBoolean()) {
                        baseInsert(rnd, r);
                        r.clock += (1 + rnd.nextInt(120)) * MINUTE_MICROS;
                        setClock(r);
                    }
                    backfill(rnd, r, true, counts);
                }));
            }
            if (rnd.nextInt(3) == 0) {
                job.setOnRunningRefreshFloorPublishedForTesting(guarded(seamFailure, () -> {
                    job.setOnRunningRefreshFloorPublishedForTesting(null);
                    backfill(rnd, r, true, counts);
                }));
            }
            if (rnd.nextInt(2) == 0) {
                job.setOnBatchCommittedForTesting(guarded(seamFailure, () -> {
                    job.setOnBatchCommittedForTesting(null);
                    baseInsert(rnd, r);
                    r.clock += (1 + rnd.nextInt(120)) * MINUTE_MICROS;
                    setClock(r);
                    backfill(rnd, r, true, counts);
                }));
            }
            drainMatViewQueue(job);
        }
        if (seamFailure[0] != null) {
            throw new AssertionError(seamFailure[0]);
        }
        assertCommittedFloor(r, viewState(engine), runStagedBoundary[0], runLimitHours);
    }

    private void runRound(Rnd rnd, BackfillInserter inserter, ShapeCounts counts, boolean isRestartRound) throws Exception {
        final Round r = new Round(inserter);
        r.committedFloors.add(floorKey(r.committedFloor, r.committedFloorLimitHours));
        r.clock = START_MICROS + rnd.nextInt(48) * HOUR_MICROS;
        setClock(r);
        execute("CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        for (int i = 0, n = 1 + rnd.nextInt(4); i < n; i++) {
            execute("INSERT INTO base_price VALUES ('a', " + (r.nextPrice++) + ".0, '" + ts(r.clock - (1 + rnd.nextInt(40)) * HOUR_MICROS) + "')");
        }
        execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
        r.limitHours = LIMIT_HOURS[rnd.nextInt(LIMIT_HOURS.length)];
        execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT " + r.limitHours + " HOURS");
        drainWalQueue();

        for (int step = 0; step < STEPS_PER_ROUND; step++) {
            switch (rnd.nextInt(12)) {
                case 0, 1 -> baseInsert(rnd, r);
                case 2 -> dropNewestPartition();
                case 3 -> {
                    execute("TRUNCATE TABLE base_price");
                    applyBaseWal(engine);
                    for (int i = 0, n = 1 + rnd.nextInt(3); i < n; i++) {
                        execute("INSERT INTO base_price VALUES ('a', " + (r.nextPrice++) + ".0, '" + ts(r.clock - (3 + rnd.nextInt(30)) * HOUR_MICROS) + "')");
                    }
                    applyBaseWal(engine);
                }
                case 4 -> {
                    r.clock += (rnd.nextInt(361) - 180) * MINUTE_MICROS;
                    setClock(r);
                }
                case 5, 6, 7 -> backfill(rnd, r, false, counts);
                case 8, 9 -> refresh(rnd, r, counts);
                case 10 -> {
                    if (r.isViewWalSuspended) {
                        execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
                        r.isViewWalSuspended = false;
                    } else if (rnd.nextBoolean()) {
                        execute("ALTER MATERIALIZED VIEW price_1h SUSPEND WAL");
                        r.isViewWalSuspended = true;
                    } else {
                        applyViewWal(r);
                    }
                }
                default -> {
                    final int limitHours = LIMIT_HOURS[rnd.nextInt(LIMIT_HOURS.length)];
                    // the change applies only with the view's WAL; an extend is rarer than a shrink, since it may
                    // overwrite the backfills accepted before it
                    if (!r.isViewWalSuspended && limitHours != r.limitHours && (limitHours < r.limitHours || rnd.nextInt(3) == 0)) {
                        setLimit(r, limitHours);
                    }
                }
            }
        }

        if (isRestartRound) {
            // the restart finds accepted backfills in the view's WAL: suspend it and backfill at the floor's bucket
            if (!r.isViewWalSuspended) {
                execute("ALTER MATERIALIZED VIEW price_1h SUSPEND WAL");
                r.isViewWalSuspended = true;
            }
            for (int attempt = 0; attempt < 3 && r.unappliedAnchors.isEmpty(); attempt++) {
                backfillAtFloor(r);
            }
            if (!r.unappliedAnchors.isEmpty()) {
                counts.restartWithUnappliedBackfill++;
            }
            engine.releaseInactive();
            engine.releaseAllWriters();
            try (
                    CairoEngine restarted = new CairoEngine(configuration);
                    SqlExecutionContext context = TestUtils.createSqlExecutionCtx(restarted)
            ) {
                restarted.load();
                restarted.buildViewGraphs();
                // the last FULL before the view's WAL applies the backfills the restart found unapplied
                final long replacedLo = lastFull(r, restarted, context, true);
                if (r.isViewWalSuspended) {
                    restarted.execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL", context);
                }
                drainWalQueue(restarted);
                assertOracle(r, restarted, context, replacedLo);
            }
            // the first engine keeps the table registry's lock, so it drops the tables
            execute("DROP MATERIALIZED VIEW price_1h");
            execute("DROP TABLE base_price");
            drainWalAndMatViewQueues();
        } else {
            if (r.isViewWalSuspended) {
                execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
            }
            applyViewWal(r);
            final long replacedLo = lastFull(r, engine, sqlExecutionContext, false);
            drainWalQueue();
            assertOracle(r, engine, sqlExecutionContext, replacedLo);
            execute("DROP MATERIALIZED VIEW price_1h");
            execute("DROP TABLE base_price");
            drainWalAndMatViewQueues();
        }
        counts.accepted += r.accepted.size();
        counts.refused += r.refused.size();
    }

    private void runPeriodRound(Rnd rnd, BackfillInserter inserter, PeriodShapeCounts counts, boolean isRestartRound) throws Exception {
        final PeriodRound r = new PeriodRound(inserter);
        r.clock = START_MICROS + rnd.nextInt(48) * HOUR_MICROS + rnd.nextInt(60) * MINUTE_MICROS;
        r.maxClock = r.clock;
        setClock(r);
        execute("CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        for (int i = 0, n = 1 + rnd.nextInt(4); i < n; i++) {
            execute("INSERT INTO base_price VALUES ('a', " + (r.nextPrice++) + ".0, '" + ts(r.clock - (1 + rnd.nextInt(40)) * HOUR_MICROS) + "')");
        }
        r.refreshType = rnd.nextInt(3);
        // half the views start without a period, so that they take backfills under their own floor alone first
        r.lengthHours = rnd.nextBoolean() ? 0 : (rnd.nextBoolean() ? 6 : 24);
        r.delayHours = r.lengthHours > 0 ? rnd.nextInt(3) : 0;
        do {
            r.limitHours = PERIOD_LIMIT_HOURS[rnd.nextInt(PERIOD_LIMIT_HOURS.length)];
        } while (isLimitRefused(r.refreshType, r.lengthHours, r.delayHours, r.limitHours));
        LOG.info().$("fuzz: period round [refresh=").$(refreshClause(r.refreshType, r.lengthHours, r.delayHours))
                .$(", limitHours=").$(r.limitHours)
                .$(", clock=").$(ts(r.clock))
                .I$();
        execute("CREATE MATERIALIZED VIEW price_1h REFRESH " + refreshClause(r.refreshType, r.lengthHours, r.delayHours)
                + " AS (" + VIEW_SQL + ") PARTITION BY DAY");
        execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT " + r.limitHours + " HOURS");
        final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
        drainPeriodRound(r, engine);

        for (int step = 0; step < STEPS_PER_PERIOD_ROUND; step++) {
            final int op = rnd.nextInt(17);
            LOG.info().$("fuzz: period step [step=").$(step)
                    .$(", op=").$(op)
                    .$(", clock=").$(ts(r.clock))
                    .$(", refresh=").$(refreshClause(r.refreshType, r.lengthHours, r.delayHours))
                    .$(", limitHours=").$(r.limitHours)
                    .I$();
            switch (op) {
                case 0, 1, 2 -> periodBaseInsert(rnd, r, engine, sqlExecutionContext);
                case 3 -> {
                    r.clock += (1 + rnd.nextInt(120)) * MINUTE_MICROS;
                    setClock(r);
                }
                case 4 -> {
                    r.clock += (rnd.nextInt(3) == 0 ? -1 : 1) * (1 + rnd.nextInt(180)) * MINUTE_MICROS;
                    setClock(r);
                }
                case 5, 6 -> periodEnd(rnd, r, engine, sqlExecutionContext, timerJob, counts, false);
                case 7, 8, 9 -> periodBackfill(rnd, r, engine, sqlExecutionContext, false, counts, 3);
                case 10 -> {
                    execute("REFRESH MATERIALIZED VIEW price_1h " + (rnd.nextBoolean() ? "FULL" : "INCREMENTAL"));
                    drainPeriodRound(r, engine);
                }
                case 11 -> {
                    periodAlterRefresh(rnd, r, engine, sqlExecutionContext, counts);
                    if (r.isAlteredToPeriodWithBackfill && rnd.nextBoolean()) {
                        periodEnd(rnd, r, engine, sqlExecutionContext, timerJob, counts, false);
                    }
                }
                case 12 -> periodSetLimit(rnd, r, engine, sqlExecutionContext, counts, rnd.nextInt(4) != 0, true);
                case 13 -> {
                    // a backfill near backfill_max_ts, then a limit shrink before the next period end
                    periodBackfill(rnd, r, engine, sqlExecutionContext, false, counts, 2);
                    periodSetLimit(rnd, r, engine, sqlExecutionContext, counts, true, false);
                }
                case 14 -> {
                    if (r.isViewWalSuspended) {
                        execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
                        r.isViewWalSuspended = false;
                        drainWalQueue();
                        applyPeriodModel(r);
                    } else if (rnd.nextInt(3) == 0) {
                        execute("ALTER MATERIALIZED VIEW price_1h SUSPEND WAL");
                        r.isViewWalSuspended = true;
                    } else {
                        drainWalQueue();
                        applyPeriodModel(r);
                    }
                }
                case 15 -> {
                    // a view without a period gets one, and its first period refresh runs; a view with one loses it
                    if (r.lengthHours == 0) {
                        if (periodAlterToImmediatePeriod(rnd, r, engine, sqlExecutionContext, counts)) {
                            periodEnd(rnd, r, engine, sqlExecutionContext, timerJob, counts, false);
                        }
                    } else if (!r.isViewWalSuspended) {
                        periodAlterRefresh(r, engine, sqlExecutionContext, counts, PERIOD_IMMEDIATE, 0, 0);
                    }
                }
                default -> drainPeriodRound(r, engine);
            }
            r.maxClock = Math.max(r.maxClock, r.clock);
        }

        if (isRestartRound) {
            periodRestart(rnd, r, counts);
        } else {
            if (r.isViewWalSuspended) {
                execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
                r.isViewWalSuspended = false;
            }
            periodEnd(rnd, r, engine, sqlExecutionContext, timerJob, counts, false);
            assertPositions(r, viewState(engine));
            assertBackfillRows(r.accepted, r.mayBeOverwritten, engine, sqlExecutionContext);
        }
        execute("DROP MATERIALIZED VIEW price_1h");
        execute("DROP TABLE base_price");
        drainWalAndMatViewQueues();
        counts.accepted += r.accepted.size();
        counts.refused += r.refused.size();
    }

    // A round whose view refreshes IMMEDIATE and starts without REFRESH LIMIT and without a period, see the class comment.
    // It uses the round model's accepted, refused and may-be-overwritten backfills, clock, limit and counters only.
    private void runUnlimitedPeriodRound(Rnd rnd, BackfillInserter inserter, UnlimitedShapeCounts counts) throws Exception {
        final Round r = new Round(inserter);
        r.clock = START_MICROS + rnd.nextInt(48) * HOUR_MICROS + rnd.nextInt(60) * MINUTE_MICROS;
        setClock(r);
        execute("CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        // rows up to 60 hours back, so that the base spans up to four days, with gaps between them
        for (int i = 0, n = 2 + rnd.nextInt(6); i < n; i++) {
            execute("INSERT INTO base_price VALUES ('a', " + (r.nextPrice++) + ".0, '" + ts(r.clock - (1 + rnd.nextInt(60)) * HOUR_MICROS) + "')");
        }
        final int lengthHours = rnd.nextBoolean() ? 6 : 24;
        final int delayHours = rnd.nextInt(3);
        LOG.info().$("fuzz: unlimited period round [period=").$(refreshClause(PERIOD_IMMEDIATE, lengthHours, delayHours))
                .$(", clock=").$(ts(r.clock))
                .I$();
        execute("CREATE MATERIALIZED VIEW price_1h REFRESH IMMEDIATE AS (" + VIEW_SQL + ") PARTITION BY DAY");
        drainWalAndMatViewQueues();
        final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
        boolean isPeriodView = false;

        for (int step = 0; step < STEPS_PER_UNLIMITED_PERIOD_ROUND; step++) {
            switch (rnd.nextInt(10)) {
                case 0, 1 -> {
                    baseInsert(rnd, r);
                    // the refresh of the commit, which computes the complete periods of a period view
                    drainWalAndMatViewQueues();
                }
                case 2 -> {
                    r.clock += (1 + rnd.nextInt(120)) * MINUTE_MICROS;
                    setClock(r);
                }
                case 3 -> {
                    if (r.limitHours > 0) {
                        unlimitedRoundBackfill(rnd, r, false, counts);
                    }
                }
                case 4, 5, 6 -> {
                    if (!isPeriodView) {
                        // The view gets its period without a limit, which leaves lastPeriodHi unset: the period
                        // refresh below reads no limit and starts at the base's first row. The removal may overwrite
                        // the backfills accepted before it, as documented.
                        if (r.limitHours > 0) {
                            r.mayBeOverwritten.addAll(r.accepted.keySet());
                            unlimitedRoundSetLimit(r, 0, counts);
                        }
                        execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH " + refreshClause(PERIOD_IMMEDIATE, lengthHours, delayHours));
                        drainWalQueue();
                        isPeriodView = true;
                    }
                    unlimitedRoundPeriodEnd(rnd, r, counts, timerJob, lengthHours, delayHours);
                }
                case 7, 8 -> {
                    if (isPeriodView) {
                        // a FULL refresh of the view without a period clears lastPeriodHi
                        execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH IMMEDIATE");
                        drainWalQueue();
                        execute("REFRESH MATERIALIZED VIEW price_1h FULL");
                        drainWalAndMatViewQueues();
                        isPeriodView = false;
                    }
                }
                default -> {
                    if (r.limitHours == 0) {
                        unlimitedRoundSetLimit(r, drawPeriodLimitHours(rnd, lengthHours, delayHours), counts);
                    } else if (rnd.nextBoolean()) {
                        // a view without a limit takes no backfill, and its refreshes may overwrite the backfills
                        // accepted before, as documented
                        r.mayBeOverwritten.addAll(r.accepted.keySet());
                        unlimitedRoundSetLimit(r, 0, counts);
                    }
                }
            }
        }

        if (r.limitHours > 0) {
            // a last FULL under the limit folds every accepted backfill
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
        }
        drainWalAndMatViewQueues();
        assertBackfillRows(r.accepted, r.mayBeOverwritten, engine, sqlExecutionContext);
        execute("DROP MATERIALIZED VIEW price_1h");
        execute("DROP TABLE base_price");
        drainWalAndMatViewQueues();
        counts.accepted += r.accepted.size();
        counts.refused += r.refused.size();
    }

    // A round whose view starts without REFRESH LIMIT, see the class comment. It uses the round model's accepted,
    // refused and may-be-overwritten backfills, clock, limit and counters only. pendingLimitRnd draws the shapes of a
    // limit that waits in the view's WAL.
    private void runUnlimitedRound(Rnd rnd, Rnd pendingLimitRnd, BackfillInserter inserter, UnlimitedShapeCounts counts) throws Exception {
        final Round r = new Round(inserter);
        r.pendingLimitRnd = pendingLimitRnd;
        r.clock = START_MICROS + rnd.nextInt(48) * HOUR_MICROS;
        setClock(r);
        execute("CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        // rows up to 60 hours back, so that the base spans up to four days, with gaps between them
        for (int i = 0, n = 2 + rnd.nextInt(6); i < n; i++) {
            execute("INSERT INTO base_price VALUES ('a', " + (r.nextPrice++) + ".0, '" + ts(r.clock - (1 + rnd.nextInt(60)) * HOUR_MICROS) + "')");
        }
        execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
        drainWalQueue();

        for (int step = 0; step < STEPS_PER_UNLIMITED_ROUND; step++) {
            switch (rnd.nextInt(10)) {
                case 0, 1 -> baseInsert(rnd, r);
                case 2 -> {
                    r.clock += (rnd.nextInt(361) - 120) * MINUTE_MICROS;
                    setClock(r);
                }
                case 3 -> {
                    if (r.limitHours > 0) {
                        unlimitedRoundBackfill(rnd, r, false, counts);
                    }
                }
                case 4, 5, 6, 7 -> unlimitedRoundRefresh(rnd, r, counts);
                default -> {
                    if (r.limitHours == 0) {
                        if (pendingLimitRnd.nextInt(4) == 0) {
                            unlimitedRoundAddAndRemoveLimit(r, counts);
                        }
                        unlimitedRoundSetLimit(r, LIMIT_HOURS[rnd.nextInt(LIMIT_HOURS.length)], counts);
                    } else if (rnd.nextBoolean()) {
                        // a view without a limit takes no backfill, and its refreshes may overwrite the backfills
                        // accepted before, as documented
                        r.mayBeOverwritten.addAll(r.accepted.keySet());
                        unlimitedRoundSetLimit(r, 0, counts);
                    }
                }
            }
        }

        if (r.limitHours > 0) {
            // a last FULL under the limit folds every accepted backfill
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
        }
        drainWalAndMatViewQueues();
        assertBackfillRows(r.accepted, r.mayBeOverwritten, engine, sqlExecutionContext);
        if (pendingLimitRnd.nextBoolean()) {
            if (r.limitHours > 0) {
                unlimitedRoundSetLimit(r, 0, counts);
            }
            unlimitedRoundRestartWithPendingLimit(r, counts);
        }
        // the first engine keeps the table registry's lock, so it drops the tables
        execute("DROP MATERIALIZED VIEW price_1h");
        execute("DROP TABLE base_price");
        drainWalAndMatViewQueues();
        counts.accepted += r.accepted.size();
        counts.refused += r.refused.size();
    }

    // Sets another REFRESH LIMIT and applies the view's WAL, which is not suspended.
    private void setLimit(Round r, int limitHours) throws Exception {
        if (limitHours > r.limitHours) {
            // ALTER that extends the limit recomputes the newly managed zone and may overwrite backfills, as documented
            r.mayBeOverwritten.addAll(r.accepted.keySet());
        }
        r.limitHours = limitHours;
        execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT " + limitHours + " HOURS");
        applyViewWal(r);
    }

    // A backfill of an unlimited round, while the view has a limit: below the base's first row, inside the base's range,
    // gaps included, or around backfill_max_ts, from three buckets below its floor to three above. The check accepts or
    // refuses it with the managed-zone refusal; isDuringUnlimitedRun counts it for a refresh that started without a
    // limit.
    private void unlimitedRoundBackfill(Rnd rnd, Round r, boolean isDuringUnlimitedRun, UnlimitedShapeCounts counts) throws Exception {
        final long baseMin = readTimestamp(engine, sqlExecutionContext, "SELECT min(ts) FROM base_price");
        final long baseMax = readTimestamp(engine, sqlExecutionContext, "SELECT max(ts) FROM base_price");
        final long ts = switch (rnd.nextInt(3)) {
            case 0 -> baseMin - (1 + rnd.nextInt(6 * 60)) * MINUTE_MICROS;
            case 1 -> baseMin + rnd.nextLong(baseMax - baseMin + 1);
            default -> readTimestamp(engine, sqlExecutionContext, PERIOD_BACKFILL_MAX_TS_SQL)
                    + (rnd.nextInt(7) - 3) * HOUR_MICROS - (1 + rnd.nextInt(59)) * MINUTE_MICROS;
        };
        if (ts < 0) {
            return;
        }
        final String sym = "b" + r.nextSym++;
        try {
            r.inserter.insert(engine, sqlExecutionContext, "INSERT INTO price_1h VALUES ('" + sym + "', 99.0, '" + ts(ts) + "')");
            r.accepted.put(sym, ts);
            if (isDuringUnlimitedRun) {
                counts.acceptedDuringUnlimitedRun++;
            }
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), MANAGED_ZONE_REFUSAL);
            assertManagedZoneRefusalMarker(e);
            r.refused.add(sym);
            if (isDuringUnlimitedRun) {
                counts.refusedDuringUnlimitedRun++;
            }
        }
    }

    // Runs the queued refreshes with the seams of an unlimited round armed: the seam drawn to add the limit adds it, see
    // unlimitedRoundSeam(), and each seam drawn to backfill backfills once the view has a limit. Then the view's WAL
    // applies, and the round's oracle runs.
    private void unlimitedRoundDrainRefresh(
            Rnd rnd,
            Round r,
            UnlimitedShapeCounts counts,
            int alterSeam,
            boolean isFull,
            int limitHours,
            boolean[] isBackfillSeam,
            boolean isUnlimitedRun
    ) throws Exception {
        // the symbol of the first backfill in the refresh's seams
        final int firstSym = r.nextSym;
        final Throwable[] seamFailure = new Throwable[1];
        try (MatViewRefreshJob job = createMatViewRefreshJob()) {
            // each seam fires once: a refresh that plans again under the limit reaches some of them twice
            job.setOnAllRowsRunningRefreshFloorPublishedForTesting(guarded(seamFailure, () -> {
                job.setOnAllRowsRunningRefreshFloorPublishedForTesting(null);
                unlimitedRoundSeam(rnd, r, counts, UNLIMITED_SEAM_BETWEEN_FULL_READS, alterSeam, isFull, limitHours, isBackfillSeam, isUnlimitedRun);
            }));
            job.setOnBaseReaderSnapshotForTesting(guarded(seamFailure, () -> {
                job.setOnBaseReaderSnapshotForTesting(null);
                unlimitedRoundSeam(rnd, r, counts, UNLIMITED_SEAM_SNAPSHOT, alterSeam, isFull, limitHours, isBackfillSeam, isUnlimitedRun);
            }));
            job.setOnBeforeRunningRefreshFloorPublishForTesting(guarded(seamFailure, () -> {
                job.setOnBeforeRunningRefreshFloorPublishForTesting(null);
                unlimitedRoundSeam(rnd, r, counts, UNLIMITED_SEAM_BEFORE_PUBLICATION, alterSeam, isFull, limitHours, isBackfillSeam, isUnlimitedRun);
            }));
            job.setOnLowestBucketRunningRefreshFloorPublishedForTesting(guarded(seamFailure, () -> {
                job.setOnLowestBucketRunningRefreshFloorPublishedForTesting(null);
                countAcceptedAboveLowestBucketFloor(r, counts, firstSym, viewState(engine).getRunningRefreshFrozenBoundaryFloor());
                unlimitedRoundSeam(rnd, r, counts, UNLIMITED_SEAM_AFTER_LOWEST_BUCKET_PUBLICATION, alterSeam, isFull, limitHours, isBackfillSeam, isUnlimitedRun);
            }));
            job.setOnBatchCommittedForTesting(guarded(seamFailure, () -> {
                job.setOnBatchCommittedForTesting(null);
                unlimitedRoundSeam(rnd, r, counts, UNLIMITED_SEAM_BATCH, alterSeam, isFull, limitHours, isBackfillSeam, isUnlimitedRun);
            }));
            job.setOnRunningRefreshFloorPublishedForTesting(guarded(seamFailure, () -> {
                job.setOnRunningRefreshFloorPublishedForTesting(null);
                unlimitedRoundSeam(rnd, r, counts, UNLIMITED_SEAM_LIMIT_PROTOCOL_PUBLICATION, alterSeam, isFull, limitHours, isBackfillSeam, isUnlimitedRun);
            }));
            drainMatViewQueue(job);
        }
        if (seamFailure[0] != null) {
            throw new AssertionError(seamFailure[0]);
        }
        drainWalQueue();
        assertBackfillRows(r.accepted, r.mayBeOverwritten, engine, sqlExecutionContext);
    }

    // The period timer's refresh in an unlimited period round. The clock moves to the end of the incomplete period plus
    // its delay, and up to an hour on, and the timer queues the period refresh, which runs with the seams of an unlimited
    // round armed. One that starts without a limit adds one that covers the LENGTH plus DELAY before or right after it
    // publishes the floor of its lowest bucket, where it plans again under the limit, or between its batch commits, and a
    // backfill follows in the same seam.
    private void unlimitedRoundPeriodEnd(
            Rnd rnd,
            Round r,
            UnlimitedShapeCounts counts,
            MatViewTimerJob timerJob,
            int lengthHours,
            int delayHours
    ) throws Exception {
        final long periodTs = r.clock - delayHours * HOUR_MICROS;
        final long periodLo = periodTs - Math.floorMod(periodTs, lengthHours * HOUR_MICROS);
        r.clock = periodLo + (lengthHours + delayHours) * HOUR_MICROS + rnd.nextInt(60) * MINUTE_MICROS;
        setClock(r);
        final boolean isUnlimitedRun = r.limitHours == 0;
        final int alterSeam = isUnlimitedRun ? drawIncrementalAlterSeam(rnd) : -1;
        final int limitHours = drawPeriodLimitHours(rnd, lengthHours, delayHours);
        final boolean[] isBackfillSeam = drawBackfillSeams(rnd);
        if (isUnlimitedRun) {
            isBackfillSeam[alterSeam] = true;
        }
        drainMatViewTimerQueue(timerJob);
        unlimitedRoundDrainRefresh(rnd, r, counts, alterSeam, false, limitHours, isBackfillSeam, isUnlimitedRun);
        if (isUnlimitedRun && r.limitHours > 0) {
            counts.limitAddedDuringUnlimitedPeriodRefresh++;
        }
    }

    // REFRESH FULL or INCREMENTAL in an unlimited round. A refresh that starts without a limit adds one in one of the
    // seams that it reaches: a FULL between its two reads of the definition, at its base snapshot, before it publishes
    // the floor of its lowest bucket after the truncate, or between its batch commits; an incremental refresh before or
    // right after it publishes the floor of its lowest bucket, where it plans again under the limit, or between its batch
    // commits. The seams backfill once the view has a limit. Then the view's WAL applies, and the round's oracle runs.
    private void unlimitedRoundRefresh(Rnd rnd, Round r, UnlimitedShapeCounts counts) throws Exception {
        final boolean isFull = rnd.nextBoolean();
        final boolean isUnlimitedRun = r.limitHours == 0;
        final int alterSeam;
        if (!isUnlimitedRun) {
            alterSeam = -1;
        } else if (isFull) {
            alterSeam = switch (rnd.nextInt(4)) {
                case 0 -> UNLIMITED_SEAM_BETWEEN_FULL_READS;
                case 1 -> UNLIMITED_SEAM_SNAPSHOT;
                case 2 -> UNLIMITED_SEAM_BEFORE_PUBLICATION;
                default -> UNLIMITED_SEAM_BATCH;
            };
        } else {
            alterSeam = drawIncrementalAlterSeam(rnd);
        }
        final int limitHours = LIMIT_HOURS[rnd.nextInt(LIMIT_HOURS.length)];
        final boolean[] isBackfillSeam = drawBackfillSeams(rnd);
        execute("REFRESH MATERIALIZED VIEW price_1h " + (isFull ? "FULL" : "INCREMENTAL"));
        unlimitedRoundDrainRefresh(rnd, r, counts, alterSeam, isFull, limitHours, isBackfillSeam, isUnlimitedRun);
    }

    // A seam of a refresh in an unlimited round. The seam drawn to add the limit does so, as an ALTER that applies while
    // the refresh runs, and counts the shape: a FULL that adds it between its reads runs under it without a truncate, an
    // incremental or period refresh that adds it before or right after the publication of its lowest bucket's floor
    // plans again under it, and every other refresh runs to its end without a limit. A seam drawn to backfill does so
    // once the view has a limit.
    private void unlimitedRoundSeam(
            Rnd rnd,
            Round r,
            UnlimitedShapeCounts counts,
            int seam,
            int alterSeam,
            boolean isFull,
            int limitHours,
            boolean[] isBackfillSeam,
            boolean isUnlimitedRun
    ) throws Exception {
        if (seam == alterSeam) {
            unlimitedRoundSetLimit(r, limitHours, counts);
            if (seam == UNLIMITED_SEAM_BETWEEN_FULL_READS) {
                counts.limitAddedBetweenFullReads++;
            } else if (seam == UNLIMITED_SEAM_AFTER_LOWEST_BUCKET_PUBLICATION) {
                counts.limitAddedAfterLowestBucketPublication++;
            } else if (seam == UNLIMITED_SEAM_BEFORE_PUBLICATION && !isFull) {
                counts.limitAddedWhilePlanning++;
            } else {
                counts.limitAddedAfterPlanning++;
            }
        }
        if (isBackfillSeam[seam] && r.limitHours > 0) {
            unlimitedRoundBackfill(rnd, r, isUnlimitedRun, counts);
        }
    }

    // ALTER ... SET REFRESH LIMIT to the given hours, 0 removing the limit, and the view's WAL applies. In an unlimited
    // round, an ALTER that adds the limit sometimes waits in the view's WAL while a backfill meets the commit-time check,
    // see unlimitedRoundBackfillWhileLimitPending().
    private void unlimitedRoundSetLimit(Round r, int limitHours, UnlimitedShapeCounts counts) throws Exception {
        execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT " + limitHours + " HOURS");
        if (limitHours > 0 && r.limitHours == 0 && r.pendingLimitRnd != null && r.pendingLimitRnd.nextBoolean()) {
            unlimitedRoundBackfillWhileLimitPending(r, counts);
        }
        drainWalQueue();
        r.limitHours = limitHours;
    }

    // ALTER ... SET REFRESH LIMIT that adds a limit and SET REFRESH LIMIT 0 apply in one WAL apply run: the second removes
    // the limit that the first gave, so none waits, and a backfill through a WAL writer of the view gets the refusal no
    // later write can pass.
    private void unlimitedRoundAddAndRemoveLimit(Round r, UnlimitedShapeCounts counts) throws Exception {
        execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT " + LIMIT_HOURS[r.pendingLimitRnd.nextInt(LIMIT_HOURS.length)] + " HOURS");
        execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 0 HOURS");
        drainWalQueue();
        final TableToken viewToken = engine.verifyTableName("price_1h");
        Assert.assertFalse(engine.isBackfillableMatView(viewToken));
        Assert.assertFalse(engine.isMatViewBackfillOpening(viewToken));
        final String sym = "p" + r.nextPendingSym++;
        final CairoException refusal = backfillThroughViewWriter(engine, sym, r.clock - (1 + r.pendingLimitRnd.nextInt(72)) * HOUR_MICROS);
        Assert.assertNotNull("the backfill must be refused without a limit: " + sym, refusal);
        TestUtils.assertEquals(GATE_REFUSAL, refusal.getFlyweightMessage());
        Assert.assertTrue(refusal.isSchemaMismatch());
        Assert.assertFalse(refusal.isManagedZoneRefusal());
        r.refused.add(sym);
        counts.addedThenRemovedInOneRun++;
    }

    // A backfill through a WAL writer of the view, a handle past the backfill gate as a cached ILP or QWP table handle is,
    // while an ALTER that adds the view's REFRESH LIMIT waits in the view's WAL: the commit-time check refuses it with
    // the refusal a later write can pass, and nothing of it lands.
    private void unlimitedRoundBackfillWhileLimitPending(Round r, UnlimitedShapeCounts counts) {
        Assert.assertFalse(engine.isBackfillableMatView(engine.verifyTableName("price_1h")));
        final String sym = "p" + r.nextPendingSym++;
        final CairoException refusal = backfillThroughViewWriter(engine, sym, r.clock - (1 + r.pendingLimitRnd.nextInt(72)) * HOUR_MICROS);
        Assert.assertNotNull("the backfill must be refused while the view's REFRESH LIMIT waits in its WAL: " + sym, refusal);
        TestUtils.assertEquals(PENDING_LIMIT_REFUSAL, refusal.getFlyweightMessage());
        assertManagedZoneRefusalMarker(refusal);
        r.refused.add(sym);
        counts.refusedWhileLimitPending++;
    }

    // Ends an unlimited round with a restart while the view, without a limit, holds in its WAL an ALTER that adds one,
    // sometimes followed by one that removes it or by ALTER ... AS. The boot load claims what the view's WAL holds
    // unapplied: a backfill through a WAL writer of the view gets the refusal a later write can pass, and lands nothing,
    // until the WAL applies. Then the final limit decides: a frozen-zone backfill lands under a limit, and without one
    // the refusal is permanent. The round's oracle holds on the restarted engine.
    private void unlimitedRoundRestartWithPendingLimit(Round r, UnlimitedShapeCounts counts) throws Exception {
        final Rnd rnd = r.pendingLimitRnd;
        final int limitHours = LIMIT_HOURS[rnd.nextInt(LIMIT_HOURS.length)];
        execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT " + limitHours + " HOURS");
        final int finalLimitHours;
        switch (rnd.nextInt(3)) {
            case 0 -> {
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 0 HOURS");
                finalLimitHours = 0;
            }
            case 1 -> {
                execute("ALTER MATERIALIZED VIEW price_1h AS (" + VIEW_SQL + ")");
                finalLimitHours = limitHours;
            }
            default -> finalLimitHours = limitHours;
        }
        counts.restartWithPendingLimit++;
        engine.releaseInactive();
        engine.releaseAllWriters();
        try (
                CairoEngine restarted = new CairoEngine(configuration);
                SqlExecutionContext context = TestUtils.createSqlExecutionCtx(restarted)
        ) {
            restarted.load();
            restarted.buildViewGraphs();
            final TableToken viewToken = restarted.verifyTableName("price_1h");
            Assert.assertFalse(restarted.isBackfillableMatView(viewToken));
            Assert.assertTrue(restarted.isMatViewBackfillOpening(viewToken));
            final String pendingSym = "p" + r.nextPendingSym++;
            final CairoException pendingRefusal = backfillThroughViewWriter(restarted, pendingSym, r.clock - (1 + rnd.nextInt(72)) * HOUR_MICROS);
            Assert.assertNotNull("the backfill must be refused while the view's REFRESH LIMIT waits in its WAL: " + pendingSym, pendingRefusal);
            TestUtils.assertEquals(PENDING_LIMIT_REFUSAL, pendingRefusal.getFlyweightMessage());
            assertManagedZoneRefusalMarker(pendingRefusal);
            r.refused.add(pendingSym);

            drainWalQueue(restarted);
            Assert.assertEquals(finalLimitHours > 0, restarted.isBackfillableMatView(viewToken));
            Assert.assertEquals(finalLimitHours > 0, restarted.isMatViewBackfillOpening(viewToken));
            final String sym = "p" + r.nextPendingSym++;
            // days below the base's rows and every floor
            final long frozenTs = START_MICROS - 240 * HOUR_MICROS + rnd.nextInt(60) * MINUTE_MICROS;
            final CairoException refusal = backfillThroughViewWriter(restarted, sym, frozenTs);
            if (finalLimitHours > 0) {
                Assert.assertNull("a frozen-zone backfill lands under the view's limit: " + sym, refusal);
                r.accepted.put(sym, frozenTs);
                drainWalQueue(restarted);
            } else {
                Assert.assertNotNull("the backfill must be refused without a limit: " + sym, refusal);
                TestUtils.assertEquals(GATE_REFUSAL, refusal.getFlyweightMessage());
                Assert.assertTrue(refusal.isSchemaMismatch());
                r.refused.add(sym);
            }
            assertBackfillRows(r.accepted, r.mayBeOverwritten, restarted, context);
        }
    }

    // Backfills a row through a WAL writer of the view, which is past the backfill gate as a cached ILP or QWP table
    // handle is. Returns the commit's refusal, after which the view's WAL holds nothing new, or null when the row is in
    // the view's WAL.
    private static CairoException backfillThroughViewWriter(CairoEngine engine, String sym, long ts) {
        final TableToken viewToken = engine.verifyTableName("price_1h");
        final long viewSeqTxn = engine.getTableSequencerAPI().lastTxn(viewToken);
        try (WalWriter walWriter = engine.getWalWriter(viewToken)) {
            final TableWriter.Row row = walWriter.newRow(ts);
            row.putSym(0, sym);
            row.putDouble(1, 99.0);
            row.append();
            try {
                walWriter.commit();
            } catch (CairoException e) {
                Assert.assertEquals(viewSeqTxn, engine.getTableSequencerAPI().lastTxn(viewToken));
                return e;
            }
        }
        Assert.assertEquals(viewSeqTxn + 1, engine.getTableSequencerAPI().lastTxn(viewToken));
        return null;
    }

    private static Runnable guarded(Throwable[] failure, TestUtils.CheckedRunnable body) {
        return () -> {
            try {
                body.run();
            } catch (Throwable th) {
                if (failure[0] == null) {
                    failure[0] = th;
                }
            }
        };
    }

    private static void setClock(Round r) {
        currentMicros = r.clock;
    }

    private static void setClock(PeriodRound r) {
        currentMicros = r.clock;
    }

    // Executes the INSERTs of the backfills, a quarter of them while queries hold every pooled reader of the view, and
    // counts those by their outcome. An Rnd of its own draws them, which keeps the rounds that each seed of the other
    // Rnds draws.
    private static class BackfillInserter {
        private final Rnd rnd;
        private int acceptedWithoutFreeReader;
        private int refusedWithoutFreeReader;

        private BackfillInserter(Rnd rnd) {
            this.rnd = rnd;
        }

        @Override
        public String toString() {
            return "[acceptedWithoutFreeReader=" + acceptedWithoutFreeReader
                    + ", refusedWithoutFreeReader=" + refusedWithoutFreeReader
                    + ']';
        }

        private void insert(CairoEngine engine, SqlExecutionContext context, String sql) throws SqlException {
            if (rnd.nextInt(4) > 0) {
                engine.execute(sql, context);
                return;
            }
            try (ExhaustedReaderPool ignored = new ExhaustedReaderPool(engine, engine.verifyTableName("price_1h"))) {
                engine.execute(sql, context);
                acceptedWithoutFreeReader++;
            } catch (CairoException e) {
                refusedWithoutFreeReader++;
                throw e;
            }
        }
    }

    private static class Round {
        final Map<String, Long> accepted = new HashMap<>();
        // the accepted-backfill frontier each accepted backfill records at its check: its bucket end plus the limit
        final Map<String, Long> acceptedBackfillFrontiers = new HashMap<>();
        // the committed floors and their limits that the view's state held, the initial none included
        final Set<String> committedFloors = new HashSet<>();
        final BackfillInserter inserter;
        final Set<String> mayBeOverwritten = new HashSet<>();
        final Set<String> refused = new HashSet<>();
        // the anchor min(max(base_ts), now) each accepted backfill was checked against, while its WAL has not applied
        final Map<String, Long> unappliedAnchors = new HashMap<>();
        // the model's backfill frontier: the largest frontier of the accepted backfills that the view's WAL applied
        long backfillFrontier = Long.MIN_VALUE;
        long clock;
        // the model's committed floor and the limit of the refresh that committed it
        long committedFloor = Numbers.LONG_NULL;
        int committedFloorLimitHours;
        boolean isViewWalSuspended;
        int limitHours;
        // the symbol number of the next backfill of the shapes of a limit that waits in the view's WAL
        int nextPendingSym;
        int nextPrice = 1;
        int nextSym;
        // draws the shapes of a limit that waits in the view's WAL in an unlimited round, null in every other round
        Rnd pendingLimitRnd;

        private Round(BackfillInserter inserter) {
            this.inserter = inserter;
        }
    }

    private static class PeriodRound {
        final Map<String, Long> accepted = new HashMap<>();
        final BackfillInserter inserter;
        final Set<String> mayBeOverwritten = new HashSet<>();
        final Set<String> refused = new HashSet<>();
        // the accepted backfills that the view's WAL has not applied
        final Set<String> unapplied = new HashSet<>();
        // the highest bucket end of the backfills accepted since the engine started and, after a restart, of those the
        // restart found unapplied
        long acceptedBucketEnd = Long.MIN_VALUE;
        // the highest bucket end of the backfills that the view's WAL applied
        long appliedBucketEnd = Long.MIN_VALUE;
        long clock;
        int delayHours;
        // ALTER ... SET REFRESH added a period to the view, which held backfills, and no period refresh ran since
        boolean isAlteredToPeriodWithBackfill;
        // a backfill within two buckets of backfill_max_ts was accepted, and no period refresh ran since
        boolean isNearBackfillAccepted;
        boolean isRestarted;
        // a limit shrink followed such a backfill
        boolean isShrunkAfterNearBackfill;
        boolean isViewWalSuspended;
        // 0 for a view without a period
        int lengthHours;
        int limitHours;
        // the latest clock of the steps before the current one
        long maxClock;
        int nextPrice = 1;
        int nextSym;
        // PERIOD_IMMEDIATE, PERIOD_EVERY or PERIOD_MANUAL
        int refreshType;

        private PeriodRound(BackfillInserter inserter) {
            this.inserter = inserter;
        }
    }

    private static class PeriodShapeCounts {
        int accepted;
        int backfillDuringPeriodRefresh;
        int checkedAfterAlterToPeriodWithBackfill;
        int foldAfterRestart;
        int foldRaisedLowerBound;
        int limitRefusals;
        int periodRefreshChecked;
        int refused;
        int refusedAtPeriodCap;
        int restartWithUnappliedBackfill;
        int wholeAfterShrinkNearBackfill;

        @Override
        public String toString() {
            return "[accepted=" + accepted
                    + ", refused=" + refused
                    + ", refusedAtPeriodCap=" + refusedAtPeriodCap
                    + ", limitRefusals=" + limitRefusals
                    + ", periodRefreshChecked=" + periodRefreshChecked
                    + ", foldRaisedLowerBound=" + foldRaisedLowerBound
                    + ", checkedAfterAlterToPeriodWithBackfill=" + checkedAfterAlterToPeriodWithBackfill
                    + ", backfillDuringPeriodRefresh=" + backfillDuringPeriodRefresh
                    + ", wholeAfterShrinkNearBackfill=" + wholeAfterShrinkNearBackfill
                    + ", restartWithUnappliedBackfill=" + restartWithUnappliedBackfill
                    + ", foldAfterRestart=" + foldAfterRestart
                    + ']';
        }
    }

    private static class UnlimitedShapeCounts {
        int accepted;
        // see countAcceptedAboveLowestBucketFloor()
        int acceptedAboveLowestBucketFloor;
        int acceptedDuringUnlimitedRun;
        // see unlimitedRoundAddAndRemoveLimit()
        int addedThenRemovedInOneRun;
        int limitAddedAfterLowestBucketPublication;
        int limitAddedAfterPlanning;
        int limitAddedBetweenFullReads;
        // in a seam of the period timer's refresh, which started without a limit
        int limitAddedDuringUnlimitedPeriodRefresh;
        int limitAddedWhilePlanning;
        int refused;
        int refusedDuringUnlimitedRun;
        // see unlimitedRoundBackfillWhileLimitPending()
        int refusedWhileLimitPending;
        // see unlimitedRoundRestartWithPendingLimit()
        int restartWithPendingLimit;

        @Override
        public String toString() {
            return "[accepted=" + accepted
                    + ", refused=" + refused
                    + ", refusedWhileLimitPending=" + refusedWhileLimitPending
                    + ", addedThenRemovedInOneRun=" + addedThenRemovedInOneRun
                    + ", restartWithPendingLimit=" + restartWithPendingLimit
                    + ", acceptedDuringUnlimitedRun=" + acceptedDuringUnlimitedRun
                    + ", refusedDuringUnlimitedRun=" + refusedDuringUnlimitedRun
                    + ", limitAddedBetweenFullReads=" + limitAddedBetweenFullReads
                    + ", limitAddedWhilePlanning=" + limitAddedWhilePlanning
                    + ", limitAddedAfterLowestBucketPublication=" + limitAddedAfterLowestBucketPublication
                    + ", limitAddedAfterPlanning=" + limitAddedAfterPlanning
                    + ", limitAddedDuringUnlimitedPeriodRefresh=" + limitAddedDuringUnlimitedPeriodRefresh
                    + ", acceptedAboveLowestBucketFloor=" + acceptedAboveLowestBucketFloor
                    + ']';
        }
    }

    private void runUnappliedLimitChangeRound(Rnd rnd, UnappliedLimitChangeShapeCounts counts, int round) throws Exception {
        final int[] limits = {0, 1, 6, 24, 48};
        final int initialLimit = limits[rnd.nextInt(limits.length)];
        int targetLimit;
        do {
            targetLimit = limits[rnd.nextInt(limits.length)];
        } while (targetLimit == initialLimit);

        if (initialLimit == 0) {
            counts.addLimit++;
        } else if (targetLimit == 0) {
            counts.removeLimit++;
        } else if (targetLimit < initialLimit) {
            counts.shrinkLimit++;
        } else {
            counts.extendLimit++;
        }

        final boolean isPromote = rnd.nextBoolean();
        if (isPromote) {
            counts.promoteRounds++;
        } else {
            counts.coldBootRounds++;
        }
        final int refreshKind = rnd.nextInt(3); // 0 = IMMEDIATE kickstart, 1 = FULL, 2 = INCREMENTAL
        if (refreshKind == 0) {
            counts.immediateKickstart++;
        } else if (refreshKind == 1) {
            counts.fullRefresh++;
        } else {
            counts.incrementalRefresh++;
        }
        final boolean isImmediate = refreshKind == 0;
        final boolean includePreSql = initialLimit > 0 && rnd.nextBoolean();
        final boolean includeMatViewDef = rnd.nextBoolean();
        final boolean includePostSql = targetLimit > 0;
        if (includePreSql) {
            counts.withPreSqlBackfill++;
        }
        if (includeMatViewDef) {
            counts.withMatViewDefinition++;
        }

        final String baseName = "base_ulc_" + round;
        final String viewName = "mv_ulc_" + round;
        final String viewSql = "SELECT sym, last(price) AS price, ts FROM " + baseName + " SAMPLE BY 1h";
        final long clock = START_MICROS + 72 * HOUR_MICROS + 30 * MINUTE_MICROS;
        currentMicros = clock;

        execute("CREATE TABLE " + baseName + " (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        // Seed base rows spanning 72h up to clock bucket so both frozen and managed zones have rows.
        final StringSink insert = new StringSink();
        insert.put("INSERT INTO ").put(baseName).put(" VALUES ");
        for (int h = 0; h <= 72; h += 12) {
            if (h > 0) {
                insert.put(", ");
            }
            insert.put("('a").put(h).put("', ").put(h + 1).put(".0, '");
            MicrosFormatUtils.appendDateTimeUSec(insert, START_MICROS + h * HOUR_MICROS);
            insert.put("')");
        }
        execute(insert);
        drainWalQueue();

        final String refreshClause = isImmediate ? "REFRESH IMMEDIATE DEFERRED" : "REFRESH MANUAL DEFERRED";
        execute("CREATE MATERIALIZED VIEW " + viewName + " " + refreshClause + " AS (" + viewSql + ") PARTITION BY DAY");
        if (initialLimit > 0) {
            execute("ALTER MATERIALIZED VIEW " + viewName + " SET REFRESH LIMIT " + initialLimit + " HOURS");
        }
        drainWalQueue();
        // Release writers before opening a fresh engine on the same dbRoot for promote/cold-boot simulation.
        engine.releaseInactive();
        engine.releaseAllWriters();

        final long maxBaseTs = START_MICROS + 72 * HOUR_MICROS;
        final long preTs = includePreSql
                ? maxBaseTs - (initialLimit + 2) * HOUR_MICROS + 15 * MINUTE_MICROS
                : Long.MIN_VALUE;
        final long postTs = includePostSql
                ? maxBaseTs - (targetLimit + 1) * HOUR_MICROS + 20 * MINUTE_MICROS
                : Long.MIN_VALUE;
        final long expectedPreFrontier = includePreSql
                ? (preTs / HOUR_MICROS) * HOUR_MICROS + (initialLimit + 1) * HOUR_MICROS
                : Long.MIN_VALUE;
        final long expectedPostFrontier = includePostSql
                ? (postTs / HOUR_MICROS) * HOUR_MICROS + (targetLimit + 1) * HOUR_MICROS
                : Long.MIN_VALUE;
        final long expectedBackfillFrontier = Math.max(expectedPreFrontier, expectedPostFrontier);

        final AtomicReference<ForwardingMatViewStateStore> fwdRef = new AtomicReference<>();
        try (
                CairoEngine node = new CairoEngine(configuration) {
                    @Override
                    protected MatViewStateStore createMatViewStateStore() {
                        final ForwardingMatViewStateStore fwd = new ForwardingMatViewStateStore(super.createMatViewStateStore());
                        fwdRef.set(fwd);
                        return fwd;
                    }
                };
                SqlExecutionContext nodeCtx = TestUtils.createSqlExecutionCtx(node)
        ) {
            node.load();
            node.buildViewGraphs();
            final TableToken token = node.verifyTableName(viewName);

            // Switch to replica mode so WAL transactions remain unapplied.
            Misc.free(fwdRef.get().swapDelegate(NoOpMatViewStateStore.INSTANCE));
            try (WalWriter writer = node.getWalWriter(token)) {
                if (includePreSql) {
                    final TableWriter.Row row = writer.newRow(preTs);
                    row.putSym(0, "pre_b");
                    row.putDouble(1, 99.0);
                    row.append();
                    writer.commit();
                }
                node.execute("ALTER MATERIALIZED VIEW " + viewName + " SET REFRESH LIMIT " + targetLimit + " HOURS", nodeCtx);
                if (includeMatViewDef) {
                    writer.appendMatViewDefinition(baseName, viewSql, false, MatViewState.BASE_TABLE_ID_UNKNOWN, 0);
                }
                if (includePostSql) {
                    final TableWriter.Row row = writer.newRow(postTs);
                    row.putSym(0, "post_b");
                    row.putDouble(1, 99.0);
                    row.append();
                    writer.commit();
                }
            }

            if (isPromote) {
                final MatViewStateStoreImpl target = new MatViewStateStoreImpl(node);
                node.hydrateMatViewStateStore(target);
                Misc.free(fwdRef.get().swapDelegate(target));
                verifyUnappliedLimitChangeOnNode(
                        node, nodeCtx, token, baseName, viewName,
                        true, initialLimit, targetLimit, refreshKind,
                        includePreSql, preTs, expectedPreFrontier,
                        includeMatViewDef, includePostSql, postTs, expectedBackfillFrontier,
                        maxBaseTs, clock
                );
            }
        }
        if (!isPromote) {
            try (
                    CairoEngine restarted = new CairoEngine(configuration);
                    SqlExecutionContext restartedCtx = TestUtils.createSqlExecutionCtx(restarted)
            ) {
                restarted.load();
                restarted.buildViewGraphs();
                final TableToken restartedToken = restarted.verifyTableName(viewName);
                verifyUnappliedLimitChangeOnNode(
                        restarted, restartedCtx, restartedToken, baseName, viewName,
                        false, initialLimit, targetLimit, refreshKind,
                        includePreSql, preTs, expectedPreFrontier,
                        includeMatViewDef, includePostSql, postTs, expectedBackfillFrontier,
                        maxBaseTs, clock
                );
            }
        }
        engine.execute("DROP MATERIALIZED VIEW " + viewName, sqlExecutionContext);
        engine.execute("DROP TABLE " + baseName, sqlExecutionContext);
        drainWalQueue();
    }

    private void verifyUnappliedLimitChangeOnNode(
            CairoEngine node,
            SqlExecutionContext ctx,
            TableToken viewToken,
            String baseName,
            String viewName,
            boolean isPromote,
            int initialLimit,
            int targetLimit,
            int refreshKind,
            boolean includePreSql,
            long preTs,
            long expectedPreFrontier,
            boolean includeMatViewDef,
            boolean includePostSql,
            long postTs,
            long expectedBackfillFrontier,
            long maxBaseTs,
            long clock
    ) throws Exception {
        final MatViewState state = node.getMatViewStateStore().getViewState(viewToken);
        Assert.assertNotNull(state);
        // Post-SQL backfill must never inflate acceptedBackfillFrontier under stale initialLimit.
        Assert.assertTrue(
                "acceptedBackfillFrontier exceeded pre-SQL expectation",
                state.getAcceptedBackfillFrontier() <= expectedPreFrontier
        );
        if (!isPromote && includeMatViewDef && !includePostSql) {
            Assert.assertTrue("pendingDefinitionSeqTxn must be set", state.getPendingDefinitionSeqTxn() > 0);
        } else {
            Assert.assertTrue("pendingRefreshWalSeqTxn must be set", state.getPendingRefreshWalSeqTxn() > 0);
        }

        // Trigger the selected refresh BEFORE WAL drains. When a MAT_VIEW_DEFINITION is pending on cold boot,
        // SQL REFRESH blocks in MatViewAlter.awaitPendingDefinition waiting for WAL apply, so enqueue directly
        // to exercise MatViewRefreshJob's pre-lock deferral while no background ApplyWal2TableJob thread runs.
        if (refreshKind == 1) {
            if (state.isDefinitionPending()) {
                node.getMatViewStateStore().enqueueFullRefresh(viewToken);
            } else {
                node.execute("REFRESH MATERIALIZED VIEW " + viewName + " FULL", ctx);
            }
        } else if (refreshKind == 2) {
            if (state.isDefinitionPending()) {
                node.getMatViewStateStore().enqueueIncrementalRefresh(viewToken);
            } else {
                node.execute("REFRESH MATERIALIZED VIEW " + viewName + " INCREMENTAL", ctx);
            }
        }
        // First refresh pass defers on pendingRefreshWalSeqTxn; WAL apply wakes and reconciles; second pass refreshes.
        drainMatViewQueue(node);
        drainWalQueue(node);
        drainMatViewQueue(node);
        drainWalQueue(node);

        Assert.assertEquals(-1, state.getPendingRefreshWalSeqTxn());
        Assert.assertEquals(targetLimit, state.getViewDefinition().getRefreshLimitHoursOrMonths());
        Assert.assertEquals(expectedBackfillFrontier, state.getBackfillFrontier());

        // Check accepted backfills survived (except pre-SQL when limit was removed or extended over preTs).
        final Map<String, Long> mustSurvive = new HashMap<>();
        final Set<String> mayBeOverwritten = new HashSet<>();
        if (includePostSql) {
            mustSurvive.put("post_b", postTs);
        }
        if (includePreSql) {
            if (targetLimit == 0 || targetLimit > initialLimit) {
                mayBeOverwritten.add("pre_b");
            } else {
                mustSurvive.put("pre_b", preTs);
            }
        }
        assertBackfillRowsForView(viewName, mustSurvive, mayBeOverwritten, node, ctx);

        // Independent oracle: managed-zone buckets match base SQL via TestUtils.assertSqlCursors.
        final long managedLo;
        if (targetLimit == 0) {
            managedLo = START_MICROS;
        } else {
            final long anchorTs = Math.min(maxBaseTs, clock);
            final long effectiveAnchor = Math.max(anchorTs, Math.max(state.getBackfillFrontier(), state.getAcceptedBackfillFrontier()));
            managedLo = ((effectiveAnchor - targetLimit * HOUR_MICROS) / HOUR_MICROS) * HOUR_MICROS;
        }
        final StringSink loStr = new StringSink();
        MicrosFormatUtils.appendDateTimeUSec(loStr, managedLo);
        final String expectedSql = "SELECT sym, last(price) AS price, ts FROM " + baseName
                + " WHERE ts >= '" + loStr + "' SAMPLE BY 1h ORDER BY ts, sym";
        final String actualSql = "SELECT sym, price, ts FROM " + viewName
                + " WHERE ts >= '" + loStr + "' ORDER BY ts, sym";
        TestUtils.assertSqlCursors(node, ctx, expectedSql, actualSql, LOG);
    }

    private void assertBackfillRowsForView(
            String viewName,
            Map<String, Long> mustSurvive,
            Set<String> mayBeOverwritten,
            CairoEngine targetEngine,
            SqlExecutionContext context
    ) throws Exception {
        final Map<String, Long> seen = new HashMap<>();
        try (RecordCursorFactory factory = targetEngine.select("SELECT sym, ts FROM " + viewName + " WHERE price = 99.0", context)) {
            try (RecordCursor cursor = factory.getCursor(context)) {
                while (cursor.hasNext()) {
                    final String sym = cursor.getRecord().getSymA(0).toString();
                    final long ts = cursor.getRecord().getTimestamp(1);
                    Assert.assertNull("duplicate backfill row for " + sym, seen.put(sym, ts));
                }
            }
        }
        for (Map.Entry<String, Long> entry : mustSurvive.entrySet()) {
            Assert.assertEquals("missing backfill row " + entry.getKey(), entry.getValue(), seen.get(entry.getKey()));
        }
        for (String sym : seen.keySet()) {
            Assert.assertTrue("unexpected backfill row " + sym, mustSurvive.containsKey(sym) || mayBeOverwritten.contains(sym));
        }
    }

    private static class UnappliedLimitChangeShapeCounts {
        int addLimit;
        int coldBootRounds;
        int extendLimit;
        int fullRefresh;
        int immediateKickstart;
        int incrementalRefresh;
        int promoteRounds;
        int removeLimit;
        int shrinkLimit;
        int withMatViewDefinition;
        int withPreSqlBackfill;

        @Override
        public String toString() {
            return "[addLimit=" + addLimit
                    + ", shrinkLimit=" + shrinkLimit
                    + ", extendLimit=" + extendLimit
                    + ", removeLimit=" + removeLimit
                    + ", promoteRounds=" + promoteRounds
                    + ", coldBootRounds=" + coldBootRounds
                    + ", withPreSqlBackfill=" + withPreSqlBackfill
                    + ", withMatViewDefinition=" + withMatViewDefinition
                    + ", immediateKickstart=" + immediateKickstart
                    + ", fullRefresh=" + fullRefresh
                    + ", incrementalRefresh=" + incrementalRefresh
                    + ']';
        }
    }

    private static class ShapeCounts {
        int accepted;
        int acceptedDuringRun;
        int refused;
        int refusedDuringRun;
        int restartWithUnappliedBackfill;
        int retreatThenRefreshBeforeApply;
        int shrinkDuringRun;

        @Override
        public String toString() {
            return "[accepted=" + accepted
                    + ", refused=" + refused
                    + ", acceptedDuringRun=" + acceptedDuringRun
                    + ", refusedDuringRun=" + refusedDuringRun
                    + ", retreatThenRefreshBeforeApply=" + retreatThenRefreshBeforeApply
                    + ", shrinkDuringRun=" + shrinkDuringRun
                    + ", restartWithUnappliedBackfill=" + restartWithUnappliedBackfill
                    + ']';
        }
    }
}
