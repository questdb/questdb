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
import io.questdb.cairo.mv.MatViewRefreshJob;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.wal.ApplyWal2TableJob;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.mp.Job;
import io.questdb.std.Numbers;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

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
 */
public class MatViewBackfillProtectionFuzzTest extends AbstractCairoTest {
    private static final long HOUR_MICROS = 3_600_000_000L;
    private static final int[] LIMIT_HOURS = {1, 2, 3, 6};
    private static final Log LOG = LogFactory.getLog(MatViewBackfillProtectionFuzzTest.class);
    private static final String MANAGED_ZONE_REFUSAL = "backfill row falls in or past the managed zone of materialized view [view=price_1h";
    private static final long MINUTE_MICROS = 60_000_000L;
    private static final String ROUNDS_PROPERTY = "questdb.fuzz.matview.backfill.rounds";
    private static final long START_MICROS = parseFloorPartialTimestamp("2024-09-12T00:00:00.000000Z");
    private static final int STEPS_PER_ROUND = 30;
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
        final int rounds = Integer.getInteger(ROUNDS_PROPERTY, 3);
        final ShapeCounts counts = new ShapeCounts();
        assertMemoryLeak(() -> {
            for (int round = 0; round < rounds; round++) {
                LOG.info().$("fuzz: backfill protection round ").$(round).$();
                runRound(rnd, counts, false);
            }
        });
        LOG.info().$("fuzz: backfill protection shapes ").$(counts.toString()).$();
    }

    @Test
    public void testBackfillSurvivesRestartFuzz() throws Exception {
        // Rounds that end with a restart while the view's WAL holds accepted backfills, which each round makes sure of,
        // and the last FULL before the view's WAL applies them.
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final int rounds = Integer.getInteger(ROUNDS_PROPERTY, 3);
        final ShapeCounts counts = new ShapeCounts();
        assertMemoryLeak(() -> {
            for (int round = 0; round < rounds; round++) {
                LOG.info().$("fuzz: backfill protection restart round ").$(round).$();
                runRound(rnd, counts, true);
            }
        });
        LOG.info().$("fuzz: backfill protection shapes ").$(counts.toString()).$();
        Assert.assertEquals(counts.toString(), rounds, counts.restartWithUnappliedBackfill);
    }

    @Test
    public void testFuzzReachesEveryShape() throws Exception {
        // Pins that the generator reaches each shape the protocol guards, over a fixed seed: a refresh after the anchor
        // moved back below an accepted, unapplied backfill's; backfills accepted and refused while a refresh runs; a
        // limit shrink while a refresh runs. testBackfillSurvivesRestartFuzz pins the restart with an unapplied
        // accepted backfill on every run.
        final ShapeCounts counts = new ShapeCounts();
        final Rnd rnd = new Rnd(4242, 42);
        assertMemoryLeak(() -> {
            for (int round = 0; round < 8; round++) {
                runRound(rnd, counts, false);
            }
        });
        LOG.info().$("fuzz: backfill protection shapes ").$(counts.toString()).$();
        // the seed gives 3, 15, 13 and 5; the floors are half of each
        Assert.assertTrue(counts.toString(), counts.retreatThenRefreshBeforeApply >= 1);
        Assert.assertTrue(counts.toString(), counts.acceptedDuringRun >= 7);
        Assert.assertTrue(counts.toString(), counts.refusedDuringRun >= 6);
        Assert.assertTrue(counts.toString(), counts.shrinkDuringRun >= 2);
    }

    private static long anchor(long baseMax, long clock) {
        return baseMax == Long.MIN_VALUE ? clock : Math.min(baseMax, clock);
    }

    private static void applyBaseWal(CairoEngine engine) {
        try (ApplyWal2TableJob job = new ApplyWal2TableJob(engine, 0)) {
            job.applyWalDirect(engine.verifyTableName("base_price"), Job.RUNNING_STATUS);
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

    private static String floorKey(long floor, int limitHours) {
        return ts(floor) + " under " + limitHours + "h";
    }

    private static long hourFloor(long ts) {
        return ts - ts % HOUR_MICROS;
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
        // every accepted backfill once at its timestamp, no refused one
        final Map<String, Integer> counts = new HashMap<>();
        try (
                RecordCursorFactory factory = engine.select("SELECT sym, ts FROM price_1h WHERE sym != 'a'", context);
                RecordCursor cursor = factory.getCursor(context)
        ) {
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                final String sym = record.getSymA(0).toString();
                final Long acceptedTs = r.accepted.get(sym);
                Assert.assertNotNull("a refused or unknown backfill is in the view: " + sym + " at " + ts(record.getTimestamp(1)), acceptedTs);
                Assert.assertEquals("backfill " + sym, (long) acceptedTs, record.getTimestamp(1));
                counts.merge(sym, 1, Integer::sum);
            }
        }
        for (Map.Entry<String, Long> e : r.accepted.entrySet()) {
            final int count = counts.getOrDefault(e.getKey(), 0);
            if (r.mayBeOverwritten.contains(e.getKey())) {
                Assert.assertTrue("backfill " + e.getKey() + " twice", count <= 1);
            } else {
                Assert.assertEquals("accepted backfill lost or duplicated: " + e.getKey() + " at " + ts(e.getValue()), 1, count);
            }
        }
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
        final long backfillMaxTs = readTimestamp(engine, sqlExecutionContext, "SELECT backfill_max_ts FROM materialized_views() WHERE view_name = 'price_1h'");
        Assert.assertNotEquals(Numbers.LONG_NULL, backfillMaxTs);
        final long ts = backfillMaxTs + (rnd.nextInt(7) - 3) * HOUR_MICROS - (1 + rnd.nextInt(59)) * MINUTE_MICROS;
        if (ts < 0) {
            return;
        }
        final String sym = "b" + r.nextSym++;
        final long anchorAtCheck = anchor(readTimestamp(engine, sqlExecutionContext, "SELECT max(ts) FROM base_price"), r.clock);
        try {
            execute("INSERT INTO price_1h VALUES ('" + sym + "', 99.0, '" + ts(ts) + "')");
            r.accepted.put(sym, ts);
            r.acceptedBackfillFrontiers.put(sym, bucketEnd(ts) + r.limitHours * HOUR_MICROS);
            r.unappliedAnchors.put(sym, anchorAtCheck);
            if (isDuringRun) {
                counts.acceptedDuringRun++;
            }
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), MANAGED_ZONE_REFUSAL);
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
        execute("INSERT INTO price_1h VALUES ('" + sym + "', 99.0, '" + ts(ts) + "')");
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

    private void runRound(Rnd rnd, ShapeCounts counts, boolean isRestartRound) throws Exception {
        final Round r = new Round();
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

    private static class Round {
        final Map<String, Long> accepted = new HashMap<>();
        // the accepted-backfill frontier each accepted backfill records at its check: its bucket end plus the limit
        final Map<String, Long> acceptedBackfillFrontiers = new HashMap<>();
        // the committed floors and their limits that the view's state held, the initial none included
        final Set<String> committedFloors = new HashSet<>();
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
        int nextPrice = 1;
        int nextSym;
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
