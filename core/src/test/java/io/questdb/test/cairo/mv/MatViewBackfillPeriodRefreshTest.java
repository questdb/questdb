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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.mv.MatViewBackfillValidator;
import io.questdb.cairo.mv.MatViewRefreshJob;
import io.questdb.cairo.mv.MatViewRefreshSqlExecutionContext;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.mv.MatViewTimerJob;
import io.questdb.cairo.pool.PoolListener;
import io.questdb.cairo.sql.InsertOperation;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolConfiguration;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.FiberRuntimeState;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.TestTimestampType;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * A user backfill into a materialized view with a {@code PERIOD} must survive the period timer's refresh, which
 * computes each complete period whole from {@code lastPeriodHi}, whatever the {@code REFRESH LIMIT}:
 * <ul>
 * <li>The backfill check caps a period view's frozen zone at the bucket floor of the earlier of lastPeriodHi and the
 * start of the incomplete period: rows in a period that no refresh computed are refused until one computes it. The
 * cap binds for a period refresh that lags behind the clock, for a MANUAL period view, and for a view whose limit is
 * shorter than its period, which the DDL refuses now but an older version, or two statements that run before the first
 * applies, can set up.</li>
 * <li>The period refresh starts above the bucket end of every accepted backfill, applied or not, and publishes its
 * floor before it reads the accepted ones. That keeps the rows where it starts lower: after {@code ALTER ... SET
 * REFRESH ... PERIOD} it starts at the base table's first row. It folds bucket ends, positions, not the frontier
 * anchors, which convert back to a position only under the limit that recorded them.</li>
 * </ul>
 * D = 2024-09-10. Expected values come from the definitions, worked out by hand: own floor =
 * {@code floor_1h(min(max(base_ts), now) - LIMIT)}, cap = {@code floor_1h(min(lastPeriodHi, start of the period that
 * holds now - DELAY))}, bucket end = {@code floor_1h(ts) + 1h}. A computed period is compared with the base's own
 * {@code SAMPLE BY} over it. Backfill rows carry the price 99.0.
 */
@RunWith(Parameterized.class)
public class MatViewBackfillPeriodRefreshTest extends AbstractCairoTest {
    // the view after ALTER ... SET REFRESH IMMEDIATE PERIOD and the first period refresh, see
    // testAlterToPeriodKeepsFrozenBackfill
    private static final String ROWS_AFTER_ALTER_TO_PERIOD = """
            sym\tprice\tts
            c\t99.0\t2024-09-08T05:00:00.000000Z
            a\t1.0\t2024-09-08T12:00:00.000000Z
            a\t2.0\t2024-09-09T03:00:00.000000Z
            b\t99.0\t2024-09-09T05:00:00.000000Z
            a\t3.0\t2024-09-10T07:00:00.000000Z
            """;
    private static final String VIEW_SQL = "SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h";
    private final TestTimestampType timestampType;
    private MatViewTimerJob timerJob;

    public MatViewBackfillPeriodRefreshTest(TestTimestampType timestampType) {
        this.timestampType = timestampType;
    }

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> params() {
        return Arrays.asList(new Object[][]{
                {TestTimestampType.MICRO}, {TestTimestampType.NANO}
        });
    }

    @Test
    public void testAlterToPeriodAfterRestartKeepsBackfill() throws Exception {
        // As testAlterToPeriodKeepsFrozenBackfill, with a restart between the backfill's apply and the ALTER: the
        // state file holds the applied bucket end, and the period refresh on the restarted engine folds it.
        assertMemoryLeak(() -> {
            createNonPeriodViewWithAppliedBackfill();
            restartEngine((restarted, context) -> {
                final MatViewState state = restarted.getMatViewStateStore().getViewState(restarted.verifyTableName("price_1h"));
                Assert.assertNotNull(state);
                Assert.assertEquals(ts("2024-09-09T06:00:00"), state.getBackfillBucketEnd());
                Assert.assertEquals(ts("2024-09-10T06:00:00"), state.getBackfillFrontier());
                Assert.assertEquals(Long.MIN_VALUE, state.getAcceptedBackfillBucketEnd());
                // the incremental refresh that the restart queues runs under the non-period definition, so that the
                // period refresh, not an incremental one, sets lastPeriodHi after the ALTER
                drainWalAndMatViewQueues(restarted);
                restarted.execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH IMMEDIATE PERIOD (LENGTH 1d)", context);
                drainWalQueue(restarted);
                Assert.assertEquals(Numbers.LONG_NULL, state.getLastPeriodHi());
                drainMatViewTimerQueue(new MatViewTimerJob(restarted));
                final LongList publishedFloors = new LongList();
                try (MatViewRefreshJob job = createMatViewRefreshJob(restarted)) {
                    job.setOnRunningRefreshFloorPublishedForTesting(() -> publishedFloors.add(state.getRunningRefreshFrozenBoundaryFloor()));
                    drainMatViewQueue(job);
                }
                drainWalQueue(restarted);
                Assert.assertEquals(1, publishedFloors.size());
                Assert.assertEquals(ts("2024-09-09T06:00:00"), publishedFloors.getQuick(0));
                Assert.assertEquals(ts("2024-09-10T00:00:00"), state.getLastPeriodHi());
                assertQuery("price_1h ORDER BY ts, sym").withEngine(restarted).withContext(context).timestamp("ts").noLeakCheck().expectSize().returns(replaceTs(ROWS_AFTER_ALTER_TO_PERIOD));
            });
        });
    }

    @Test
    public void testAlterToPeriodKeepsFrozenBackfill() throws Exception {
        // A non-period view with LIMIT 24h holds an applied backfill b at D-1 05:00 in its frozen zone. ALTER ...
        // SET REFRESH IMMEDIATE PERIOD (LENGTH 1d) leaves lastPeriodHi unset, so the period refresh for the period
        // that ends at D 00:00 starts at the base's first row, D-2 12:00. It folds b's bucket end D-1 06:00, publishes
        // it as its floor and replaces [D-1 06:00, D 00:00) only. The base row at D-1 04:00, which arrived after the
        // limit froze its bucket, stays out of the view: the fold keeps the frozen zone below an accepted backfill.
        // Before the change the period refresh replaced [D-2 12:00, D 00:00) and deleted b.
        assertMemoryLeak(() -> {
            createNonPeriodViewWithAppliedBackfill();
            final MatViewState state = viewState();
            Assert.assertEquals(ts("2024-09-09T06:00:00"), state.getBackfillBucketEnd());
            Assert.assertEquals(ts("2024-09-09T06:00:00"), state.getAcceptedBackfillBucketEnd());
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH IMMEDIATE PERIOD (LENGTH 1d)");
            drainWalQueue();
            Assert.assertEquals(Numbers.LONG_NULL, state.getLastPeriodHi());
            final LongList publishedFloors = new LongList();
            runPeriodRefresh(job -> job.setOnRunningRefreshFloorPublishedForTesting(() -> publishedFloors.add(state.getRunningRefreshFrozenBoundaryFloor())));
            Assert.assertEquals(1, publishedFloors.size());
            Assert.assertEquals(ts("2024-09-09T06:00:00"), publishedFloors.getQuick(0));
            Assert.assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
            Assert.assertEquals(ts("2024-09-10T00:00:00"), state.getLastPeriodHi());
            assertViewRows(ROWS_AFTER_ALTER_TO_PERIOD);
            assertPeriodMatchesBase("2024-09-09T06:00:00", "2024-09-10T00:00:00");

            // A user REFRESH ... RANGE ignores REFRESH LIMIT, as documented, and so the fold too: it replaces
            // [D-1 00:00, D 00:00) and publishes no floor.
            final AtomicInteger publications = new AtomicInteger();
            execute("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-09-09' TO '2024-09-09T23:59:59'");
            try (MatViewRefreshJob job = createMatViewRefreshJob()) {
                job.setOnRunningRefreshFloorPublishedForTesting(publications::incrementAndGet);
                drainMatViewQueue(job);
            }
            drainWalQueue();
            Assert.assertEquals(0, publications.get());
            assertViewRows("""
                    sym\tprice\tts
                    c\t99.0\t2024-09-08T05:00:00.000000Z
                    a\t1.0\t2024-09-08T12:00:00.000000Z
                    a\t2.0\t2024-09-09T03:00:00.000000Z
                    a\t6.0\t2024-09-09T04:00:00.000000Z
                    a\t3.0\t2024-09-10T07:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testAlterToPeriodKeepsUnappliedBackfill() throws Exception {
        // As testAlterToPeriodKeepsFrozenBackfill, with the ALTER applied first and b accepted after it, under the cap
        // S(D 09:00) = D 00:00 (lastPeriodHi unset) and the own floor D-1 07:00. The view's WAL holds b unapplied
        // while the period refresh runs: it folds the accepted bucket end D-1 06:00 after it publishes the floor of
        // the base's first row, D-2 12:00, and replaces nothing below b once b applies.
        assertMemoryLeak(() -> {
            createLimitedNonPeriodView();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH IMMEDIATE PERIOD (LENGTH 1d)");
            drainWalQueue();
            assertBackfillMaxTs("2024-09-09T07:00:00.000000Z");
            insertBackfill("b", "2024-09-09T05:00:00");
            final MatViewState state = viewState();
            Assert.assertEquals(ts("2024-09-09T06:00:00"), state.getAcceptedBackfillBucketEnd());
            Assert.assertEquals(Long.MIN_VALUE, state.getBackfillBucketEnd());
            final LongList publishedFloors = new LongList();
            drainMatViewTimerQueue(timerJob);
            try (MatViewRefreshJob job = createMatViewRefreshJob()) {
                job.setOnRunningRefreshFloorPublishedForTesting(() -> publishedFloors.add(state.getRunningRefreshFrozenBoundaryFloor()));
                drainMatViewQueue(job);
            }
            Assert.assertEquals(1, publishedFloors.size());
            Assert.assertEquals(ts("2024-09-08T12:00:00"), publishedFloors.getQuick(0));
            drainWalQueue();
            Assert.assertEquals(ts("2024-09-09T06:00:00"), state.getBackfillBucketEnd());
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-08T12:00:00.000000Z
                    a\t2.0\t2024-09-09T03:00:00.000000Z
                    b\t99.0\t2024-09-09T05:00:00.000000Z
                    a\t3.0\t2024-09-10T07:00:00.000000Z
                    """);
            assertPeriodMatchesBase("2024-09-09T06:00:00", "2024-09-10T00:00:00");
        });
    }

    @Test
    public void testAppliedBackfillAbovePeriodLeavesPeriodUncomputed() throws Exception {
        // A non-period view with LIMIT 1h accepts b at D 07:20 at D 09:00 (own floor min(D 09:59, D 09:00) - 1h =
        // D 08:00). The limit goes, then two statements that run before the first applies turn the view into IMMEDIATE
        // PERIOD (LENGTH 1d) with LIMIT 1h, with lastPeriodHi unset. The first period refresh, for the period that ends
        // at D 00:00, starts above b's bucket end D 08:00, past the period: it publishes no floor and replaces nothing,
        // so the base row at D-1 04:00, which arrived under the limit, stays out of the view, and the refresh records the
        // period as refreshed. The period lies in the frozen zone that b pins.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-08T12:00'), ('a', 2.0, '2024-09-09T03:00'), ('a', 3.0, '2024-09-10T09:59')");
            setClock("2024-09-10T08:00:00");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH IMMEDIATE AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalQueue();
            setClock("2024-09-10T09:00:00");
            execute("INSERT INTO base_price VALUES ('a', 6.0, '2024-09-09T04:00')");
            drainWalAndMatViewQueues();
            insertBackfill("b", "2024-09-10T07:20:00");
            drainWalQueue();
            final MatViewState state = viewState();
            Assert.assertEquals(ts("2024-09-10T08:00:00"), state.getBackfillBucketEnd());
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 0 HOURS");
            drainWalQueue();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH IMMEDIATE PERIOD (LENGTH 1d)");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalQueue();
            Assert.assertEquals(1, state.getViewDefinition().getRefreshLimitHoursOrMonths());
            Assert.assertEquals(Numbers.LONG_NULL, state.getLastPeriodHi());
            timerJob = new MatViewTimerJob(engine);
            final AtomicInteger publications = new AtomicInteger();
            runPeriodRefresh(job -> job.setOnRunningRefreshFloorPublishedForTesting(publications::incrementAndGet));
            Assert.assertEquals(0, publications.get());
            Assert.assertEquals(ts("2024-09-10T00:00:00"), state.getLastPeriodHi());
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-08T12:00:00.000000Z
                    a\t2.0\t2024-09-09T03:00:00.000000Z
                    b\t99.0\t2024-09-10T07:20:00.000000Z
                    a\t3.0\t2024-09-10T09:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testBackfillIntoUncomputedPeriodRefused() throws Exception {
        // IMMEDIATE PERIOD (LENGTH 1d) with LIMIT 1h, the shorter limit that the DDL refuses now. At D 10:00 the own
        // floor is D 08:00, and the cap is D 00:00: lastPeriodHi and the start of the incomplete period. Rows of day
        // D are refused until the period refresh at D+1 00:00 computes it; then the own floor D 08:00 binds. Before
        // the change the check accepted D 05:00 at D 10:00 and the period refresh deleted it.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-09T12:00'), ('a', 2.0, '2024-09-10T03:00'), ('a', 3.0, '2024-09-10T09:59')");
            createPeriodView("IMMEDIATE PERIOD (LENGTH 1d)");
            setLimitPastTheRule("1 HOUR", "IMMEDIATE PERIOD (LENGTH 1d)");
            setClock("2024-09-10T10:00:00");
            tick();
            final MatViewState state = viewState();
            Assert.assertEquals(ts("2024-09-10T00:00:00"), state.getLastPeriodHi());
            assertBackfillMaxTs("2024-09-10T00:00:00.000000Z");
            assertBackfillRefused("b", "2024-09-10T05:00:00", "2024-09-10T05:00:00", "2024-09-10T06:00:00", "2024-09-10T00:00:00");
            // one bucket above the cap
            assertBackfillRefused("e", "2024-09-10T00:20:00", "2024-09-10T00:00:00", "2024-09-10T01:00:00", "2024-09-10T00:00:00");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final InsertOperation insert = compileBackfillInsert(compiler);
                assertRefused(
                        managedZoneMessage("2024-09-10T05:00:00", "2024-09-10T05:00:00", "2024-09-10T06:00:00", "2024-09-10T00:00:00"),
                        () -> executeBackfillInsert(insert, "f", "2024-09-10T05:00:00")
                );
                // the bucket that ends at the cap
                insertBackfill("d", "2024-09-09T23:20:00");
                insertBackfill("c", "2024-09-09T05:00:00");
                drainWalQueue();
                Assert.assertEquals(ts("2024-09-10T00:00:00"), state.getAcceptedBackfillBucketEnd());
                Assert.assertEquals(ts("2024-09-10T00:00:00"), state.getBackfillBucketEnd());

                setClock("2024-09-11T00:00:00");
                tick();
                Assert.assertEquals(ts("2024-09-11T00:00:00"), state.getLastPeriodHi());
                assertViewRows("""
                        sym\tprice\tts
                        c\t99.0\t2024-09-09T05:00:00.000000Z
                        a\t1.0\t2024-09-09T12:00:00.000000Z
                        d\t99.0\t2024-09-09T23:20:00.000000Z
                        a\t2.0\t2024-09-10T03:00:00.000000Z
                        a\t3.0\t2024-09-10T09:00:00.000000Z
                        """);
                assertPeriodMatchesBase("2024-09-10T00:00:00", "2024-09-11T00:00:00");
                // own floor min(D 09:59, D+1 00:00) - 1h = D 08:59 -> D 08:00, below the cap D+1 00:00
                assertBackfillMaxTs("2024-09-10T08:00:00.000000Z");
                // the compiled INSERT takes the row now
                executeBackfillInsert(insert, "f", "2024-09-10T05:00:00");
            }
            insertBackfill("b", "2024-09-10T05:00:00");
            execute("INSERT INTO base_price VALUES ('a', 4.0, '2024-09-11T01:00')");
            drainWalAndMatViewQueues();
            setClock("2024-09-12T00:00:00");
            tick();
            assertViewRows("""
                    sym\tprice\tts
                    c\t99.0\t2024-09-09T05:00:00.000000Z
                    a\t1.0\t2024-09-09T12:00:00.000000Z
                    d\t99.0\t2024-09-09T23:20:00.000000Z
                    a\t2.0\t2024-09-10T03:00:00.000000Z
                    b\t99.0\t2024-09-10T05:00:00.000000Z
                    f\t99.0\t2024-09-10T05:00:00.000000Z
                    a\t3.0\t2024-09-10T09:00:00.000000Z
                    a\t4.0\t2024-09-11T01:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testBootSeedsAcceptedBucketEnd() throws Exception {
        // A restart loses the bucket ends that the check recorded in memory; the boot load seeds the one of b, which the
        // view's WAL holds unapplied, next to the frontier anchor: D-1 06:00, anchor D-1 06:00 + 24h = D 06:00.
        assertMemoryLeak(() -> {
            createLimitedNonPeriodView();
            insertBackfill("b", "2024-09-09T05:00:00");
            restartEngine((restarted, context) -> {
                final MatViewState state = restarted.getMatViewStateStore().getViewState(restarted.verifyTableName("price_1h"));
                Assert.assertNotNull(state);
                Assert.assertEquals(ts("2024-09-09T06:00:00"), state.getAcceptedBackfillBucketEnd());
                Assert.assertEquals(ts("2024-09-10T06:00:00"), state.getAcceptedBackfillFrontier());
                Assert.assertEquals(Long.MIN_VALUE, state.getBackfillBucketEnd());
            });
        });
    }

    @Test
    public void testBucketEndPersistedWhenFrontierHolds() throws Exception {
        // A non-period MANUAL view with LIMIT 48h: at D 10:00 q1 at D-2 08:20 applies with the frontier anchor
        // D-2 09:00 + 48h = D 09:00. The limit shrinks to 1h, and q2 at D-1 05:00 applies with the anchor
        // D-1 06:00 + 1h = D-1 07:00, below the frontier, which stays, while its bucket end D-1 06:00 is the highest:
        // the apply persists it, and a restart loads it.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-07T12:00'), ('a', 3.0, '2024-09-10T09:59')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");
            drainWalQueue();
            setClock("2024-09-10T10:00:00");
            insertBackfill("q1", "2024-09-08T08:20:00");
            drainWalQueue();
            final MatViewState state = viewState();
            Assert.assertEquals(ts("2024-09-10T09:00:00"), state.getBackfillFrontier());
            Assert.assertEquals(ts("2024-09-08T09:00:00"), state.getBackfillBucketEnd());
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalQueue();
            insertBackfill("q2", "2024-09-09T05:00:00");
            drainWalQueue();
            Assert.assertEquals(ts("2024-09-10T09:00:00"), state.getBackfillFrontier());
            Assert.assertEquals(ts("2024-09-09T06:00:00"), state.getBackfillBucketEnd());
            Assert.assertEquals(ts("2024-09-09T06:00:00"), state.getPersistedBackfillBucketEnd());
            restartEngine((restarted, context) -> {
                final MatViewState restartedState = restarted.getMatViewStateStore().getViewState(restarted.verifyTableName("price_1h"));
                Assert.assertNotNull(restartedState);
                Assert.assertEquals(ts("2024-09-10T09:00:00"), restartedState.getBackfillFrontier());
                Assert.assertEquals(ts("2024-09-09T06:00:00"), restartedState.getBackfillBucketEnd());
            });
        });
    }

    @Test
    public void testCapStaysAtLastPeriodHiWhilePeriodRefreshLags() throws Exception {
        // IMMEDIATE PERIOD (LENGTH 1d) with LIMIT 24h, which covers the period. The timer fires at D+1 10:00, ten
        // hours late, and queues the period refresh; a base row at D+1 09:59 applies before it runs. The own floor
        // min(D+1 09:59, D+1 10:00) - 24h = D 09:00 lies in day D, which no refresh computed yet: the cap, lastPeriodHi
        // D 00:00, refuses D 05:00 until the period refresh computes day D. Before the change the check accepted it
        // and the period refresh deleted it.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-09T12:00'), ('a', 2.0, '2024-09-10T03:00')");
            createPeriodView("IMMEDIATE PERIOD (LENGTH 1d)");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 24 HOURS");
            drainWalQueue();
            setClock("2024-09-11T10:00:00");
            drainMatViewTimerQueue(timerJob);
            execute("INSERT INTO base_price VALUES ('a', 3.0, '2024-09-11T09:59')");
            drainWalQueue();
            final MatViewState state = viewState();
            Assert.assertEquals(ts("2024-09-10T00:00:00"), state.getLastPeriodHi());
            assertBackfillMaxTs("2024-09-10T00:00:00.000000Z");
            assertBackfillRefused("b", "2024-09-10T05:00:00", "2024-09-10T05:00:00", "2024-09-10T06:00:00", "2024-09-10T00:00:00");
            insertBackfill("c", "2024-09-09T05:00:00");
            // the period refresh, queued first, computes day D whole; the base commit's incremental refresh then
            // replaces [D 09:00, D+1 00:00) under the limit
            drainWalAndMatViewQueues();
            Assert.assertEquals(ts("2024-09-11T00:00:00"), state.getLastPeriodHi());
            assertPeriodMatchesBase("2024-09-10T00:00:00", "2024-09-11T00:00:00");
            assertBackfillMaxTs("2024-09-10T09:00:00.000000Z");
            insertBackfill("b", "2024-09-10T05:00:00");
            drainWalQueue();
            setClock("2024-09-12T00:00:00");
            tick();
            assertViewRows("""
                    sym\tprice\tts
                    c\t99.0\t2024-09-09T05:00:00.000000Z
                    a\t1.0\t2024-09-09T12:00:00.000000Z
                    a\t2.0\t2024-09-10T03:00:00.000000Z
                    b\t99.0\t2024-09-10T05:00:00.000000Z
                    a\t3.0\t2024-09-11T09:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testInvalidPeriodViewCapsAtStaleLastPeriodHiUntilFullRefresh() throws Exception {
        assertInvalidPeriodViewCapsAtStaleLastPeriodHi("REFRESH MATERIALIZED VIEW price_1h FULL");
    }

    @Test
    public void testInvalidPeriodViewCapsAtStaleLastPeriodHiUntilResume() throws Exception {
        assertInvalidPeriodViewCapsAtStaleLastPeriodHi("REFRESH MATERIALIZED VIEW price_1h RESUME");
    }

    @Test
    public void testManualPeriodViewCapped() throws Exception {
        // MANUAL PERIOD (LENGTH 1d) with LIMIT 1h, which the DDL allows on a MANUAL view. A manual refresh computes a
        // period only once it completes, so day D's rows are refused until a refresh after D+1 00:00 moves
        // lastPeriodHi; the limit then keeps [D 00:00, D 08:00) out of that refresh, and the row there is kept. A
        // restart keeps the cap, from the lastPeriodHi that the state file holds.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-09T12:00'), ('a', 2.0, '2024-09-10T03:00'), ('a', 3.0, '2024-09-10T09:59')");
            createPeriodView("MANUAL PERIOD (LENGTH 1d)");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalQueue();
            setClock("2024-09-10T10:00:00");
            final MatViewState state = viewState();
            Assert.assertEquals(ts("2024-09-10T00:00:00"), state.getLastPeriodHi());
            assertBackfillMaxTs("2024-09-10T00:00:00.000000Z");
            assertBackfillRefused("b", "2024-09-10T05:00:00", "2024-09-10T05:00:00", "2024-09-10T06:00:00", "2024-09-10T00:00:00");
            insertBackfill("c", "2024-09-09T05:00:00");
            drainWalQueue();
            restartEngine((restarted, context) -> {
                assertQuery("SELECT backfill_max_ts FROM materialized_views() WHERE view_name = 'price_1h'").withEngine(restarted).withContext(context)
                        .noLeakCheck().noRandomAccess().returns("backfill_max_ts\n2024-09-10T00:00:00.000000Z\n");
                assertRefused(
                        managedZoneMessage("2024-09-10T05:00:00", "2024-09-10T05:00:00", "2024-09-10T06:00:00", "2024-09-10T00:00:00"),
                        () -> restarted.execute("INSERT INTO price_1h VALUES ('b', 99.0, '2024-09-10T05:00')", context)
                );
            });
            engine.releaseInactive();
            setClock("2024-09-11T00:30:00");
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainWalAndMatViewQueues();
            Assert.assertEquals(ts("2024-09-11T00:00:00"), state.getLastPeriodHi());
            // own floor min(D 09:59, D+1 00:30) - 1h = D 08:59 -> D 08:00
            assertBackfillMaxTs("2024-09-10T08:00:00.000000Z");
            insertBackfill("b", "2024-09-10T05:00:00");
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainWalAndMatViewQueues();
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();
            assertViewRows("""
                    sym\tprice\tts
                    c\t99.0\t2024-09-09T05:00:00.000000Z
                    a\t1.0\t2024-09-09T12:00:00.000000Z
                    b\t99.0\t2024-09-10T05:00:00.000000Z
                    a\t3.0\t2024-09-10T09:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testMaterializedViewsBackfillMaxTsPeriodViews() throws Exception {
        // backfill_max_ts at D 10:00 (base max D 09:59) across views on one base table with mixed PERIOD settings,
        // where lastPeriodHi and ownFloor bound the cutoff:
        // - v1 IMMEDIATE PERIOD 1d, LIMIT 24h: own floor D-1 09:00, under the cap D 00:00;
        // - v2 MANUAL PERIOD 6h, LIMIT 1h: own floor D 08:00, capped at lastPeriodHi D 06:00;
        // - v3 MANUAL PERIOD 1d, LIMIT 1h: capped at lastPeriodHi D 00:00;
        // - v4 MANUAL, no period, LIMIT 1h: own floor D 08:00;
        // - v5 MANUAL PERIOD 1h, LIMIT 1h: lastPeriodHi D 08:00 and the own floor D 08:00.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-09T12:00'), ('a', 2.0, '2024-09-10T03:00'), ('a', 3.0, '2024-09-10T09:59')");
            setClock("2024-09-10T08:00:00");
            createNamedView("v1", "IMMEDIATE PERIOD (LENGTH 1d)", "24 HOURS");
            createNamedView("v2", "MANUAL PERIOD (LENGTH 6h)", "1 HOUR");
            createNamedView("v3", "MANUAL PERIOD (LENGTH 1d)", "1 HOUR");
            createNamedView("v4", "MANUAL", "1 HOUR");
            createNamedView("v5", "MANUAL PERIOD (LENGTH 1h)", "1 HOUR");
            setClock("2024-09-10T10:00:00");
            assertQuery("SELECT view_name, backfill_max_ts FROM materialized_views() ORDER BY view_name").noLeakCheck().returns("""
                    view_name\tbackfill_max_ts
                    v1\t2024-09-09T09:00:00.000000Z
                    v2\t2024-09-10T06:00:00.000000Z
                    v3\t2024-09-10T00:00:00.000000Z
                    v4\t2024-09-10T08:00:00.000000Z
                    v5\t2024-09-10T08:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testNotBuiltPeriodViewCapsAtIncompletePeriod() throws Exception {
        // MANUAL DEFERRED PERIOD (LENGTH 1d) with LIMIT 1h has no lastPeriodHi before its first refresh, so the start
        // of the incomplete period, D 00:00 at D 10:00, caps the own floor D 08:00.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-09T12:00'), ('a', 2.0, '2024-09-10T03:00'), ('a', 3.0, '2024-09-10T09:59')");
            setClock("2024-09-10T08:00:00");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED PERIOD (LENGTH 1d) AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalQueue();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalQueue();
            setClock("2024-09-10T10:00:00");
            final MatViewState state = viewState();
            Assert.assertEquals(Numbers.LONG_NULL, state.getLastPeriodHi());
            assertBackfillMaxTs("2024-09-10T00:00:00.000000Z");
            assertBackfillRefused("b", "2024-09-10T05:00:00", "2024-09-10T05:00:00", "2024-09-10T06:00:00", "2024-09-10T00:00:00");
            insertBackfill("c", "2024-09-09T05:00:00");
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    c\t99.0\t2024-09-09T05:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testPeriodCapOnSpringForwardDay() throws Exception {
        // IMMEDIATE PERIOD (LENGTH 1d TIME ZONE 'Europe/Berlin') with LIMIT 1h, the shorter limit that the DDL refuses
        // now. Berlin's clocks go forward on 2024-03-31: that local day starts at 03-30T23:00Z (CET) and ends at
        // 03-31T22:00Z (CEST), 23 hours. At 03-31T12:00Z the incomplete period starts at 03-30T23:00Z, which is also
        // lastPeriodHi, so the cap is 03-30T23:00Z, under the own floor min(22:30Z, 12:00Z) - 1h = 11:00Z: a row in
        // the bucket that ends at the cap is accepted, one in the next bucket is refused. The period refresh at
        // 03-31T22:00Z computes the 23-hour period from the cap and keeps the accepted row. A MANUAL DEFERRED view on the
        // same zone, not built, has no lastPeriodHi: the start of the incomplete period alone caps it at 03-30T23:00Z.
        assertMemoryLeak(() -> {
            createBase("""
                    ('a', 1.0, '2024-03-30T12:00'), ('a', 2.0, '2024-03-31T03:00'), ('a', 3.0, '2024-03-31T11:59'),
                    ('a', 4.0, '2024-03-31T21:30'), ('a', 5.0, '2024-03-31T22:30')""");
            setClock("2024-03-31T08:00:00");
            final String refresh = "IMMEDIATE PERIOD (LENGTH 1d TIME ZONE 'Europe/Berlin')";
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH " + refresh + " AS (" + VIEW_SQL + ") PARTITION BY DAY");
            timerJob = new MatViewTimerJob(engine);
            tick();
            final MatViewState state = viewState();
            Assert.assertEquals(ts("2024-03-30T23:00:00"), state.getLastPeriodHi());
            setLimitPastTheRule("1 HOUR", refresh);
            Assert.assertEquals(ts("2024-03-30T23:00:00"), state.getLastPeriodHi());
            execute("CREATE MATERIALIZED VIEW manual_1h REFRESH MANUAL DEFERRED PERIOD (LENGTH 1d TIME ZONE 'Europe/Berlin') AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW manual_1h SET REFRESH LIMIT 1 HOUR");
            drainWalQueue();

            setClock("2024-03-31T12:00:00");
            assertQuery("SELECT view_name, backfill_max_ts FROM materialized_views() ORDER BY view_name").noLeakCheck().returns("""
                    view_name\tbackfill_max_ts
                    manual_1h\t2024-03-30T23:00:00.000000Z
                    price_1h\t2024-03-30T23:00:00.000000Z
                    """);
            insertBackfill("x", "2024-03-30T22:20:00");
            assertBackfillRefused("y", "2024-03-30T23:20:00", "2024-03-30T23:00:00", "2024-03-31T00:00:00", "2024-03-30T23:00:00");
            drainWalQueue();
            Assert.assertEquals(ts("2024-03-30T23:00:00"), state.getBackfillBucketEnd());

            setClock("2024-03-31T22:00:00");
            final LongList publishedFloors = new LongList();
            runPeriodRefresh(job -> job.setOnRunningRefreshFloorPublishedForTesting(() -> publishedFloors.add(state.getRunningRefreshFrozenBoundaryFloor())));
            Assert.assertEquals(1, publishedFloors.size());
            Assert.assertEquals(ts("2024-03-30T23:00:00"), publishedFloors.getQuick(0));
            Assert.assertEquals(ts("2024-03-31T22:00:00"), state.getLastPeriodHi());
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-03-30T12:00:00.000000Z
                    x\t99.0\t2024-03-30T22:20:00.000000Z
                    a\t2.0\t2024-03-31T03:00:00.000000Z
                    a\t3.0\t2024-03-31T11:00:00.000000Z
                    a\t4.0\t2024-03-31T21:00:00.000000Z
                    """);
            assertPeriodMatchesBase("2024-03-30T23:00:00", "2024-03-31T22:00:00");
        });
    }

    @Test
    public void testDetachedBaseReaderReusedOnceAndHandlesSelfJoin() throws Exception {
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-09T12:00'), ('a', 2.0, '2024-09-10T03:00'), ('a', 3.0, '2024-09-10T09:59')");
            final TableToken baseToken = engine.verifyTableName("base_price");
            final AtomicInteger extraGets = new AtomicInteger();
            try (
                    TableReader baseReader = engine.getReader(baseToken);
                    MatViewRefreshSqlExecutionContext refreshCtx = new MatViewRefreshSqlExecutionContext(engine, 1)
            ) {
                engine.detachReader(baseReader);
                boolean isAttached = false;
                try {
                    refreshCtx.of(baseReader);
                    refreshCtx.setRange(ts("2024-09-09T00:00:00"), ts("2024-09-11T00:00:00"), timestampType.getTimestampType());
                    Assert.assertEquals(1, engine.getBusyReaderCount());

                    engine.setPoolListener((factoryType, thread, tableToken, event, segment, position) -> {
                        if (factoryType == PoolListener.SRC_READER && event == PoolListener.EV_GET && baseToken.equals(tableToken)) {
                            extraGets.incrementAndGet();
                        }
                    });
                    try (SqlCompiler compiler = engine.getSqlCompiler()) {
                        // Single scan reuses the detached anchor without borrowing an extra pooled reader.
                        try (
                                RecordCursorFactory factory = compiler.compile("SELECT sym, price FROM base_price ORDER BY ts", refreshCtx).getRecordCursorFactory();
                                RecordCursor cursor = factory.getCursor(refreshCtx)
                        ) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(1, engine.getBusyReaderCount());
                            Assert.assertEquals(0, extraGets.get());
                            final Record record = cursor.getRecord();
                            Assert.assertEquals(1.0, record.getDouble(1), 0.0);
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(2.0, record.getDouble(1), 0.0);
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(3.0, record.getDouble(1), 0.0);
                            Assert.assertFalse(cursor.hasNext());
                        }
                        Assert.assertEquals(1, engine.getBusyReaderCount());
                        Assert.assertEquals(0, extraGets.get());

                        // Self-join opens two concurrent scans on the same detached anchor; the second
                        // scan cleanly borrows a copy while releasing both without leaking detachedRefCount.
                        try (
                                RecordCursorFactory factory = compiler.compile(
                                        "SELECT a.sym, a.price + b.price AS total FROM base_price a JOIN base_price b ON a.ts = b.ts ORDER BY a.ts",
                                        refreshCtx
                                ).getRecordCursorFactory();
                                RecordCursor cursor = factory.getCursor(refreshCtx)
                        ) {
                            final Record record = cursor.getRecord();
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(2.0, record.getDouble(1), 0.0);
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(4.0, record.getDouble(1), 0.0);
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(6.0, record.getDouble(1), 0.0);
                            Assert.assertFalse(cursor.hasNext());
                        }
                        Assert.assertEquals(1, engine.getBusyReaderCount());
                    } finally {
                        engine.setPoolListener(null);
                    }
                    refreshCtx.clearReader();
                    // attachReader asserts detachedRefCount == 0 under -ea.
                    engine.attachReader(baseReader);
                    isAttached = true;
                } finally {
                    refreshCtx.clearReader();
                    if (!isAttached) {
                        engine.attachReader(baseReader);
                    }
                }
            }
            Assert.assertEquals(0, engine.getBusyReaderCount());
        });
    }

    @Test
    public void testPeriodPathsOpenNoExtraBaseReader() throws Exception {
        // The cap and the period refresh's folds read in-memory state only. The check of 100 commits on one view
        // writer opens the base reader once, for the first commit, since the base table does not move. The period
        // refresh of a view with REFRESH LIMIT and applied and accepted backfill, which publishes its floor and folds
        // the backfill's bucket end, opens one base reader, as the period refresh of a twin view without REFRESH LIMIT,
        // which does neither, does.
        assertMemoryLeak(() -> {
            final String rows = "('a', 1.0, '2024-09-09T12:00'), ('a', 2.0, '2024-09-10T03:00'), ('a', 3.0, '2024-09-10T09:59')";
            createBase(rows);
            execute("CREATE TABLE base_twin (sym SYMBOL, price DOUBLE, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base_twin VALUES " + rows);
            drainWalQueue();
            setClock("2024-09-10T08:00:00");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH IMMEDIATE PERIOD (LENGTH 1d) AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("CREATE MATERIALIZED VIEW twin_1h REFRESH IMMEDIATE PERIOD (LENGTH 1d) AS (" + VIEW_SQL.replace("base_price", "base_twin") + ") PARTITION BY DAY");
            timerJob = new MatViewTimerJob(engine);
            tick();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 24 HOURS");
            drainWalQueue();
            tick();

            final TableToken baseToken = engine.verifyTableName("base_price");
            final TableToken twinToken = engine.verifyTableName("base_twin");
            final AtomicInteger baseReaders = new AtomicInteger();
            final AtomicInteger twinReaders = new AtomicInteger();
            engine.setPoolListener((factoryType, thread, tableToken, event, segment, position) -> {
                if (factoryType == PoolListener.SRC_READER && event == PoolListener.EV_GET) {
                    if (baseToken.equals(tableToken)) {
                        baseReaders.incrementAndGet();
                    } else if (twinToken.equals(tableToken)) {
                        twinReaders.incrementAndGet();
                    }
                }
            });
            try {
                // own floor min(D 09:59, D 10:00) - 24h = D-1 09:59 -> D-1 09:00, under the cap D 00:00
                setClock("2024-09-10T10:00:00");
                try (WalWriter writer = engine.getWalWriter(viewToken())) {
                    writer.setPreCommitValidator(new MatViewBackfillValidator(engine, viewToken()));
                    final long lo = ts("2024-09-09T00:00:00");
                    for (int i = 0; i < 100; i++) {
                        final TableWriter.Row row = writer.newRow(lo + timestampType.getDriver().fromMinutes(i));
                        row.putSym(0, "b");
                        row.putDouble(1, 99.0);
                        row.append();
                        writer.commit();
                    }
                }
                Assert.assertEquals(1, baseReaders.get());
                drainWalQueue();
                final MatViewState state = viewState();
                // the newest row, D-1 01:39, lies in the bucket that ends at D-1 02:00; the anchor is 24h later
                Assert.assertEquals(ts("2024-09-09T02:00:00"), state.getAcceptedBackfillBucketEnd());
                Assert.assertEquals(ts("2024-09-09T02:00:00"), state.getBackfillBucketEnd());
                Assert.assertEquals(ts("2024-09-10T02:00:00"), state.getAcceptedBackfillFrontier());
                Assert.assertEquals(ts("2024-09-10T02:00:00"), state.getBackfillFrontier());

                setClock("2024-09-11T00:00:00");
                drainMatViewTimerQueue(timerJob);
                drainWalQueue();
                baseReaders.set(0);
                twinReaders.set(0);
                final LongList publishedFloors = new LongList();
                try (MatViewRefreshJob job = createMatViewRefreshJob()) {
                    job.setOnRunningRefreshFloorPublishedForTesting(() -> publishedFloors.add(state.getRunningRefreshFrozenBoundaryFloor()));
                    drainMatViewQueue(job);
                }
                // the twin publishes nothing; price_1h folds D-1 02:00, below lastPeriodHi D 00:00
                Assert.assertEquals(1, publishedFloors.size());
                Assert.assertEquals(ts("2024-09-10T00:00:00"), publishedFloors.getQuick(0));
                // each takes its base snapshot once, and the view's query runs on that snapshot
                Assert.assertEquals(1, twinReaders.get());
                Assert.assertEquals(1, baseReaders.get());
            } finally {
                engine.setPoolListener(null);
            }
            drainWalQueue();
            Assert.assertEquals(ts("2024-09-11T00:00:00"), viewState().getLastPeriodHi());
            assertPeriodMatchesBase("2024-09-10T00:00:00", "2024-09-11T00:00:00");
            assertSqlCursors(
                    "SELECT sym, last(price) AS price, ts FROM base_twin WHERE ts < '" + fmt("2024-09-11T00:00:00") + "' SAMPLE BY 1h",
                    "twin_1h"
            );
        });
    }

    @Test
    public void testPeriodRefreshDeferredWhileLatchHeld() throws Exception {
        // IMMEDIATE PERIOD (LENGTH 1d) with LIMIT 24h holds c at D-1 05:00, applied. The period refresh at D+1 00:00
        // finds the view's latch taken: it goes back on the queue without publishing a floor or moving lastPeriodHi.
        // Once the latch is free, the next pass publishes lastPeriodHi D 00:00, above c's bucket end D-1 06:00, and
        // computes day D whole.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-09T12:00'), ('a', 2.0, '2024-09-10T03:00'), ('a', 3.0, '2024-09-10T09:59')");
            createPeriodView("IMMEDIATE PERIOD (LENGTH 1d)");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 24 HOURS");
            drainWalQueue();
            setClock("2024-09-10T10:00:00");
            insertBackfill("c", "2024-09-09T05:00:00");
            drainWalQueue();
            final MatViewState state = viewState();
            Assert.assertEquals(ts("2024-09-09T06:00:00"), state.getBackfillBucketEnd());

            setClock("2024-09-11T00:00:00");
            drainMatViewTimerQueue(timerJob);
            final LongList publishedFloors = new LongList();
            try (MatViewRefreshJob job = createMatViewRefreshJob()) {
                job.setOnRunningRefreshFloorPublishedForTesting(() -> publishedFloors.add(state.getRunningRefreshFrozenBoundaryFloor()));
                Assert.assertTrue(state.tryLock());
                try {
                    drainMatViewQueue(job);
                    Assert.assertEquals(0, publishedFloors.size());
                    Assert.assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
                    Assert.assertEquals(ts("2024-09-10T00:00:00"), state.getLastPeriodHi());
                    Assert.assertTrue(state.isLocked());
                } finally {
                    state.unlock();
                }
                drainMatViewQueue(job);
            }
            Assert.assertEquals(1, publishedFloors.size());
            Assert.assertEquals(ts("2024-09-10T00:00:00"), publishedFloors.getQuick(0));
            Assert.assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
            Assert.assertEquals(ts("2024-09-11T00:00:00"), state.getLastPeriodHi());
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    c\t99.0\t2024-09-09T05:00:00.000000Z
                    a\t1.0\t2024-09-09T12:00:00.000000Z
                    a\t2.0\t2024-09-10T03:00:00.000000Z
                    a\t3.0\t2024-09-10T09:00:00.000000Z
                    """);
            assertPeriodMatchesBase("2024-09-10T00:00:00", "2024-09-11T00:00:00");
        });
    }

    @Test
    public void testPeriodRefreshOnFiberKeepsFrozenBackfill() throws Exception {
        // testAlterToPeriodKeepsFrozenBackfill with the period refresh on a fiber host: the refresh on the fiber folds
        // b's bucket end D-1 06:00 too, replaces [D-1 06:00, D 00:00) only, and clears its floor at unlock.
        assertMemoryLeak(() -> {
            createNonPeriodViewWithAppliedBackfill();
            final MatViewState state = viewState();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH IMMEDIATE PERIOD (LENGTH 1d)");
            drainWalQueue();
            Assert.assertEquals(Numbers.LONG_NULL, state.getLastPeriodHi());
            drainMatViewTimerQueue(timerJob);
            drainWalQueue();

            final WorkerPool pool = newFiberHostPool();
            final FiberRuntime runtime = pool.getFiberRuntime();
            final MatViewRefreshJob job = new MatViewRefreshJob(engine, 1, runtime);
            pool.assign(job);
            try {
                while (job.run()) {
                    TestUtils.assertEventually(() -> {
                        runtime.drain(8);
                        Assert.assertEquals(0, runtime.getOutstandingTaskCount());
                    });
                }
                Assert.assertTrue(runtime.getMountCount() > 0);
                Assert.assertEquals(1, runtime.getCreatedFiberCount());
            } finally {
                runtime.beginQuiesce();
                TestUtils.assertEventually(() -> {
                    runtime.drain(8);
                    Assert.assertEquals(FiberRuntimeState.CLOSED, runtime.state());
                });
                Assert.assertTrue(pool.haltWithin(TimeUnit.SECONDS.toNanos(10)));
            }
            Assert.assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
            Assert.assertEquals(ts("2024-09-10T00:00:00"), state.getLastPeriodHi());
            drainWalQueue();
            assertViewRows(ROWS_AFTER_ALTER_TO_PERIOD);
            assertPeriodMatchesBase("2024-09-09T06:00:00", "2024-09-10T00:00:00");
        });
    }

    @Test
    public void testPeriodRefreshReplansUnderLimitAddedWhilePlanning() throws Exception {
        // The period refresh of createUnlimitedPeriodView() planned without a limit, and ALTER adds 24 HOURS right before
        // it publishes the floor of its lowest bucket, D-2 12:00: the check accepts D-1 05:20 under the own floor
        // min(D 07:59, D 09:00) - 24h -> D-1 07:00 and the cap D 00:00 and records its bucket end D-1 06:00. The refresh
        // reads the definition again and plans under the limit: it publishes D-2 12:00, folds D-1 06:00 and replaces
        // [D-1 06:00, D 00:00) only. Before the change the refresh replaced [D-2 12:00, D 00:00) and deleted D-1 05:20.
        assertMemoryLeak(() -> {
            createUnlimitedPeriodView();
            final MatViewState state = viewState();
            final LongList publishedFloors = new LongList();
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            runPeriodRefresh(job -> {
                job.setOnBeforeRunningRefreshFloorPublishForTesting(guarded(seamFailure, () -> {
                    job.setOnBeforeRunningRefreshFloorPublishForTesting(null);
                    Assert.assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
                    execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 24 HOURS");
                    drainWalQueue();
                    insertBackfill("p", "2024-09-09T05:20:00");
                    Assert.assertEquals(ts("2024-09-09T06:00:00"), state.getAcceptedBackfillBucketEnd());
                }));
                job.setOnRunningRefreshFloorPublishedForTesting(() -> publishedFloors.add(state.getRunningRefreshFrozenBoundaryFloor()));
            });
            rethrow(seamFailure);
            Assert.assertEquals(1, publishedFloors.size());
            Assert.assertEquals(ts("2024-09-08T12:00:00"), publishedFloors.getQuick(0));
            Assert.assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
            Assert.assertEquals(ts("2024-09-10T00:00:00"), state.getLastPeriodHi());
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-08T12:00:00.000000Z
                    a\t2.0\t2024-09-09T03:00:00.000000Z
                    p\t99.0\t2024-09-09T05:20:00.000000Z
                    a\t3.0\t2024-09-10T07:00:00.000000Z
                    """);
            assertPeriodMatchesBase("2024-09-09T06:00:00", "2024-09-10T00:00:00");
        });
    }

    @Test
    public void testPeriodRefreshWithoutFrozenZonePublishesNothing() throws Exception {
        // Without REFRESH LIMIT, or with the wall-clock escape hatch on, a view has no frozen zone: the period refresh
        // publishes no frozen-zone floor, folds no backfill and computes its period whole. With the hatch on, the first
        // period refresh after ALTER ... SET REFRESH ... PERIOD replaces [D-2 12:00, D 00:00), b included, as the old
        // REFRESH LIMIT did, and computes the base row at D-1 04:00.
        assertMemoryLeak(() -> {
            createNonPeriodViewWithAppliedBackfill();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH IMMEDIATE PERIOD (LENGTH 1d)");
            drainWalQueue();
            setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_LIMIT_WALL_CLOCK_ENABLED, "true");
            final AtomicInteger publications = new AtomicInteger();
            runPeriodRefresh(job -> job.setOnRunningRefreshFloorPublishedForTesting(publications::incrementAndGet));
            Assert.assertEquals(0, publications.get());
            assertViewRows("""
                    sym\tprice\tts
                    c\t99.0\t2024-09-08T05:00:00.000000Z
                    a\t1.0\t2024-09-08T12:00:00.000000Z
                    a\t2.0\t2024-09-09T03:00:00.000000Z
                    a\t6.0\t2024-09-09T04:00:00.000000Z
                    a\t3.0\t2024-09-10T07:00:00.000000Z
                    """);
            setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_LIMIT_WALL_CLOCK_ENABLED, "false");

            // no limit: day D is computed whole, from lastPeriodHi D 00:00
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 0 HOURS");
            drainWalQueue();
            setClock("2024-09-11T00:00:00");
            runPeriodRefresh(job -> job.setOnRunningRefreshFloorPublishedForTesting(publications::incrementAndGet));
            Assert.assertEquals(0, publications.get());
            Assert.assertEquals(ts("2024-09-11T00:00:00"), viewState().getLastPeriodHi());
            assertPeriodMatchesBase("2024-09-10T00:00:00", "2024-09-11T00:00:00");
        });
    }

    @Test
    public void testPeriodRefreshComputesWholePeriodAfterLimitShrink() throws Exception {
        // IMMEDIATE PERIOD (LENGTH 1d) with LIMIT 48h: at D 10:00 the own floor is D-2 09:00, and q at D-2 08:20 is
        // accepted: bucket end D-2 09:00, frontier anchors D 09:00. The limit then shrinks to 1h. The period refresh
        // at D+1 00:00 folds the bucket end D-2 09:00, below lastPeriodHi D 00:00, and computes day D whole. A fold of
        // the anchors under the new limit, D 09:00 - 1h = D 08:00, would leave out [D 00:00, D 08:00) and the base row
        // at D 03:00 for good.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-07T12:00'), ('a', 2.0, '2024-09-10T03:00'), ('a', 3.0, '2024-09-10T09:59')");
            createPeriodView("IMMEDIATE PERIOD (LENGTH 1d)");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");
            drainWalQueue();
            setClock("2024-09-10T10:00:00");
            tick();
            assertBackfillMaxTs("2024-09-08T09:00:00.000000Z");
            insertBackfill("q", "2024-09-08T08:20:00");
            drainWalQueue();
            final MatViewState state = viewState();
            Assert.assertEquals(ts("2024-09-10T09:00:00"), state.getAcceptedBackfillFrontier());
            Assert.assertEquals(ts("2024-09-10T09:00:00"), state.getBackfillFrontier());
            Assert.assertEquals(ts("2024-09-08T09:00:00"), state.getAcceptedBackfillBucketEnd());
            Assert.assertEquals(ts("2024-09-08T09:00:00"), state.getBackfillBucketEnd());
            setLimitPastTheRule("1 HOUR", "IMMEDIATE PERIOD (LENGTH 1d)");
            Assert.assertEquals(1, state.getViewDefinition().getRefreshLimitHoursOrMonths());
            setClock("2024-09-11T00:00:00");
            final LongList publishedFloors = new LongList();
            runPeriodRefresh(job -> job.setOnRunningRefreshFloorPublishedForTesting(() -> publishedFloors.add(state.getRunningRefreshFrozenBoundaryFloor())));
            Assert.assertEquals(1, publishedFloors.size());
            Assert.assertEquals(ts("2024-09-10T00:00:00"), publishedFloors.getQuick(0));
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-07T12:00:00.000000Z
                    q\t99.0\t2024-09-08T08:20:00.000000Z
                    a\t2.0\t2024-09-10T03:00:00.000000Z
                    a\t3.0\t2024-09-10T09:00:00.000000Z
                    """);
            assertPeriodMatchesBase("2024-09-10T00:00:00", "2024-09-11T00:00:00");
        });
    }

    @Test
    public void testPeriodSamplerOfCheckFollowsAlter() throws Exception {
        // One view writer commits across two ALTERs of the PERIOD LENGTH of a MANUAL DEFERRED view with LIMIT 1h, which
        // has no lastPeriodHi, so the incomplete period's start caps the own floor; the base's newest row is D 23:59.
        // Each ALTER starts the period grid at the period that holds the clock. The check builds its period sampler
        // again for the new LENGTH: a sampler of the old LENGTH on the new grid start finds another period start.
        // - LENGTH 1d at D 10:00: own floor D 09:00, period start D 00:00.
        // - LENGTH 1h from D 10:00, at D 12:00: own floor D 11:00, period start D 12:00 (D 10:00 on a 1d grid).
        // - LENGTH 6h from D 12:00, at D 14:30: own floor D 13:00, period start D 12:00 (D 14:00 on a 1h grid).
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-09T12:00'), ('a', 2.0, '2024-09-10T23:59')");
            setClock("2024-09-10T08:00:00");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED PERIOD (LENGTH 1d) AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalQueue();
            setClock("2024-09-10T10:00:00");
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                writer.setPreCommitValidator(new MatViewBackfillValidator(engine, viewToken()));
                appendViewRow(writer, "w", "2024-09-10T00:20:00");
                assertRefused(
                        managedZoneMessage("2024-09-10T00:20:00", "2024-09-10T00:00:00", "2024-09-10T01:00:00", "2024-09-10T00:00:00"),
                        writer::commit
                );
                appendViewRow(writer, "w", "2024-09-09T05:00:00");
                writer.commit();

                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH MANUAL PERIOD (LENGTH 1h)");
                drainWalQueue();
                setClock("2024-09-10T12:00:00");
                appendViewRow(writer, "w", "2024-09-10T10:20:00");
                writer.commit();

                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH MANUAL PERIOD (LENGTH 6h)");
                drainWalQueue();
                setClock("2024-09-10T14:30:00");
                appendViewRow(writer, "w", "2024-09-10T12:20:00");
                assertRefused(
                        managedZoneMessage("2024-09-10T12:20:00", "2024-09-10T12:00:00", "2024-09-10T13:00:00", "2024-09-10T12:00:00"),
                        writer::commit
                );
                appendViewRow(writer, "w", "2024-09-10T11:20:00");
                writer.commit();
            }
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    w\t99.0\t2024-09-09T05:00:00.000000Z
                    w\t99.0\t2024-09-10T10:20:00.000000Z
                    w\t99.0\t2024-09-10T11:20:00.000000Z
                    """);
        });
    }

    @Test
    public void testPeriodRefreshFoldsRowAcceptedBeforeItsPublication() throws Exception {
        // After ALTER ... SET REFRESH IMMEDIATE PERIOD on a limited view, the first period refresh starts at the base's
        // first row, D-2 12:00. b at D-1 05:00 commits after the refresh's base snapshot and before it publishes its
        // floor: the check accepts it under the cap D 00:00 and the own floor D-1 07:00 and records its bucket end,
        // which the refresh reads after it publishes, so it replaces from D-1 06:00. A row committed after the
        // publication, g at D-1 04:20, is refused at the published floor D-2 12:00.
        assertMemoryLeak(() -> {
            createLimitedNonPeriodView();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH IMMEDIATE PERIOD (LENGTH 1d)");
            drainWalQueue();
            final MatViewState state = viewState();
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            final LongList publishedFloors = new LongList();
            drainMatViewTimerQueue(timerJob);
            try (MatViewRefreshJob job = createMatViewRefreshJob()) {
                job.setOnBeforeRunningRefreshFloorPublishForTesting(guarded(seamFailure, () -> {
                    Assert.assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
                    insertBackfill("b", "2024-09-09T05:00:00");
                    Assert.assertEquals(ts("2024-09-09T06:00:00"), state.getAcceptedBackfillBucketEnd());
                }));
                job.setOnRunningRefreshFloorPublishedForTesting(guarded(seamFailure, () -> {
                    publishedFloors.add(state.getRunningRefreshFrozenBoundaryFloor());
                    assertBackfillMaxTs("2024-09-08T12:00:00.000000Z");
                    assertBackfillRefused("g", "2024-09-09T04:20:00", "2024-09-09T04:00:00", "2024-09-09T05:00:00", "2024-09-08T12:00:00");
                }));
                drainMatViewQueue(job);
            }
            rethrow(seamFailure);
            Assert.assertEquals(1, publishedFloors.size());
            Assert.assertEquals(ts("2024-09-08T12:00:00"), publishedFloors.getQuick(0));
            Assert.assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-08T12:00:00.000000Z
                    a\t2.0\t2024-09-09T03:00:00.000000Z
                    b\t99.0\t2024-09-09T05:00:00.000000Z
                    a\t3.0\t2024-09-10T07:00:00.000000Z
                    """);
            // after the run, the cap and the own floor take g
            insertBackfill("g", "2024-09-09T04:20:00");
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-08T12:00:00.000000Z
                    a\t2.0\t2024-09-09T03:00:00.000000Z
                    g\t99.0\t2024-09-09T04:20:00.000000Z
                    b\t99.0\t2024-09-09T05:00:00.000000Z
                    a\t3.0\t2024-09-10T07:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testPeriodRefreshRunningFloorRefusesRaceLoser() throws Exception {
        // As testPeriodRefreshFoldsRowAcceptedBeforeItsPublication, with b's check and the refresh on two threads. The
        // check passes against the own floor D-1 07:00 and the cap D 00:00 before the refresh publishes its floor.
        // Between that check and b's record, the refresh publishes D-2 12:00, reads the accepted bucket end before the
        // record, and commits its first bucket. The check then records b's bucket end D-1 06:00, reads the running
        // floor again and refuses b: the record stays as the over-pin of a refused race. The refresh computes the
        // period whole from D-2 12:00, the frozen base row at D-1 04:00 too.
        setProperty(PropertyKey.CAIRO_MAT_VIEW_ROWS_PER_QUERY_ESTIMATE, 1);
        setProperty(PropertyKey.CAIRO_MAT_VIEW_INSERT_AS_SELECT_BATCH_SIZE, 1);
        assertMemoryLeak(() -> {
            createLimitedNonPeriodView();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH IMMEDIATE PERIOD (LENGTH 1d)");
            drainWalQueue();
            final MatViewState state = viewState();
            final CountDownLatch refreshAtPublish = new CountDownLatch(1);
            final CountDownLatch publishReleased = new CountDownLatch(1);
            final CountDownLatch refreshAtFirstBatch = new CountDownLatch(1);
            final CountDownLatch firstBatchReleased = new CountDownLatch(1);
            final AtomicInteger batches = new AtomicInteger();
            final AtomicReference<Throwable> refreshFailure = new AtomicReference<>();
            final LongList acceptedBucketEndsAtPublish = new LongList();
            drainMatViewTimerQueue(timerJob);
            try (MatViewRefreshJob job = createMatViewRefreshJob()) {
                job.setOnBeforeRunningRefreshFloorPublishForTesting(() -> {
                    refreshAtPublish.countDown();
                    await(publishReleased);
                });
                job.setOnRunningRefreshFloorPublishedForTesting(() -> acceptedBucketEndsAtPublish.add(state.getAcceptedBackfillBucketEnd()));
                job.setOnBatchCommittedForTesting(() -> {
                    if (batches.getAndIncrement() == 0) {
                        refreshAtFirstBatch.countDown();
                        await(firstBatchReleased);
                    }
                });
                final Thread refreshThread = new Thread(() -> {
                    try {
                        drainMatViewQueue(job);
                    } catch (Throwable th) {
                        refreshFailure.set(th);
                    } finally {
                        publishReleased.countDown();
                        refreshAtFirstBatch.countDown();
                    }
                });
                refreshThread.start();
                try {
                    await(refreshAtPublish);
                    Assert.assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
                    try (WalWriter writer = engine.getWalWriter(viewToken())) {
                        final MatViewBackfillValidator validator = new MatViewBackfillValidator(engine, viewToken());
                        validator.setOnBackfillCheckedForTesting(() -> {
                            publishReleased.countDown();
                            await(refreshAtFirstBatch);
                            // the refresh waits at its first batch, past its read of the accepted bucket end
                            Assert.assertEquals(1, batches.get());
                        });
                        writer.setPreCommitValidator(validator);
                        appendViewRow(writer, "b", "2024-09-09T05:00:00");
                        assertRefused(
                                managedZoneMessage("2024-09-09T05:00:00", "2024-09-09T05:00:00", "2024-09-09T06:00:00", "2024-09-08T12:00:00"),
                                writer::commit
                        );
                        Assert.assertEquals(ts("2024-09-09T06:00:00"), state.getAcceptedBackfillBucketEnd());
                        Assert.assertFalse(writer.isDistressed());
                        firstBatchReleased.countDown();
                        refreshThread.join(TimeUnit.MINUTES.toMillis(1));
                        Assert.assertFalse(refreshThread.isAlive());
                        // the writer stays usable: after the run, the own floor and the cap take c
                        appendViewRow(writer, "c", "2024-09-09T04:20:00");
                        writer.commit();
                    }
                } finally {
                    publishReleased.countDown();
                    firstBatchReleased.countDown();
                    refreshThread.join(TimeUnit.MINUTES.toMillis(1));
                }
            }
            rethrow(refreshFailure);
            // the refresh read the accepted bucket end before b's record
            Assert.assertEquals(1, acceptedBucketEndsAtPublish.size());
            Assert.assertEquals(Long.MIN_VALUE, acceptedBucketEndsAtPublish.getQuick(0));
            Assert.assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
            Assert.assertEquals(ts("2024-09-10T00:00:00"), state.getLastPeriodHi());
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-08T12:00:00.000000Z
                    a\t2.0\t2024-09-09T03:00:00.000000Z
                    a\t6.0\t2024-09-09T04:00:00.000000Z
                    c\t99.0\t2024-09-09T04:20:00.000000Z
                    a\t3.0\t2024-09-10T07:00:00.000000Z
                    """);
            assertPeriodMatchesBase("2024-09-08T12:00:00", "2024-09-10T00:00:00");
        });
    }

    @Test
    public void testTimerBacklogPublishesPerPeriod() throws Exception {
        // IMMEDIATE PERIOD (LENGTH 1d) with LIMIT 24h, built at D 08:00 (lastPeriodHi D 00:00); the base holds rows
        // up to D+3 09:59. The timer next runs at D+3 10:00, three periods late, and queues one period refresh per
        // period. Each publishes the start of its own period and moves lastPeriodHi by one day, so the cap, and with
        // it backfill_max_ts, moves period by period: D, D+1, D+2, then the own floor
        // min(D+3 09:59, D+3 10:00) - 24h = D+2 09:59 -> D+2 09:00.
        assertMemoryLeak(() -> {
            createBase("""
                    ('a', 1.0, '2024-09-09T12:00'), ('a', 2.0, '2024-09-10T03:00'), ('a', 3.0, '2024-09-10T09:59'),
                    ('a', 4.0, '2024-09-11T05:00'), ('a', 5.0, '2024-09-12T05:00'), ('a', 6.0, '2024-09-13T09:59')""");
            createPeriodView("IMMEDIATE PERIOD (LENGTH 1d)");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 24 HOURS");
            drainWalQueue();
            // the timer job takes the ALTER now, so that its period timer waits for D+1 00:00
            tick();
            final MatViewState state = viewState();
            Assert.assertEquals(ts("2024-09-10T00:00:00"), state.getLastPeriodHi());

            setClock("2024-09-13T10:00:00");
            drainMatViewTimerQueue(timerJob);
            final String[] backfillMaxTsAtDequeue = {"2024-09-10T00:00:00.000000Z", "2024-09-11T00:00:00.000000Z", "2024-09-12T00:00:00.000000Z"};
            final AtomicInteger dequeues = new AtomicInteger();
            final LongList publishedFloors = new LongList();
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            try (MatViewRefreshJob job = createMatViewRefreshJob()) {
                job.setOnRefreshTaskDequeuedForTesting(guarded(seamFailure, () -> {
                    final int dequeue = dequeues.getAndIncrement();
                    Assert.assertTrue("a refresh past the three periods [dequeue=" + dequeue + ']', dequeue < backfillMaxTsAtDequeue.length);
                    assertBackfillMaxTs(backfillMaxTsAtDequeue[dequeue]);
                }));
                job.setOnRunningRefreshFloorPublishedForTesting(() -> publishedFloors.add(state.getRunningRefreshFrozenBoundaryFloor()));
                drainMatViewQueue(job);
            }
            rethrow(seamFailure);
            Assert.assertEquals(backfillMaxTsAtDequeue.length, dequeues.get());
            final LongList expectedPeriodStarts = new LongList();
            expectedPeriodStarts.add(ts("2024-09-10T00:00:00"));
            expectedPeriodStarts.add(ts("2024-09-11T00:00:00"));
            expectedPeriodStarts.add(ts("2024-09-12T00:00:00"));
            TestUtils.assertEquals(expectedPeriodStarts, publishedFloors);
            Assert.assertEquals(ts("2024-09-13T00:00:00"), state.getLastPeriodHi());
            assertBackfillMaxTs("2024-09-12T09:00:00.000000Z");
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-09T12:00:00.000000Z
                    a\t2.0\t2024-09-10T03:00:00.000000Z
                    a\t3.0\t2024-09-10T09:00:00.000000Z
                    a\t4.0\t2024-09-11T05:00:00.000000Z
                    a\t5.0\t2024-09-12T05:00:00.000000Z
                    """);
            assertPeriodMatchesBase("2024-09-10T00:00:00", "2024-09-13T00:00:00");
        });
    }

    @Test
    public void testUnlimitedPeriodRefreshRefusesBackfillInItsRange() throws Exception {
        // The period refresh of createUnlimitedPeriodView() reads no limit, starts at the base's first row, D-2 12:00,
        // and publishes that floor once it planned. ALTER adds 24 HOURS at its first batch commit: D-1 05:20 is refused
        // at D-2 12:00, though the own floor min(D 07:59, D 09:00) - 24h -> D-1 07:00 and the cap D 00:00 would take
        // it; D-2 05:20, below the floor, is accepted. Before the change the check accepted D-1 05:20, and the period
        // refresh's next replace range deleted it.
        setProperty(PropertyKey.CAIRO_MAT_VIEW_ROWS_PER_QUERY_ESTIMATE, 1);
        setProperty(PropertyKey.CAIRO_MAT_VIEW_INSERT_AS_SELECT_BATCH_SIZE, 1);
        assertMemoryLeak(() -> {
            createUnlimitedPeriodView();
            final MatViewState state = viewState();
            final AtomicInteger batches = new AtomicInteger();
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            runPeriodRefresh(job -> job.setOnBatchCommittedForTesting(guarded(seamFailure, () -> {
                if (batches.getAndIncrement() == 0) {
                    execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 24 HOURS");
                    drainWalQueue();
                    assertBackfillRefused("p", "2024-09-09T05:20:00", "2024-09-09T05:00:00", "2024-09-09T06:00:00", "2024-09-08T12:00:00");
                    insertBackfill("o", "2024-09-08T05:20:00");
                    Assert.assertEquals(ts("2024-09-08T12:00:00"), state.getRunningRefreshFrozenBoundaryFloor());
                }
            })));
            rethrow(seamFailure);
            Assert.assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
            Assert.assertEquals(ts("2024-09-10T00:00:00"), state.getLastPeriodHi());
            assertViewRows("""
                    sym\tprice\tts
                    o\t99.0\t2024-09-08T05:20:00.000000Z
                    a\t1.0\t2024-09-08T12:00:00.000000Z
                    a\t2.0\t2024-09-09T03:00:00.000000Z
                    a\t3.0\t2024-09-10T07:00:00.000000Z
                    """);
            assertPeriodMatchesBase("2024-09-08T12:00:00", "2024-09-10T00:00:00");
        });
    }

    // The managed-zone refusal, which a later write of the same rows can pass once the boundary moves on: it carries the
    // managed-zone marker, not the schema-mismatch marker of a refusal that repeats at every write.
    private static void assertRefused(String expectedMessage, TestUtils.CheckedRunnable commit) {
        try {
            commit.run();
        } catch (CairoException e) {
            TestUtils.assertEquals(expectedMessage, e.getFlyweightMessage());
            Assert.assertTrue(e.isManagedZoneRefusal());
            Assert.assertFalse(e.isSchemaMismatch());
            Assert.assertFalse(e.isCritical());
            return;
        } catch (Throwable th) {
            throw new AssertionError("expected the managed-zone refusal: " + expectedMessage, th);
        }
        Assert.fail("expected the managed-zone refusal: " + expectedMessage);
    }

    private static void await(CountDownLatch latch) {
        try {
            Assert.assertTrue("timed out waiting for the other thread", latch.await(1, TimeUnit.MINUTES));
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

    private static Runnable guarded(AtomicReference<Throwable> failure, TestUtils.CheckedRunnable body) {
        return () -> {
            try {
                body.run();
            } catch (Throwable th) {
                failure.compareAndSet(null, th);
            }
        };
    }

    private static void rethrow(AtomicReference<Throwable> failure) {
        final Throwable th = failure.get();
        if (th != null) {
            throw new AssertionError(th);
        }
    }

    private static WorkerPool newFiberHostPool() {
        return new WorkerPool(new WorkerPoolConfiguration() {
            @Override
            public int getFiberMaxLiveCount() {
                return 1;
            }

            @Override
            public int getFiberRetainedCount() {
                return 1;
            }

            @Override
            public String getPoolName() {
                return "mat-view-period-fiber-test";
            }

            @Override
            public int getWorkerCount() {
                return 1;
            }

            @Override
            public WorkerPoolMode getWorkerPoolMode() {
                return WorkerPoolMode.FIBER_HOST;
            }

            @Override
            public boolean isDaemonPool() {
                return true;
            }
        });
    }

    private static void setClock(String ts) {
        currentMicros = parseFloorPartialTimestamp(ts + ".000000Z");
    }

    // Sets a limit shorter than the period, as a view that an older version set up has it: two statements that run
    // before the first applies each pass the DDL's check against the applied definition.
    private static void setLimitPastTheRule(String limit, String refresh) throws Exception {
        execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH MANUAL PERIOD (LENGTH 1d)");
        drainWalQueue();
        execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT " + limit);
        execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH " + refresh);
        drainWalQueue();
    }

    private static MatViewState viewState() {
        final MatViewState state = engine.getMatViewStateStore().getViewState(viewToken());
        Assert.assertNotNull(state);
        return state;
    }

    private static TableToken viewToken() {
        return engine.verifyTableName("price_1h");
    }

    private void assertBackfillMaxTs(String expected) throws Exception {
        assertQuery("SELECT backfill_max_ts FROM materialized_views() WHERE view_name = 'price_1h'").noLeakCheck().noRandomAccess().returns(
                "backfill_max_ts\n" + expected + "\n"
        );
    }

    // IMMEDIATE PERIOD (LENGTH 1d DELAY 2h) with LIMIT 1h, built at D 08:00 (lastPeriodHi D 00:00), goes invalid at
    // D 10:00 while the base gets rows up to D+3 09:59. At D+3 10:00 the own floor is D+3 08:00 and the incomplete
    // period, of D+3 08:00, starts at D+3 00:00, but lastPeriodHi stays at D 00:00, which caps the floor: q at D+1 05:00
    // is refused. The exit statement makes the view valid and moves lastPeriodHi to D+3 00:00, with nothing to compute
    // above the own floor D+3 08:00 and below that period end; q is accepted then, and the period refresh at D+4 02:00
    // starts at D+3 00:00 and keeps it.
    private void assertInvalidPeriodViewCapsAtStaleLastPeriodHi(String exitSql) throws Exception {
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-09T12:00'), ('a', 2.0, '2024-09-10T03:00'), ('a', 3.0, '2024-09-10T09:59')");
            createPeriodView("IMMEDIATE PERIOD (LENGTH 1d DELAY 2h)");
            setLimitPastTheRule("1 HOUR", "IMMEDIATE PERIOD (LENGTH 1d DELAY 2h)");
            final MatViewState state = viewState();
            Assert.assertEquals(ts("2024-09-10T00:00:00"), state.getLastPeriodHi());
            setClock("2024-09-10T10:00:00");
            engine.getMatViewStateStore().enqueueInvalidate(viewToken(), "test invalidation");
            drainWalAndMatViewQueues();
            Assert.assertTrue(state.isInvalid());
            execute("INSERT INTO base_price VALUES ('a', 4.0, '2024-09-11T03:00'), ('a', 5.0, '2024-09-12T03:00'), ('a', 6.0, '2024-09-13T09:59')");
            drainWalAndMatViewQueues();

            setClock("2024-09-13T10:00:00");
            Assert.assertTrue(state.isInvalid());
            Assert.assertEquals(ts("2024-09-10T00:00:00"), state.getLastPeriodHi());
            assertBackfillMaxTs("2024-09-10T00:00:00.000000Z");
            assertBackfillRefused("q", "2024-09-11T05:00:00", "2024-09-11T05:00:00", "2024-09-11T06:00:00", "2024-09-10T00:00:00");

            execute(exitSql);
            drainWalAndMatViewQueues();
            Assert.assertFalse(state.isInvalid());
            Assert.assertEquals(ts("2024-09-13T00:00:00"), state.getLastPeriodHi());
            assertBackfillMaxTs("2024-09-13T00:00:00.000000Z");
            insertBackfill("q", "2024-09-11T05:00:00");
            drainWalQueue();

            setClock("2024-09-14T02:00:00");
            final LongList publishedFloors = new LongList();
            runPeriodRefresh(job -> job.setOnRunningRefreshFloorPublishedForTesting(() -> publishedFloors.add(state.getRunningRefreshFrozenBoundaryFloor())));
            Assert.assertEquals(1, publishedFloors.size());
            Assert.assertEquals(ts("2024-09-13T00:00:00"), publishedFloors.getQuick(0));
            Assert.assertEquals(ts("2024-09-14T00:00:00"), state.getLastPeriodHi());
            // days D to D+2 lie in the frozen zone of the short limit, which no refresh computed
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-09T12:00:00.000000Z
                    q\t99.0\t2024-09-11T05:00:00.000000Z
                    a\t6.0\t2024-09-13T09:00:00.000000Z
                    """);
            assertPeriodMatchesBase("2024-09-13T00:00:00", "2024-09-14T00:00:00");
        });
    }

    private void assertBackfillRefused(String sym, String ts, String bucketLo, String bucketHi, String floor) {
        assertRefused(managedZoneMessage(ts, bucketLo, bucketHi, floor), () -> insertBackfill(sym, ts));
    }

    // The view holds the base's own SAMPLE BY over [lo, hi), apart from backfill rows.
    private void assertPeriodMatchesBase(String lo, String hi) throws Exception {
        assertSqlCursors(
                "SELECT sym, last(price) AS price, ts FROM base_price WHERE ts >= '" + fmt(lo) + "' AND ts < '" + fmt(hi) + "' SAMPLE BY 1h",
                "SELECT sym, price, ts FROM price_1h WHERE ts >= '" + fmt(lo) + "' AND ts < '" + fmt(hi) + "' AND price <> 99.0"
        );
    }

    private void appendViewRow(WalWriter writer, String sym, String ts) {
        final TableWriter.Row row = writer.newRow(ts(ts));
        row.putSym(0, sym);
        row.putDouble(1, 99.0);
        row.append();
    }

    private void assertViewRows(String expected) throws Exception {
        assertQuery("price_1h ORDER BY ts, sym").timestamp("ts").noLeakCheck().expectSize().returns(replaceTs(expected));
    }

    private InsertOperation compileBackfillInsert(SqlCompiler compiler) throws Exception {
        bindVariableService.clear();
        bindVariableService.setStr("sym", "z");
        bindVariableService.setTimestamp("ts", 0);
        final CompiledQuery cq = compiler.compile("INSERT INTO price_1h VALUES (:sym, 99.0, :ts)", sqlExecutionContext);
        Assert.assertEquals(CompiledQuery.INSERT, cq.getType());
        return cq.popInsertOperation();
    }

    private void createBase(String rows) throws Exception {
        execute("CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("INSERT INTO base_price VALUES " + rows);
        drainWalQueue();
    }

    // A non-period IMMEDIATE view built at D 08:00 with LIMIT 24h; at D 09:00 its own floor is
    // min(D 07:59, D 09:00) - 24h = D-1 07:59 -> D-1 07:00. A base row at D-1 04:00 arrives under the limit and stays
    // out of the view, in the frozen zone.
    private void createLimitedNonPeriodView() throws Exception {
        createBase("('a', 1.0, '2024-09-08T12:00'), ('a', 2.0, '2024-09-09T03:00'), ('a', 3.0, '2024-09-10T07:59')");
        setClock("2024-09-10T08:00:00");
        execute("CREATE MATERIALIZED VIEW price_1h REFRESH IMMEDIATE AS (" + VIEW_SQL + ") PARTITION BY DAY");
        drainWalAndMatViewQueues();
        execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 24 HOURS");
        drainWalQueue();
        setClock("2024-09-10T09:00:00");
        execute("INSERT INTO base_price VALUES ('a', 6.0, '2024-09-09T04:00')");
        drainWalAndMatViewQueues();
        timerJob = new MatViewTimerJob(engine);
    }

    private void createNamedView(String name, String refresh, String limit) throws Exception {
        execute("CREATE MATERIALIZED VIEW " + name + " REFRESH " + refresh + " AS (" + VIEW_SQL + ") PARTITION BY DAY");
        drainWalAndMatViewQueues();
        execute("ALTER MATERIALIZED VIEW " + name + " SET REFRESH LIMIT " + limit);
        drainWalQueue();
    }

    // createLimitedNonPeriodView(), then b at D-1 05:00 (bucket end D-1 06:00) and c at D-2 05:00, below the base's
    // first row, accepted under the own floor D-1 07:00 and applied.
    private void createNonPeriodViewWithAppliedBackfill() throws Exception {
        createLimitedNonPeriodView();
        assertBackfillMaxTs("2024-09-09T07:00:00.000000Z");
        insertBackfill("b", "2024-09-09T05:00:00");
        insertBackfill("c", "2024-09-08T05:00:00");
        drainWalQueue();
    }

    // Creates the view at D 08:00 and runs its first build: lastPeriodHi D 00:00.
    private void createPeriodView(String refresh) throws Exception {
        setClock("2024-09-10T08:00:00");
        execute("CREATE MATERIALIZED VIEW price_1h REFRESH " + refresh + " AS (" + VIEW_SQL + ") PARTITION BY DAY");
        timerJob = new MatViewTimerJob(engine);
        tick();
    }

    // A non-period IMMEDIATE view without a limit, built at D 08:00 over base rows at D-2 12:00, D-1 03:00 and D 07:59,
    // moves to IMMEDIATE PERIOD (LENGTH 1d), which leaves lastPeriodHi unset, and the clock reads D 09:00: the period
    // refresh for the period that ends at D 00:00 starts at the base's first row, D-2 12:00.
    private void createUnlimitedPeriodView() throws Exception {
        createBase("('a', 1.0, '2024-09-08T12:00'), ('a', 2.0, '2024-09-09T03:00'), ('a', 3.0, '2024-09-10T07:59')");
        setClock("2024-09-10T08:00:00");
        execute("CREATE MATERIALIZED VIEW price_1h REFRESH IMMEDIATE AS (" + VIEW_SQL + ") PARTITION BY DAY");
        drainWalAndMatViewQueues();
        execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH IMMEDIATE PERIOD (LENGTH 1d)");
        drainWalQueue();
        Assert.assertEquals(Numbers.LONG_NULL, viewState().getLastPeriodHi());
        setClock("2024-09-10T09:00:00");
        timerJob = new MatViewTimerJob(engine);
    }

    private void executeBackfillInsert(InsertOperation insert, String sym, String ts) throws Exception {
        bindVariableService.setStr("sym", sym);
        bindVariableService.setTimestamp("ts", parseFloorPartialTimestamp(ts + ".000000Z"));
        insert.execute(sqlExecutionContext);
    }

    private String fmt(String ts) {
        return ts + (ColumnType.isTimestampMicro(timestampType.getTimestampType()) ? ".000000Z" : ".000000000Z");
    }

    private void insertBackfill(String sym, String ts) throws Exception {
        execute("INSERT INTO price_1h VALUES ('" + sym + "', 99.0, '" + ts + "')");
    }

    private String managedZoneMessage(String maxRowTs, String rowBucketLo, String rowBucketHi, String boundaryBucketFloor) {
        return "backfill row falls in or past the managed zone of materialized view [view=price_1h, maxRowTs=" + fmt(maxRowTs)
                + ", rowBucket=[" + fmt(rowBucketLo) + ", " + fmt(rowBucketHi) + "), boundaryBucketFloor="
                + fmt(boundaryBucketFloor) + "]; backfill bucket end must be at-or-before the boundary bucket floor";
    }

    private String replaceTs(String expected) {
        return ColumnType.isTimestampMicro(timestampType.getTimestampType()) ? expected : expected.replace(".000000Z", ".000000000Z");
    }

    // Stops the engine and starts another one on the same data directory, which loads the views from disk.
    private void restartEngine(RestartedEngineCheck check) throws Exception {
        engine.releaseInactive();
        engine.releaseAllWriters();
        try (
                CairoEngine restarted = new CairoEngine(configuration);
                SqlExecutionContext restartedContext = TestUtils.createSqlExecutionCtx(restarted)
        ) {
            restarted.load();
            restarted.buildViewGraphs();
            check.run(restarted, restartedContext);
        }
    }

    // Runs the period timer, then the queued refreshes on a job with the given seams, then the view's WAL.
    private void runPeriodRefresh(Consumer<MatViewRefreshJob> seams) {
        drainMatViewTimerQueue(timerJob);
        drainWalQueue();
        try (MatViewRefreshJob job = createMatViewRefreshJob()) {
            seams.accept(job);
            drainMatViewQueue(job);
        }
        drainWalQueue();
    }

    private void tick() {
        drainMatViewTimerQueue(timerJob);
        drainWalAndMatViewQueues();
    }

    private long ts(String ts) {
        return timestampType.getDriver().fromMicros(parseFloorPartialTimestamp(ts + ".000000Z"));
    }

    @FunctionalInterface
    private interface RestartedEngineCheck {
        void run(CairoEngine restarted, SqlExecutionContext context) throws Exception;
    }
}
