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
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.mv.MatViewBackfillValidator;
import io.questdb.cairo.mv.MatViewRefreshJob;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.mv.MatViewTimerJob;
import io.questdb.cairo.pool.PoolListener;
import io.questdb.cairo.sql.InsertOperation;
import io.questdb.cairo.wal.ApplyWal2TableJob;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.Job;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolConfiguration;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.FiberRuntimeState;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.TestTimestampType;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * A user backfill that the commit-time check accepted into a view with REFRESH LIMIT must survive every refresh
 * sequenced after it, until and after its transaction applies:
 * <ul>
 * <li>Group A: the boundary's anchor {@code min(max(base_ts), now)} moves back before the backfill applies (a base
 * partition drop, a TRUNCATE and reload, a clock step back, a restart, a base reader failure at the check). The check
 * records each accepted backfill in the view's accepted-backfill frontier, which refreshes fold into their boundary,
 * and the boot load seeds it from the view's unapplied WAL.</li>
 * <li>Group B: a refresh under REFRESH LIMIT runs while the anchor moves forward, during the first refresh under a new
 * or changed limit. The refresh publishes the floor it commits as the running refresh floor before it reads the
 * accepted-backfill frontier, and the check caps at it and reads it again after it records the backfill.</li>
 * <li>Group C: a refresh read its definition before ALTER ... SET REFRESH LIMIT added the view's first limit, so the
 * check, which reads the current definition, takes backfill while the refresh runs without a limit. A FULL publishes a
 * running floor below every row, 1970-01-01, before it reads the definition again, which decides its truncate, and
 * every refresh planned without a limit (incremental, period, and user REFRESH ... RANGE, which merged empty base
 * partition gaps) publishes the floor of its lowest bucket once it planned without a limit, then reads the definition
 * again and re-plans under a limit that appeared. A user RANGE that already read a REFRESH LIMIT keeps every gap
 * unmerged and publishes no floor.</li>
 * </ul>
 * Expected floors, frontiers and rows come from {@code floor(min(max(base_ts), now) - LIMIT)} on the view's bucket
 * grid and {@code safeBackfillAnchor(bucketEnd, LIMIT) = bucketEnd + LIMIT} (hours), worked out by hand in each test.
 * The view {@code price_1h} keeps one row per symbol and hour; backfill rows carry the price 99.0.
 */
@RunWith(Parameterized.class)
public class MatViewBackfillRefreshRaceTest extends AbstractCairoTest {
    // the view of createBuiltViewWithNewBaseRows() after an incremental refresh that met the ALTER and the backfills of
    // backfillAroundIncrementalFloor() at its first batch commit
    private static final String ROWS_AFTER_UNLIMITED_INCREMENTAL = """
            sym\tprice\tts
            o\t99.0\t2024-09-10T06:20:00.000000Z
            a\t1.0\t2024-09-10T08:00:00.000000Z
            f\t99.0\t2024-09-10T08:20:00.000000Z
            a\t5.0\t2024-09-10T09:00:00.000000Z
            a\t6.0\t2024-09-10T12:00:00.000000Z
            a\t3.0\t2024-09-10T14:00:00.000000Z
            """;
    private static final String VIEW_SQL = "SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h";
    private final TestTimestampType timestampType;

    public MatViewBackfillRefreshRaceTest(TestTimestampType timestampType) {
        this.timestampType = timestampType;
    }

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> params() {
        return Arrays.asList(new Object[][]{
                {TestTimestampType.MICRO}, {TestTimestampType.NANO}
        });
    }

    @Override
    @Before
    public void setUp() {
        super.setUp();
        // ALTER MATERIALIZED VIEW ... SUSPEND WAL holds a backfill unapplied
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
    }

    @Test
    public void testAcceptedFrontierChangesNothingWithoutRetreat() throws Exception {
        // Guard: while the anchor does not move back, an accepted backfill's frontier sits at or below every
        // refresh's own boundary, so folding it changes no range. Passes before the change as well.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:30'), ('a', 2.0, '2024-09-10T11:00')");
            createView();
            setRefreshLimit("1 HOUR");
            // floor: min(11:00, 11:30) - 1h = 10:00
            setClock("2024-09-10T11:30:00");
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();
            // bucket [09:00, 10:00) ends at the floor; frontier 10:00 + 1h = 11:00
            insertBackfill("b", "2024-09-10T09:20:00");
            Assert.assertEquals(ts("2024-09-10T11:00:00"), viewState().getAcceptedBackfillFrontier());
            drainWalQueue();
            execute("INSERT INTO base_price VALUES ('a', 3.0, '2024-09-10T12:30')");
            drainWalQueue();
            // boundary min(12:30, 13:00) - 1h = 11:30 above the frontier's 10:00
            setClock("2024-09-10T13:00:00");
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainWalAndMatViewQueues();
            assertManagedZoneMatchesBase("2024-09-10T11:00:00");
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();
            assertManagedZoneMatchesBase("2024-09-10T11:00:00");
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-10T09:20:00.000000Z
                    a\t1.0\t2024-09-10T10:00:00.000000Z
                    a\t2.0\t2024-09-10T11:00:00.000000Z
                    a\t3.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testBackfillCheckOpensNoExtraBaseReader() throws Exception {
        // The check and the refresh read the running refresh floor and the accepted-backfill frontier from memory:
        // 100 accepted commits on one writer over an unchanged base open the base reader once (the validator's
        // cache), with or without a running refresh floor, and a refresh run opens it once with both in play.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:30'), ('a', 2.0, '2024-09-10T11:00')");
            createView();
            setRefreshLimit("1 HOUR");
            setClock("2024-09-10T11:30:00");
            final TableToken baseToken = engine.verifyTableName("base_price");
            final AtomicInteger baseReaderGets = new AtomicInteger();
            final PoolListener previousListener = engine.getPoolListener();
            engine.setPoolListener((factoryType, thread, tableToken, event, segment, position) -> {
                if (factoryType == PoolListener.SRC_READER && event == PoolListener.EV_GET && baseToken.equals(tableToken)) {
                    baseReaderGets.incrementAndGet();
                }
            });
            try {
                // floor 10:00: rows in the 09:00 bucket are accepted
                commitBackfillRows(100);
                Assert.assertEquals(1, baseReaderGets.get());

                final MatViewState state = viewState();
                Assert.assertTrue(state.tryLock());
                try {
                    state.setRunningRefreshFrozenBoundaryFloor(ts("2024-09-10T10:00:00"));
                    // a fresh writer, so a fresh validator cache
                    engine.releaseAllWalWriters();
                    engine.releaseAllViewWalWriters();
                    baseReaderGets.set(0);
                    commitBackfillRows(100);
                    Assert.assertEquals(1, baseReaderGets.get());
                } finally {
                    state.unlock();
                }

                baseReaderGets.set(0);
                final LongList publishedFloors = new LongList();
                runRefresh("REFRESH MATERIALIZED VIEW price_1h FULL", job ->
                        job.setOnRunningRefreshFloorPublishedForTesting(() -> publishedFloors.add(state.getRunningRefreshFrozenBoundaryFloor()))
                );
                Assert.assertEquals(1, publishedFloors.size());
                Assert.assertEquals(ts("2024-09-10T10:00:00"), publishedFloors.getQuick(0));
                Assert.assertEquals(ts("2024-09-10T11:00:00"), state.getAcceptedBackfillFrontier());
                Assert.assertEquals(1, baseReaderGets.get());
            } finally {
                engine.setPoolListener(previousListener);
            }
        });
    }

    @Test
    public void testBackfillSurvivesBaseReaderFailureAtCheck() throws Exception {
        // The check cannot open the base reader and anchors on the clock: floor 14:30 - 1h = 13:00, so 11:20 is
        // accepted. The base's newest row is 11:00, so a refresh anchors at 11:00 and would replace from 10:00; the
        // accepted frontier 13:00 keeps its boundary at 12:00, past the base's newest row.
        final AtomicBoolean isBaseOpenFailing = new AtomicBoolean();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (isBaseOpenFailing.get() && Utf8s.containsAscii(name, "base_price") && Utf8s.endsWithAscii(name, "_txn")) {
                    return -1;
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            createBase("('a', 1.0, '2024-09-10T10:30'), ('a', 2.0, '2024-09-10T11:00')");
            createView();
            setRefreshLimit("1 HOUR");
            setClock("2024-09-10T14:30:00");
            engine.releaseAllReaders();
            final LogCapture logCapture = new LogCapture();
            logCapture.start();
            try {
                isBaseOpenFailing.set(true);
                try {
                    insertBackfill("b", "2024-09-10T11:20:00");
                } finally {
                    isBaseOpenFailing.set(false);
                }
                logCapture.drain();
                Assert.assertEquals(1, logCapture.countLoggedRE("mat view backfill boundary falling back to wall clock; base reader unavailable \\[view=price_1h~\\d+, base=base_price~\\d+"));
            } finally {
                logCapture.stop();
            }
            Assert.assertEquals(ts("2024-09-10T13:00:00"), viewState().getAcceptedBackfillFrontier());
            // the FULL runs before the backfill applies
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainMatViewQueue(engine);
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-10T11:20:00.000000Z
                    """);
        });
    }

    @Test
    public void testBackfillSurvivesBaseRetreatBeforeApply() throws Exception {
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:30'), ('a', 2.0, '2024-09-10T11:00'), ('a', 3.0, '2024-09-11T05:00')");
            createView();
            setRefreshLimit("1 HOUR");
            setClock("2024-09-11T06:00:00");
            execute("ALTER MATERIALIZED VIEW price_1h SUSPEND WAL");
            // floor: min(09-11T05:00, 09-11T06:00) - 1h = 09-11T04:00
            insertBackfill("b", "2024-09-10T11:20:00");
            final MatViewState state = viewState();
            // bucket end 12:00 + 1h
            Assert.assertEquals(ts("2024-09-10T13:00:00"), state.getAcceptedBackfillFrontier());
            Assert.assertEquals(Long.MIN_VALUE, state.getBackfillFrontier());
            execute("ALTER TABLE base_price DROP PARTITION LIST '2024-09-11'");
            drainWalQueue();
            // The FULL anchors on max(base_ts) 11:00 and publishes the floor 10:00. The frontier lifts its boundary
            // to 13:00 - 1h = 12:00, past the base's newest row: no bucket to replace, and the floor is cleared.
            final LongList publishedFloors = new LongList();
            final AtomicLong floorBeforeUnlock = new AtomicLong();
            runRefresh("REFRESH MATERIALIZED VIEW price_1h FULL", job -> {
                job.setOnRunningRefreshFloorPublishedForTesting(() -> publishedFloors.add(state.getRunningRefreshFrozenBoundaryFloor()));
                state.setOnBeforeUnlockForTesting(() -> floorBeforeUnlock.set(state.getRunningRefreshFrozenBoundaryFloor()));
            });
            Assert.assertEquals(1, publishedFloors.size());
            Assert.assertEquals(ts("2024-09-10T10:00:00"), publishedFloors.getQuick(0));
            Assert.assertEquals(Numbers.LONG_NULL, floorBeforeUnlock.get());
            Assert.assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
            drainWalQueue();
            Assert.assertEquals(ts("2024-09-10T13:00:00"), state.getBackfillFrontier());
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-10T11:20:00.000000Z
                    """);
        });
    }

    @Test
    public void testBackfillSurvivesBaseRetreatDuringApplyLag() throws Exception {
        // As the test above, without SUSPEND WAL: only the base's WAL applies before the refresh.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:30'), ('a', 2.0, '2024-09-10T11:00'), ('a', 3.0, '2024-09-11T05:00')");
            createView();
            setRefreshLimit("1 HOUR");
            setClock("2024-09-11T06:00:00");
            insertBackfill("b", "2024-09-10T11:20:00");
            execute("ALTER TABLE base_price DROP PARTITION LIST '2024-09-11'");
            applyBaseWalOnly();
            final MatViewState state = viewState();
            Assert.assertEquals(Long.MIN_VALUE, state.getBackfillFrontier());
            Assert.assertEquals(ts("2024-09-10T13:00:00"), state.getAcceptedBackfillFrontier());
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainMatViewQueue(engine);
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-10T11:20:00.000000Z
                    """);
        });
    }

    @Test
    public void testBackfillSurvivesClockRetreatBeforeApply() throws Exception {
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:30'), ('a', 2.0, '2024-09-10T11:00'), ('a', 3.0, '2024-09-10T20:00')");
            createView();
            setRefreshLimit("1 HOUR");
            // floor: min(20:00, 14:30) - 1h = 13:30 -> 13:00
            setClock("2024-09-10T14:30:00");
            execute("ALTER MATERIALIZED VIEW price_1h SUSPEND WAL");
            insertBackfill("b", "2024-09-10T11:20:00");
            Assert.assertEquals(ts("2024-09-10T13:00:00"), viewState().getAcceptedBackfillFrontier());
            // The FULL anchors on the clock 11:30: boundary 10:30, floor 10:00, which it stages and commits. The
            // frontier lifts its range to 12:00, so the 10:00 and 11:00 buckets stay as they are.
            setClock("2024-09-10T11:30:00");
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainMatViewQueue(engine);
            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-10T11:20:00.000000Z
                    a\t3.0\t2024-09-10T20:00:00.000000Z
                    """);
            // the committed floor is the one staged before the frontier's fold, never the frontier's
            Assert.assertEquals(ts("2024-09-10T10:00:00"), viewState().getLastRefreshFrozenBoundaryFloor());
            Assert.assertEquals(1, viewState().getLastRefreshFrozenBoundaryLimitHoursOrMonths());
        });
    }

    @Test
    public void testBackfillSurvivesEmptyBaseThenOlderRows() throws Exception {
        assertMemoryLeak(() -> {
            createBase(null);
            createView();
            setRefreshLimit("1 HOUR");
            // empty base: the check anchors on the clock, floor 14:30 - 1h = 13:30 -> 13:00
            setClock("2024-09-10T14:30:00");
            execute("ALTER MATERIALIZED VIEW price_1h SUSPEND WAL");
            insertBackfill("b", "2024-09-10T11:20:00");
            Assert.assertEquals(ts("2024-09-10T13:00:00"), viewState().getAcceptedBackfillFrontier());
            execute("INSERT INTO base_price VALUES ('a', 1.0, '2024-09-10T10:30'), ('a', 2.0, '2024-09-10T11:00')");
            drainWalQueue();
            // the FULL anchors on 11:00; the frontier lifts its boundary to 12:00, past the base's newest row
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainMatViewQueue(engine);
            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-10T11:20:00.000000Z
                    """);
        });
    }

    @Test
    public void testBackfillSurvivesIncrementalRefreshAfterRetreat() throws Exception {
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:30'), ('a', 2.0, '2024-09-10T11:00'), ('a', 3.0, '2024-09-10T20:00')");
            createView();
            // a FULL without a limit commits no floor
            setClock("2024-09-10T14:30:00");
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();
            setRefreshLimit("1 HOUR");
            execute("ALTER MATERIALIZED VIEW price_1h SUSPEND WAL");
            // floor: min(20:00, 14:30) - 1h = 13:30 -> 13:00
            insertBackfill("b", "2024-09-10T11:20:00");
            setClock("2024-09-10T11:30:00");
            execute("INSERT INTO base_price VALUES ('a', 4.0, '2024-09-10T11:40')");
            drainWalQueue();
            // The txn interval [11:40, 11:40] sits in the 11:00 bucket, above the refresh's own boundary 10:30;
            // the frontier 13:00 lifts it to 12:00, which leaves no interval to replace.
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainMatViewQueue(engine);
            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-10T10:00:00.000000Z
                    a\t2.0\t2024-09-10T11:00:00.000000Z
                    b\t99.0\t2024-09-10T11:20:00.000000Z
                    a\t3.0\t2024-09-10T20:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testBackfillSurvivesRestartBeforeApply() throws Exception {
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:30'), ('a', 2.0, '2024-09-10T11:00'), ('a', 3.0, '2024-09-11T05:00')");
            createView();
            setRefreshLimit("1 HOUR");
            setClock("2024-09-11T06:00:00");
            execute("ALTER MATERIALIZED VIEW price_1h SUSPEND WAL");
            insertBackfill("b", "2024-09-10T11:20:00");
            execute("ALTER TABLE base_price DROP PARTITION LIST '2024-09-11'");
            drainWalQueue();
            restartEngine((restarted, context) -> {
                final MatViewState state = restartedViewState(restarted);
                // seeded by the boot load from the unapplied backfill; nothing applied it
                Assert.assertEquals(ts("2024-09-10T13:00:00"), state.getAcceptedBackfillFrontier());
                Assert.assertEquals(Long.MIN_VALUE, state.getBackfillFrontier());
                restarted.execute("REFRESH MATERIALIZED VIEW price_1h FULL", context);
                drainMatViewQueue(restarted);
                restarted.execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL", context);
                drainWalQueue(restarted);
                assertQuery("price_1h ORDER BY ts, sym").withEngine(restarted).withContext(context).timestamp("ts").noLeakCheck().expectSize().returns(replaceTs("""
                        sym\tprice\tts
                        b\t99.0\t2024-09-10T11:20:00.000000Z
                        """));
            });
        });
    }

    @Test
    public void testBackfillSurvivesShrunkLimitAndClockRetreat() throws Exception {
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:30'), ('a', 2.0, '2024-09-10T11:00'), ('a', 3.0, '2024-09-10T20:00')");
            createView();
            setRefreshLimit("3 HOURS");
            // under 3h: min(20:00, 14:30) - 3h = 11:30, committed floor 11:00
            setClock("2024-09-10T14:30:00");
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();
            setRefreshLimit("1 HOUR");
            execute("ALTER MATERIALIZED VIEW price_1h SUSPEND WAL");
            // min(own 13:00, committed 11:00) = 11:00: bucket [10:00, 11:00) ends at it; frontier 11:00 + 1h = 12:00
            insertBackfill("b", "2024-09-10T10:20:00");
            Assert.assertEquals(ts("2024-09-10T12:00:00"), viewState().getAcceptedBackfillFrontier());
            // The 1h FULL ignores the 3h floor and anchors on the clock 10:50: boundary 09:50, floor 09:00. The
            // frontier lifts its boundary to 11:00.
            setClock("2024-09-10T10:50:00");
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainMatViewQueue(engine);
            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-10T10:20:00.000000Z
                    a\t2.0\t2024-09-10T11:00:00.000000Z
                    a\t3.0\t2024-09-10T20:00:00.000000Z
                    """);
            Assert.assertEquals(ts("2024-09-10T09:00:00"), viewState().getLastRefreshFrozenBoundaryFloor());
        });
    }

    @Test
    public void testBackfillSurvivesTruncateThenOlderRows() throws Exception {
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:30'), ('a', 2.0, '2024-09-10T11:00'), ('a', 3.0, '2024-09-10T20:00')");
            createView();
            setRefreshLimit("1 HOUR");
            execute("TRUNCATE TABLE base_price");
            drainWalQueue();
            // empty base: the check anchors on the clock, floor 13:00
            setClock("2024-09-10T14:30:00");
            execute("ALTER MATERIALIZED VIEW price_1h SUSPEND WAL");
            insertBackfill("b", "2024-09-10T11:20:00");
            execute("INSERT INTO base_price VALUES ('a', 1.0, '2024-09-10T10:30'), ('a', 2.0, '2024-09-10T11:00')");
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainMatViewQueue(engine);
            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-10T11:20:00.000000Z
                    """);
        });
    }

    @Test
    public void testBootSeedNeedsFrozenZone() throws Exception {
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:30'), ('a', 2.0, '2024-09-10T11:00'), ('a', 3.0, '2024-09-10T20:00')");
            createView();
            setRefreshLimit("1 HOUR");
            setClock("2024-09-10T14:30:00");
            // unapplied: no WAL drain from here on
            insertBackfill("b", "2024-09-10T11:20:00");
            // the removal of the limit is sequenced but not applied: the boot definition keeps the limit, and so do
            // the refreshes until it applies, so the boot load seeds the frontier
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 0 HOUR");
            restartEngine((restarted, context) -> {
                final MatViewState state = restartedViewState(restarted);
                Assert.assertEquals(1, state.getViewDefinition().getRefreshLimitHoursOrMonths());
                Assert.assertEquals(ts("2024-09-10T13:00:00"), state.getAcceptedBackfillFrontier());
            });
            // with the wall-clock escape hatch on there is no frozen zone, and no refresh folds the frontier
            setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_LIMIT_WALL_CLOCK_ENABLED, "true");
            restartEngine((restarted, context) -> {
                final MatViewState state = restartedViewState(restarted);
                Assert.assertEquals(Long.MIN_VALUE, state.getAcceptedBackfillFrontier());
            });
        });
    }

    @Test
    public void testBootSeedOnTimeZoneGrid() throws Exception {
        // The boot load seeds the frontier on the view's local-day grid: the backfill's Berlin day ends at
        // 09-10T22:00Z, not at the UTC midnight 09-11T00:00Z, and the frontier is that end plus 24h.
        assertTimeZoneGridAcceptedFrontier(
                "('a', 1.0, '2024-09-10T10:00'), ('a', 2.0, '2024-09-12T10:00')",
                "2024-09-12T12:00:00",
                "2024-09-10T05:00",
                "2024-09-12",
                "2024-09-11T22:00:00",
                true
        );
    }

    @Test
    public void testBootSeedReadsUserRowsAbovePendingDefinitionOnly() throws Exception {
        // The view's WAL holds, oldest first, unapplied: a backfill at 11:20 (frontier 13:00), a definition event, a
        // backfill at 09:20 (frontier 11:00), a refresh commit and a range replace commit. The boot load reads newest
        // first down to the definition event: it seeds the 09:20 backfill only, skips the refresh commits, and records
        // the pending definition. Every refresh waits for that definition, which applies after the 11:20 backfill.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:30'), ('a', 2.0, '2024-09-10T11:00'), ('a', 3.0, '2024-09-10T20:00')");
            createView();
            setRefreshLimit("1 HOUR");
            setClock("2024-09-10T14:30:00");
            final long definitionSeqTxn = appendBackfillsAroundDefinition();
            restartEngine((restarted, context) -> {
                final MatViewState state = restartedViewState(restarted);
                Assert.assertEquals(ts("2024-09-10T11:00:00"), state.getAcceptedBackfillFrontier());
                Assert.assertEquals(definitionSeqTxn, state.getPendingDefinitionSeqTxn());
                Assert.assertEquals(Long.MIN_VALUE, state.getBackfillFrontier());
                drainWalQueue(restarted);
                // the apply covers both backfills, the 11:20 one included
                Assert.assertEquals(ts("2024-09-10T13:00:00"), state.getBackfillFrontier());
            });
        });
    }

    @Test
    public void testBootSeedSkipsBackfillSequencedAfterLimitRemoval() throws Exception {
        // The check accepts a backfill under the limit, and the removal of the limit applies before the backfill is
        // sequenced. A restart then loads a definition without a limit and an unapplied backfill above it: without a
        // frozen zone no refresh folds the frontier, so the boot load seeds none.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:30'), ('a', 2.0, '2024-09-10T11:00'), ('a', 3.0, '2024-09-10T20:00')");
            createView();
            setRefreshLimit("1 HOUR");
            setClock("2024-09-10T14:30:00");
            final TableToken viewToken = viewToken();
            try (WalWriter writer = engine.getWalWriter(viewToken)) {
                final MatViewBackfillValidator validator = new MatViewBackfillValidator(engine, viewToken);
                validator.setOnBackfillCheckedForTesting(() -> TestUtils.unchecked(() -> setRefreshLimit("0 HOUR")));
                writer.setPreCommitValidator(validator);
                appendViewRow(writer, "b", "2024-09-10T11:20:00");
                writer.commit();
            }
            Assert.assertEquals(ts("2024-09-10T13:00:00"), viewState().getAcceptedBackfillFrontier());
            restartEngine((restarted, context) -> {
                final MatViewState state = restartedViewState(restarted);
                Assert.assertEquals(0, state.getViewDefinition().getRefreshLimitHoursOrMonths());
                Assert.assertEquals(Long.MIN_VALUE, state.getAcceptedBackfillFrontier());
            });
        });
    }

    @Test
    public void testBootSeedSkipsUnreadableDataRecord() throws Exception {
        // The view's WAL holds, oldest first, unapplied, each in a segment of its own: a definition event, a backfill
        // at 09:20 (frontier 11:00) and a backfill at 11:40 (frontier 13:00) whose event file is gone. The boot load
        // cannot read the newest record, which seeds nothing and is logged, and still seeds the 09:20 backfill.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:30'), ('a', 2.0, '2024-09-10T11:00'), ('a', 3.0, '2024-09-10T20:00')");
            createView();
            setRefreshLimit("1 HOUR");
            setClock("2024-09-10T14:30:00");
            final TableToken viewToken = viewToken();
            final long definitionSeqTxn;
            final int walId;
            final int unreadableSegmentId;
            try (WalWriter writer = engine.getWalWriter(viewToken)) {
                writer.rollSegment();
                definitionSeqTxn = writer.appendMatViewDefinition("base_price", VIEW_SQL, false, MatViewState.BASE_TABLE_ID_UNKNOWN, 0);
                writer.rollSegment();
                appendViewRow(writer, "c", "2024-09-10T09:20:00");
                writer.commit();
                writer.rollSegment();
                appendViewRow(writer, "b", "2024-09-10T11:40:00");
                writer.commit();
                walId = writer.getWalId();
                unreadableSegmentId = writer.getSegmentId();
            }
            final long unreadableSeqTxn = engine.getTableSequencerAPI().lastTxn(viewToken);
            Assert.assertEquals(definitionSeqTxn + 2, unreadableSeqTxn);
            Assert.assertEquals(ts("2024-09-10T13:00:00"), viewState().getAcceptedBackfillFrontier());
            try (Path path = new Path()) {
                path.of(configuration.getDbRoot()).concat(viewToken).concat(WalUtils.WAL_NAME_BASE).put(walId)
                        .slash().put(unreadableSegmentId).concat(WalUtils.EVENT_FILE_NAME);
                Assert.assertTrue(configuration.getFilesFacade().removeQuiet(path.$()));
            }
            final LogCapture logCapture = new LogCapture();
            logCapture.start();
            try {
                restartEngine((restarted, context) -> {
                    logCapture.drain();
                    Assert.assertEquals(1, logCapture.countLoggedRE(
                            "could not read materialized view WAL transaction, it counts as no pending definition, and at boot as a pending REFRESH LIMIT \\[view=price_1h~\\d+, seqTxn=" + unreadableSeqTxn + "\\]"
                    ));
                    final MatViewState state = restartedViewState(restarted);
                    Assert.assertEquals(ts("2024-09-10T11:00:00"), state.getAcceptedBackfillFrontier());
                    Assert.assertEquals(definitionSeqTxn, state.getPendingDefinitionSeqTxn());
                });
            } finally {
                logCapture.stop();
            }
        });
    }

    @Test
    public void testBootSeedUnderMonthsLimit() throws Exception {
        // The boot load seeds the frontier under the 2-month limit, a negative limitHoursOrMonths: the month-end
        // bucket's anchor 10-01, as the check records it.
        assertMonthsLimitAcceptedFrontierKeepsMonthEndBucket(true);
    }

    @Test
    public void testDependentImmediateRefreshRefusesRowAboveRunningFloor() throws Exception {
        oneBucketPerCommit();
        assertMemoryLeak(() -> {
            createBase("('a', 0.5, '2024-09-10T08:10')");
            setClock("2024-09-10T08:30:00");
            execute("CREATE MATERIALIZED VIEW price_1h AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalAndMatViewQueues();
            setRefreshLimit("1 HOUR");
            execute("INSERT INTO base_price VALUES ('a', 1.0, '2024-09-10T10:40'), ('a', 2.0, '2024-09-10T11:40')");
            // The IMMEDIATE refresh of the base commit replaces [10:00, 12:00), its first refresh under the limit:
            // floor min(11:40, 11:50) - 1h = 10:40 -> 10:00.
            setClock("2024-09-10T11:50:00");
            drainWalQueue();
            final MatViewState state = viewState();
            final AtomicInteger batches = new AtomicInteger();
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            try (MatViewRefreshJob job = createMatViewRefreshJob()) {
                job.setOnBatchCommittedForTesting(guarded(seamFailure, () -> {
                    if (batches.getAndIncrement() == 0) {
                        Assert.assertEquals(ts("2024-09-10T10:00:00"), state.getRunningRefreshFrozenBoundaryFloor());
                        advanceBaseAndClockDuringRun();
                        assertBackfillRefused("b", "2024-09-10T11:20:00", "2024-09-10T11:00:00", "2024-09-10T12:00:00", "2024-09-10T10:00:00");
                        insertBackfill("c", "2024-09-10T09:20:00");
                    }
                }));
                drainMatViewQueue(job);
            }
            rethrow(seamFailure);
            drainWalAndMatViewQueues();
            assertViewRows("""
                    sym\tprice\tts
                    a\t0.5\t2024-09-10T08:00:00.000000Z
                    c\t99.0\t2024-09-10T09:20:00.000000Z
                    a\t1.0\t2024-09-10T10:00:00.000000Z
                    a\t2.0\t2024-09-10T11:00:00.000000Z
                    a\t7.0\t2024-09-10T14:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testDependentImmediateUnlimitedRefreshRefusesBackfillInItsRange() throws Exception {
        // The IMMEDIATE refresh of a base commit, on a view without a limit, replaces from 09:00, the bucket of the
        // commit's first row. The ALTER applies at its first batch commit: 12:20, in the bucket it replaces next, and
        // 10:20 are refused at 09:00 though the own floor is min(14:00, 14:30) - 1h = 13:00; 08:20, whose bucket ends
        // at the floor, and 06:20 are accepted. Before the change the check accepted 12:20, and the refresh deleted it.
        oneBucketPerCommit();
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T08:30'), ('a', 3.0, '2024-09-10T14:00')");
            setClock("2024-09-10T14:30:00");
            execute("CREATE MATERIALIZED VIEW price_1h AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalAndMatViewQueues();
            execute("INSERT INTO base_price VALUES ('a', 5.0, '2024-09-10T09:30'), ('a', 6.0, '2024-09-10T12:30')");
            drainWalQueue();
            final MatViewState state = viewState();
            final AtomicInteger batches = new AtomicInteger();
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            try (MatViewRefreshJob job = createMatViewRefreshJob()) {
                job.setOnBatchCommittedForTesting(guarded(seamFailure, () -> {
                    if (batches.getAndIncrement() == 0) {
                        setRefreshLimit("1 HOUR");
                        backfillAroundIncrementalFloor();
                        Assert.assertEquals(ts("2024-09-10T09:00:00"), state.getRunningRefreshFrozenBoundaryFloor());
                    }
                }));
                drainMatViewQueue(job);
            }
            rethrow(seamFailure);
            Assert.assertEquals(1, batches.get());
            drainWalAndMatViewQueues();
            assertViewRows(ROWS_AFTER_UNLIMITED_INCREMENTAL);
        });
    }

    @Test
    public void testEmptyBasePublishesNothing() throws Exception {
        // A refresh over an empty base has no bucket to replace and publishes no floor: the check keeps its own
        // floor, 14:3x - 1h = 13:3x -> 13:00, during every run, for INCREMENTAL, FULL and timer refreshes.
        // Keep the refresh intervals update timer out of the way: each timer tick enqueues one incremental refresh.
        setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_INTERVALS_UPDATE_PERIOD, "1h");
        assertMemoryLeak(() -> {
            createBase(null);
            createView();
            setRefreshLimit("1 HOUR");
            setClock("2024-09-10T14:30:00");
            execute("CREATE MATERIALIZED VIEW price_timer REFRESH EVERY 1m DEFERRED START '2024-09-10T14:30:00.000000Z' AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalQueue();
            execute("ALTER MATERIALIZED VIEW price_timer SET REFRESH LIMIT 1 HOUR");
            drainWalQueue();
            final AtomicInteger publications = new AtomicInteger();
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            final AtomicInteger runs = new AtomicInteger();
            for (String refreshSql : new String[]{"REFRESH MATERIALIZED VIEW price_1h INCREMENTAL", "REFRESH MATERIALIZED VIEW price_1h FULL"}) {
                execute(refreshSql);
                try (MatViewRefreshJob job = createMatViewRefreshJob()) {
                    countPublications(job, publications);
                    armInsertBeforeUnlock("price_1h", runs, seamFailure);
                    drainMatViewQueue(job);
                }
                rethrow(seamFailure);
            }
            Assert.assertEquals(2, runs.get());
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            for (int i = 0; i < 3; i++) {
                setClock("2024-09-10T14:3" + i + ":00");
                drainMatViewTimerQueue(timerJob);
                try (MatViewRefreshJob job = createMatViewRefreshJob()) {
                    countPublications(job, publications);
                    armInsertBeforeUnlock("price_timer", runs, seamFailure);
                    drainMatViewQueue(job);
                }
                rethrow(seamFailure);
            }
            Assert.assertEquals(5, runs.get());
            Assert.assertEquals(0, publications.get());
            drainWalQueue();
            assertQuery("SELECT view_name, backfill_max_ts FROM materialized_views() ORDER BY view_name").noLeakCheck().returns("""
                    view_name\tbackfill_max_ts
                    price_1h\t2024-09-10T13:00:00.000000Z
                    price_timer\t2024-09-10T13:00:00.000000Z
                    """);
            assertQuery("SELECT sym, ts FROM price_1h UNION ALL SELECT sym, ts FROM price_timer ORDER BY sym").noLeakCheck().expectSize().returns(replaceTs("""
                    sym\tts
                    b0\t2024-09-10T11:20:00.000000Z
                    b1\t2024-09-10T11:20:00.000000Z
                    b2\t2024-09-10T11:20:00.000000Z
                    b3\t2024-09-10T11:20:00.000000Z
                    b4\t2024-09-10T11:20:00.000000Z
                    """));
        });
    }

    @Test
    public void testFailedCommitOverPinLastsUntilRestart() throws Exception {
        // A commit that passed the check and was never sequenced keeps its frontier until the restart: the next FULL
        // starts at that row's bucket end, 12:00, instead of its own 10:00. The frontier is never persisted, and the
        // committed floor is the refresh's own, so after a restart the FULL recomputes the 10:00 and 11:00 buckets.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:30'), ('a', 2.0, '2024-09-10T11:00'), ('a', 3.0, '2024-09-10T20:00')");
            createView();
            setRefreshLimit("1 HOUR");
            setClock("2024-09-10T14:30:00");
            final long viewSeqTxn = engine.getTableSequencerAPI().lastTxn(viewToken());
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                appendViewRow(writer, "b", "2024-09-10T11:20:00");
                writer.prepareCommit();
                Assert.assertTrue(writer.isCommitPrepared());
            }
            // the close abandoned the prepared commit, which nothing sequenced
            Assert.assertEquals(viewSeqTxn, engine.getTableSequencerAPI().lastTxn(viewToken()));
            Assert.assertEquals(ts("2024-09-10T13:00:00"), viewState().getAcceptedBackfillFrontier());
            setClock("2024-09-10T11:30:00");
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();
            assertViewRows("""
                    sym\tprice\tts
                    a\t3.0\t2024-09-10T20:00:00.000000Z
                    """);
            Assert.assertEquals(ts("2024-09-10T10:00:00"), viewState().getLastRefreshFrozenBoundaryFloor());
            restartEngine((restarted, context) -> {
                final MatViewState state = restartedViewState(restarted);
                Assert.assertEquals(Long.MIN_VALUE, state.getAcceptedBackfillFrontier());
                Assert.assertEquals(ts("2024-09-10T10:00:00"), state.getLastRefreshFrozenBoundaryFloor());
                restarted.execute("REFRESH MATERIALIZED VIEW price_1h FULL", context);
                drainWalAndMatViewQueues(restarted);
                assertQuery("price_1h ORDER BY ts, sym").withEngine(restarted).withContext(context).timestamp("ts").noLeakCheck().expectSize().returns(replaceTs("""
                        sym\tprice\tts
                        a\t1.0\t2024-09-10T10:00:00.000000Z
                        a\t2.0\t2024-09-10T11:00:00.000000Z
                        a\t3.0\t2024-09-10T20:00:00.000000Z
                        """));
                TestUtils.assertSqlCursors(restarted, context, VIEW_SQL, "price_1h", LOG);
            });
        });
    }

    @Test
    public void testFiberRefreshFoldsAcceptedFrontier() throws Exception {
        // A refresh on a fiber runs on the fiber host's executor, which folds the accepted frontier as a worker does:
        // after the base retreat the FULL anchors on 11:00 and publishes 10:00, and the frontier 13:00 lifts its
        // boundary to 12:00, past the base's newest row, so it replaces nothing and clears its floor before its unlock.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:30'), ('a', 2.0, '2024-09-10T11:00'), ('a', 3.0, '2024-09-11T05:00')");
            createView();
            setRefreshLimit("1 HOUR");
            setClock("2024-09-11T06:00:00");
            insertBackfill("b", "2024-09-10T11:20:00");
            execute("ALTER TABLE base_price DROP PARTITION LIST '2024-09-11'");
            applyBaseWalOnly();
            // the base change's own refresh tasks run first, on a worker
            drainMatViewQueue(engine);
            final MatViewState state = viewState();
            final AtomicLong floorBeforeUnlock = new AtomicLong(0);
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            state.setOnBeforeUnlockForTesting(() -> floorBeforeUnlock.set(state.getRunningRefreshFrozenBoundaryFloor()));
            runOnFiber();
            Assert.assertEquals(Numbers.LONG_NULL, floorBeforeUnlock.get());
            // the FULL ran and committed the base txn of its snapshot, with no rows
            Assert.assertEquals(engine.getTableSequencerAPI().lastTxn(engine.verifyTableName("base_price")), state.getLastRefreshBaseTxn());
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-10T11:20:00.000000Z
                    """);
        });
    }

    @Test
    public void testFiberRefreshHoldsRunningFloorToUnlock() throws Exception {
        // A first build on a fiber publishes its floor min(11:00, 11:30) - 1h = 10:00, holds it across its batches to
        // its unlock, and the unlock clears it.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:30'), ('a', 2.0, '2024-09-10T11:00')");
            createView();
            setRefreshLimit("1 HOUR");
            setClock("2024-09-10T11:30:00");
            final MatViewState state = viewState();
            final AtomicLong floorBeforeUnlock = new AtomicLong(0);
            drainMatViewQueue(engine);
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            state.setOnBeforeUnlockForTesting(() -> floorBeforeUnlock.set(state.getRunningRefreshFrozenBoundaryFloor()));
            runOnFiber();
            Assert.assertEquals(ts("2024-09-10T10:00:00"), floorBeforeUnlock.get());
            Assert.assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
            Assert.assertEquals(ts("2024-09-10T10:00:00"), state.getLastRefreshFrozenBoundaryFloor());
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-10T10:00:00.000000Z
                    a\t2.0\t2024-09-10T11:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testFirstBuildReplansUnderLimitAddedWhilePlanning() throws Exception {
        // The first build planned without a limit, and the ALTER applies right before it publishes the floor of its
        // lowest bucket, 08:00: the check accepts 09:20 at its own floor min(14:00, 14:30) - 1h = 13:00 and records the
        // frontier 10:00 + 1h = 11:00. The build reads the definition again, finds the limit and plans under it, as a
        // build that read the limit: it publishes 13:00, folds the frontier, which moves nothing, replaces [13:00, 15:00)
        // and commits the floor 13:00. Before the change the build replaced [08:00, 15:00) and deleted 09:20.
        assertMemoryLeak(() -> {
            createUnlimitedView();
            final MatViewState state = viewState();
            final LongList publishedFloors = new LongList();
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            runRefresh("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL", job -> {
                job.setOnBeforeRunningRefreshFloorPublishForTesting(guarded(seamFailure, () -> {
                    job.setOnBeforeRunningRefreshFloorPublishForTesting(null);
                    Assert.assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
                    setRefreshLimit("1 HOUR");
                    insertBackfill("g", "2024-09-10T09:20:00");
                    Assert.assertEquals(ts("2024-09-10T11:00:00"), state.getAcceptedBackfillFrontier());
                }));
                job.setOnRunningRefreshFloorPublishedForTesting(() -> publishedFloors.add(state.getRunningRefreshFrozenBoundaryFloor()));
            });
            rethrow(seamFailure);
            Assert.assertEquals(1, publishedFloors.size());
            Assert.assertEquals(ts("2024-09-10T13:00:00"), publishedFloors.getQuick(0));
            Assert.assertEquals(ts("2024-09-10T13:00:00"), state.getLastRefreshFrozenBoundaryFloor());
            Assert.assertEquals(1, state.getLastRefreshFrozenBoundaryLimitHoursOrMonths());
            Assert.assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    g\t99.0\t2024-09-10T09:20:00.000000Z
                    a\t3.0\t2024-09-10T14:00:00.000000Z
                    """);
            assertManagedZoneMatchesBase("2024-09-10T13:00:00");
        });
    }

    @Test
    public void testIncrementalReplansUnderLimitAddedAfterItsFloorPublication() throws Exception {
        // The incremental refresh planned without a limit and published the floor of its lowest bucket, 09:00; the
        // ALTER applies before it reads the definition again: 08:20, whose bucket ends at the floor, is accepted, 10:20
        // is refused at 09:00. The refresh clears its floor and plans under the limit: its boundary 13:00 lies above
        // the cached range [09:30, 12:30], so it replaces nothing and publishes no floor. While it still holds the
        // latch, the check takes 10:20 at its own floor min(14:00, 14:30) - 1h = 13:00.
        assertMemoryLeak(() -> {
            createBuiltViewWithNewBaseRows();
            final MatViewState state = viewState();
            final AtomicInteger publications = new AtomicInteger();
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            runRefresh("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL", job -> {
                job.setOnLowestBucketRunningRefreshFloorPublishedForTesting(guarded(seamFailure, () -> {
                    Assert.assertEquals(ts("2024-09-10T09:00:00"), state.getRunningRefreshFrozenBoundaryFloor());
                    setRefreshLimit("1 HOUR");
                    insertBackfill("f", "2024-09-10T08:20:00");
                    assertBackfillRefused("r", "2024-09-10T10:20:00", "2024-09-10T10:00:00", "2024-09-10T11:00:00", "2024-09-10T09:00:00");
                    state.setOnBeforeUnlockForTesting(guarded(seamFailure, () -> {
                        Assert.assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
                        insertBackfill("r", "2024-09-10T10:20:00");
                    }));
                }));
                countPublications(job, publications);
            });
            rethrow(seamFailure);
            Assert.assertEquals(0, publications.get());
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-10T08:00:00.000000Z
                    f\t99.0\t2024-09-10T08:20:00.000000Z
                    r\t99.0\t2024-09-10T10:20:00.000000Z
                    a\t3.0\t2024-09-10T14:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testIncrementalReplansUnderLimitAddedWhilePlanning() throws Exception {
        // The incremental refresh planned without a limit, and the ALTER applies right before it publishes the floor of
        // its lowest bucket, 09:00: the check accepts 12:20, whose bucket ends at its own floor min(14:00, 14:30) - 1h =
        // 13:00, and records the frontier 13:00 + 1h = 14:00. The refresh reads the definition again and plans under
        // the limit: its boundary 13:00, and the frontier's 14:00 - 1h = 13:00, lie above the cached range
        // [09:30, 12:30], so it replaces nothing and publishes no floor. The base rows at 09:30 and 12:30 stay out of the
        // view, in the frozen zone, as for a refresh that read the limit. Before the change the refresh replaced
        // [09:00, 13:00) and deleted 12:20.
        assertMemoryLeak(() -> {
            createBuiltViewWithNewBaseRows();
            final MatViewState state = viewState();
            final AtomicInteger publications = new AtomicInteger();
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            runRefresh("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL", job -> {
                job.setOnBeforeRunningRefreshFloorPublishForTesting(guarded(seamFailure, () -> {
                    job.setOnBeforeRunningRefreshFloorPublishForTesting(null);
                    setRefreshLimit("1 HOUR");
                    insertBackfill("s", "2024-09-10T12:20:00");
                    Assert.assertEquals(ts("2024-09-10T14:00:00"), state.getAcceptedBackfillFrontier());
                }));
                countPublications(job, publications);
            });
            rethrow(seamFailure);
            Assert.assertEquals(0, publications.get());
            Assert.assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-10T08:00:00.000000Z
                    s\t99.0\t2024-09-10T12:20:00.000000Z
                    a\t3.0\t2024-09-10T14:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testInsertAsSelectAndCompiledInsertAgainstRunningFloor() throws Exception {
        oneBucketPerCommit();
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:30'), ('a', 2.0, '2024-09-10T11:00')");
            createView();
            setRefreshLimit("1 HOUR");
            setClock("2024-09-10T11:30:00");
            final String refusal = managedZoneMessage("2024-09-10T11:20:00", "2024-09-10T11:00:00", "2024-09-10T12:00:00", "2024-09-10T10:00:00");
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    // compiled before the run, executed during and after it
                    InsertOperation insert = compileBackfillInsert(compiler)
            ) {
                final AtomicInteger batches = new AtomicInteger();
                final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
                runRefresh("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL", job -> job.setOnBatchCommittedForTesting(guarded(seamFailure, () -> {
                    if (batches.getAndIncrement() == 0) {
                        advanceBaseAndClockDuringRun();
                        assertRefused(refusal, () -> execute("INSERT INTO price_1h SELECT 'b', 99.0, '2024-09-10T11:20'::" + timestampType.getTypeName() + " FROM long_sequence(1)"));
                        assertRefused(refusal, () -> executeBackfillInsert(insert, "b", "2024-09-10T11:20:00"));
                        execute("INSERT INTO price_1h SELECT 'c', 99.0, '2024-09-10T09:20'::" + timestampType.getTypeName() + " FROM long_sequence(1)");
                        executeBackfillInsert(insert, "d", "2024-09-10T09:20:00");
                    }
                })));
                rethrow(seamFailure);
                // after the run the committed floor 10:00 refuses the same row
                assertRefused(refusal, () -> executeBackfillInsert(insert, "b", "2024-09-10T11:20:00"));
                executeBackfillInsert(insert, "e", "2024-09-10T09:20:00");
            }
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    c\t99.0\t2024-09-10T09:20:00.000000Z
                    d\t99.0\t2024-09-10T09:20:00.000000Z
                    e\t99.0\t2024-09-10T09:20:00.000000Z
                    a\t1.0\t2024-09-10T10:00:00.000000Z
                    a\t2.0\t2024-09-10T11:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testLimitAddedBetweenFullDefinitionReadsSkipsTruncate() throws Exception {
        // The FULL read no limit and published its floor below every row; the ALTER applies before it reads the
        // definition again. The FULL then runs under the limit: it clears its floor, so the check takes 09:20 at its own
        // floor min(14:00, 14:30) - 1h = 13:00, truncates nothing, publishes 13:00, folds the frontier 10:00 + 1h =
        // 11:00, which moves nothing, and replaces [13:00, 15:00) only.
        assertMemoryLeak(() -> {
            createUnlimitedView();
            final MatViewState state = viewState();
            final LongList publishedFloors = new LongList();
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            runRefresh("REFRESH MATERIALIZED VIEW price_1h FULL", job -> {
                job.setOnAllRowsRunningRefreshFloorPublishedForTesting(guarded(seamFailure, () -> {
                    Assert.assertEquals(ts("1970-01-01T00:00:00"), state.getRunningRefreshFrozenBoundaryFloor());
                    setRefreshLimit("1 HOUR");
                }));
                job.setOnBaseReaderSnapshotForTesting(guarded(seamFailure, () -> {
                    Assert.assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
                    insertBackfill("g", "2024-09-10T09:20:00");
                    Assert.assertEquals(ts("2024-09-10T11:00:00"), state.getAcceptedBackfillFrontier());
                }));
                job.setOnRunningRefreshFloorPublishedForTesting(() -> publishedFloors.add(state.getRunningRefreshFrozenBoundaryFloor()));
            });
            rethrow(seamFailure);
            Assert.assertEquals(1, publishedFloors.size());
            Assert.assertEquals(ts("2024-09-10T13:00:00"), publishedFloors.getQuick(0));
            Assert.assertEquals(ts("2024-09-10T13:00:00"), state.getLastRefreshFrozenBoundaryFloor());
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    g\t99.0\t2024-09-10T09:20:00.000000Z
                    a\t3.0\t2024-09-10T14:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testMonthsLimitAcceptedFrontierKeepsMonthEndBucket() throws Exception {
        assertMonthsLimitAcceptedFrontierKeepsMonthEndBucket(false);
    }

    @Test
    public void testPreparedCommitAgainstRunningFloor() throws Exception {
        // A prepared commit runs the check at the prepare: during the run, the prepare of 11:20 meets the running
        // floor 10:00 and is refused. A commit of 09:20 prepared before the run and sequenced during it stays.
        oneBucketPerCommit();
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:30'), ('a', 2.0, '2024-09-10T11:00')");
            createView();
            setRefreshLimit("1 HOUR");
            setClock("2024-09-10T11:30:00");
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            try (WalWriter preparedWriter = engine.getWalWriter(viewToken())) {
                // own floor min(11:00, 11:30) - 1h = 10:00: bucket [09:00, 10:00) ends at it
                appendViewRow(preparedWriter, "c", "2024-09-10T09:20:00");
                preparedWriter.prepareCommit();
                final AtomicInteger batches = new AtomicInteger();
                runRefresh("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL", job -> job.setOnBatchCommittedForTesting(guarded(seamFailure, () -> {
                    if (batches.getAndIncrement() == 0) {
                        advanceBaseAndClockDuringRun();
                        try (WalWriter writer = engine.getWalWriter(viewToken())) {
                            appendViewRow(writer, "b", "2024-09-10T11:20:00");
                            assertRefused(
                                    managedZoneMessage("2024-09-10T11:20:00", "2024-09-10T11:00:00", "2024-09-10T12:00:00", "2024-09-10T10:00:00"),
                                    writer::prepareCommit
                            );
                            Assert.assertFalse(writer.isDistressed());
                            Assert.assertFalse(writer.isCommitPrepared());
                        }
                        preparedWriter.commit();
                    }
                })));
            }
            rethrow(seamFailure);
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    c\t99.0\t2024-09-10T09:20:00.000000Z
                    a\t1.0\t2024-09-10T10:00:00.000000Z
                    a\t2.0\t2024-09-10T11:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testRefreshFoldsRowAcceptedBeforeItsPublicationFull() throws Exception {
        // the backfill commits at the FULL's snapshot seam, before the FULL reads the clock and publishes
        assertRefreshFoldsRowAcceptedBeforeItsPublication("FULL");
    }

    @Test
    public void testRefreshFoldsRowAcceptedBeforeItsPublicationIncremental() throws Exception {
        assertRefreshFoldsRowAcceptedBeforeItsPublication("INCREMENTAL");
    }

    @Test
    public void testRowAboveRunningFloorRefusedAfterLimitAddedToRefreshedView() throws Exception {
        oneBucketPerCommit();
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:30'), ('a', 2.0, '2024-09-10T11:00')");
            createView();
            setClock("2024-09-10T11:30:00");
            // without a limit the FULL commits no floor
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();
            setRefreshLimit("1 HOUR");
            // floor min(max(11:00, view 11:00), 11:30) - 1h = 10:00
            assertRowAboveRunningFloorRefusedDuringRun("REFRESH MATERIALIZED VIEW price_1h FULL");
        });
    }

    @Test
    public void testRowAboveRunningFloorRefusedAfterLimitExtended() throws Exception {
        oneBucketPerCommit();
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T09:30'), ('a', 2.0, '2024-09-10T10:30'), ('a', 3.0, '2024-09-10T11:30'), ('a', 4.0, '2024-09-10T12:30')");
            createView();
            setRefreshLimit("1 HOUR");
            // under 1h: min(12:30, 12:45) - 1h = 11:30, committed floor 11:00
            setClock("2024-09-10T12:45:00");
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();
            setRefreshLimit("3 HOURS");
            // The 3h FULL ignores the 1h floor: min(12:30, 12:45) - 3h = 09:30, floor 09:00, replaces [09:00, 13:00).
            // During it the check takes min(own 14:00 - 3h = 11:00, committed 11:00, running 09:00).
            final MatViewState state = viewState();
            final AtomicInteger batches = new AtomicInteger();
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            runRefresh("REFRESH MATERIALIZED VIEW price_1h FULL", job -> job.setOnBatchCommittedForTesting(guarded(seamFailure, () -> {
                if (batches.getAndIncrement() == 0) {
                    Assert.assertEquals(ts("2024-09-10T09:00:00"), state.getRunningRefreshFrozenBoundaryFloor());
                    advanceBaseAndClockDuringRun();
                    assertBackfillRefused("b", "2024-09-10T10:20:00", "2024-09-10T10:00:00", "2024-09-10T11:00:00", "2024-09-10T09:00:00");
                    insertBackfill("c", "2024-09-10T08:20:00");
                }
            })));
            rethrow(seamFailure);
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    c\t99.0\t2024-09-10T08:20:00.000000Z
                    a\t1.0\t2024-09-10T09:00:00.000000Z
                    a\t2.0\t2024-09-10T10:00:00.000000Z
                    a\t3.0\t2024-09-10T11:00:00.000000Z
                    a\t4.0\t2024-09-10T12:00:00.000000Z
                    """);
            Assert.assertEquals(ts("2024-09-10T09:00:00"), state.getLastRefreshFrozenBoundaryFloor());
            Assert.assertEquals(3, state.getLastRefreshFrozenBoundaryLimitHoursOrMonths());
        });
    }

    @Test
    public void testRowAboveRunningFloorRefusedDuringFirstFullBuild() throws Exception {
        oneBucketPerCommit();
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:30'), ('a', 2.0, '2024-09-10T11:00')");
            createView();
            setRefreshLimit("1 HOUR");
            setClock("2024-09-10T11:30:00");
            assertRowAboveRunningFloorRefusedDuringRun("REFRESH MATERIALIZED VIEW price_1h FULL");
        });
    }

    @Test
    public void testRowAboveRunningFloorRefusedDuringFirstIncrementalBuild() throws Exception {
        oneBucketPerCommit();
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:30'), ('a', 2.0, '2024-09-10T11:00')");
            createView();
            setRefreshLimit("1 HOUR");
            // floor min(11:00, 11:30) - 1h = 10:00
            setClock("2024-09-10T11:30:00");
            assertRowAboveRunningFloorRefusedDuringRun("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
        });
    }

    @Test
    public void testRowAboveRunningFloorRefusedWhenOnlyClockAdvances() throws Exception {
        oneBucketPerCommit();
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:30'), ('a', 2.0, '2024-09-10T11:00'), ('a', 3.0, '2024-09-10T20:00')");
            createView();
            setRefreshLimit("1 HOUR");
            // the FULL anchors on the clock: 11:30 - 1h = 10:30, floor 10:00
            setClock("2024-09-10T11:30:00");
            final MatViewState state = viewState();
            final AtomicInteger batches = new AtomicInteger();
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            runRefresh("REFRESH MATERIALIZED VIEW price_1h FULL", job -> job.setOnBatchCommittedForTesting(guarded(seamFailure, () -> {
                if (batches.getAndIncrement() == 0) {
                    Assert.assertEquals(ts("2024-09-10T10:00:00"), state.getRunningRefreshFrozenBoundaryFloor());
                    // own floor 13:10 - 1h = 12:10 -> 12:00 would take 11:20
                    setClock("2024-09-10T13:10:00");
                    assertBackfillRefused("b", "2024-09-10T11:20:00", "2024-09-10T11:00:00", "2024-09-10T12:00:00", "2024-09-10T10:00:00");
                }
            })));
            rethrow(seamFailure);
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-10T10:00:00.000000Z
                    a\t2.0\t2024-09-10T11:00:00.000000Z
                    a\t3.0\t2024-09-10T20:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testRowAboveRunningRefreshNewestBucketRefusedDuringAndAfterRun() throws Exception {
        // The running floor carries no upper end: a row above the run's newest bucket is refused during the run, as
        // the committed floor refuses it once the run commits.
        oneBucketPerCommit();
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:30'), ('a', 2.0, '2024-09-10T11:00')");
            createView();
            setRefreshLimit("1 HOUR");
            setClock("2024-09-10T11:30:00");
            final AtomicInteger batches = new AtomicInteger();
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            runRefresh("REFRESH MATERIALIZED VIEW price_1h FULL", job -> job.setOnBatchCommittedForTesting(guarded(seamFailure, () -> {
                if (batches.getAndIncrement() == 0) {
                    execute("INSERT INTO base_price VALUES ('a', 7.0, '2024-09-10T16:00')");
                    drainWalQueue();
                    // own floor min(16:00, 16:30) - 1h = 15:00; the run replaces [10:00, 12:00)
                    setClock("2024-09-10T16:30:00");
                    assertBackfillRefused("b", "2024-09-10T13:20:00", "2024-09-10T13:00:00", "2024-09-10T14:00:00", "2024-09-10T10:00:00");
                }
            })));
            rethrow(seamFailure);
            drainWalQueue();
            assertBackfillRefused("d", "2024-09-10T13:40:00", "2024-09-10T13:00:00", "2024-09-10T14:00:00", "2024-09-10T10:00:00");
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-10T10:00:00.000000Z
                    a\t2.0\t2024-09-10T11:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testRunningFloorCapsCheckBeforeAcceptedFrontierRead() throws Exception {
        // The refresh published 10:00 and has not read the frontier yet: the check refuses 11:20 at its first read of
        // the floor, without a record, and accepts 09:20, whose frontier 11:00 folds to 10:00, the run's own floor.
        oneBucketPerCommit();
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:30'), ('a', 2.0, '2024-09-10T11:00')");
            createView();
            setRefreshLimit("1 HOUR");
            setClock("2024-09-10T11:30:00");
            final MatViewState state = viewState();
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            runRefresh("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL", job -> job.setOnRunningRefreshFloorPublishedForTesting(guarded(seamFailure, () -> {
                advanceBaseAndClockDuringRun();
                assertBackfillRefused("b", "2024-09-10T11:20:00", "2024-09-10T11:00:00", "2024-09-10T12:00:00", "2024-09-10T10:00:00");
                Assert.assertEquals(Long.MIN_VALUE, state.getAcceptedBackfillFrontier());
                insertBackfill("c", "2024-09-10T09:20:00");
                Assert.assertEquals(ts("2024-09-10T11:00:00"), state.getAcceptedBackfillFrontier());
                assertBackfillMaxTs("2024-09-10T10:00:00.000000Z");
            })));
            rethrow(seamFailure);
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    c\t99.0\t2024-09-10T09:20:00.000000Z
                    a\t1.0\t2024-09-10T10:00:00.000000Z
                    a\t2.0\t2024-09-10T11:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testRunningFloorClearedAtUnlockAfterFailedFull() throws Exception {
        assertRunningFloorClearedAtUnlockAfterFailure("FULL");
    }

    @Test
    public void testRunningFloorClearedAtUnlockAfterFailedIncremental() throws Exception {
        assertRunningFloorClearedAtUnlockAfterFailure("INCREMENTAL");
    }

    @Test
    public void testRunningFloorClearedWhenFoldEmptiesRange() throws Exception {
        // A run that publishes and then folds an accepted frontier past its newest bucket clears the floor before its
        // unlock: a row its floor 10:00 would refuse is accepted while it still holds the latch.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:30'), ('a', 2.0, '2024-09-10T11:00'), ('a', 3.0, '2024-09-11T05:00')");
            createView();
            setRefreshLimit("1 HOUR");
            setClock("2024-09-11T06:00:00");
            insertBackfill("b", "2024-09-10T11:20:00");
            execute("ALTER TABLE base_price DROP PARTITION LIST '2024-09-11'");
            applyBaseWalOnly();
            final MatViewState state = viewState();
            final AtomicInteger publications = new AtomicInteger();
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            runRefresh("REFRESH MATERIALIZED VIEW price_1h FULL", job -> {
                countPublications(job, publications);
                state.setOnBeforeUnlockForTesting(guarded(seamFailure, () -> {
                    Assert.assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
                    // own floor min(14:00, 09-11T06:00) - 1h = 13:00 takes 11:40
                    execute("INSERT INTO base_price VALUES ('a', 4.0, '2024-09-10T14:00')");
                    applyBaseWalOnly();
                    insertBackfill("e", "2024-09-10T11:40:00");
                }));
            });
            rethrow(seamFailure);
            Assert.assertEquals(1, publications.get());
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-10T11:20:00.000000Z
                    e\t99.0\t2024-09-10T11:40:00.000000Z
                    """);
        });
    }

    @Test
    public void testRunningFloorNotPublishedWithoutBucketToReplace() throws Exception {
        // A run whose snapshot holds no bucket at or above its boundary, an O3 commit below it, publishes nothing.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:30'), ('a', 2.0, '2024-09-10T11:00')");
            createView();
            setRefreshLimit("1 HOUR");
            setClock("2024-09-10T11:30:00");
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();
            execute("INSERT INTO base_price VALUES ('a', 0.5, '2024-09-10T08:40')");
            drainWalQueue();
            final MatViewState state = viewState();
            final AtomicInteger publications = new AtomicInteger();
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            runRefresh("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL", job -> {
                countPublications(job, publications);
                state.setOnBeforeUnlockForTesting(guarded(seamFailure, () -> {
                    Assert.assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
                    // own floor min(11:00, 11:30) - 1h = 10:00, committed floor 10:00
                    insertBackfill("c", "2024-09-10T09:20:00");
                }));
            });
            rethrow(seamFailure);
            Assert.assertEquals(0, publications.get());
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    c\t99.0\t2024-09-10T09:20:00.000000Z
                    a\t1.0\t2024-09-10T10:00:00.000000Z
                    a\t2.0\t2024-09-10T11:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testRunningFloorPublishedForSinglePointRange() throws Exception {
        // The first build's range is the base's only row: max(minTs 11:00, boundary min(11:00, 11:30) - 1h = 10:00)
        // equals maxTs 11:00, so the run replaces the 11:00 bucket and publishes its floor 10:00. While it holds the
        // latch, the check refuses 11:20 at that floor, though its own floor is min(14:00, 14:30) - 1h = 13:00, and
        // accepts 09:20, whose frontier 11:00 folds to 10:00, the run's own boundary.
        assertMemoryLeak(() -> {
            createBase("('a', 2.0, '2024-09-10T11:00')");
            createView();
            setRefreshLimit("1 HOUR");
            setClock("2024-09-10T11:30:00");
            final MatViewState state = viewState();
            final LongList publishedFloors = new LongList();
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            runRefresh("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL", job -> job.setOnRunningRefreshFloorPublishedForTesting(guarded(seamFailure, () -> {
                publishedFloors.add(state.getRunningRefreshFrozenBoundaryFloor());
                advanceBaseAndClockDuringRun();
                assertBackfillRefused("b", "2024-09-10T11:20:00", "2024-09-10T11:00:00", "2024-09-10T12:00:00", "2024-09-10T10:00:00");
                insertBackfill("c", "2024-09-10T09:20:00");
                Assert.assertEquals(ts("2024-09-10T11:00:00"), state.getAcceptedBackfillFrontier());
            })));
            rethrow(seamFailure);
            Assert.assertEquals(1, publishedFloors.size());
            Assert.assertEquals(ts("2024-09-10T10:00:00"), publishedFloors.getQuick(0));
            Assert.assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
            Assert.assertEquals(ts("2024-09-10T10:00:00"), state.getLastRefreshFrozenBoundaryFloor());
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    c\t99.0\t2024-09-10T09:20:00.000000Z
                    a\t2.0\t2024-09-10T11:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testShrinkAppliedAfterFullReadItsDefinitionKeepsBackfill() throws Exception {
        // the shrink applies at the FULL's snapshot seam, after the FULL read its 3h definition
        assertShrinkAppliedAfterRunReadItsDefinitionKeepsBackfill("FULL");
    }

    @Test
    public void testShrinkAppliedAfterIncrementalReadItsDefinitionKeepsBackfill() throws Exception {
        // the shrink applies right before the incremental refresh publishes its 3h floor
        assertShrinkAppliedAfterRunReadItsDefinitionKeepsBackfill("INCREMENTAL");
    }

    @Test
    public void testTimeZoneGridAcceptedFrontier() throws Exception {
        // own floor: 09-12T10:00 - 24h = 09-11T10:00 -> local midnight 09-10T22:00Z; the backfill's local day
        // [09-09T22:00Z, 09-10T22:00Z) ends at it, frontier 09-10T22:00Z + 24h
        assertTimeZoneGridAcceptedFrontier(
                "('a', 1.0, '2024-09-10T10:00'), ('a', 2.0, '2024-09-12T10:00')",
                "2024-09-12T12:00:00",
                "2024-09-10T05:00",
                "2024-09-12",
                "2024-09-11T22:00:00",
                false
        );
    }

    @Test
    public void testTimeZoneGridAcceptedFrontierOnFallBackDay() throws Exception {
        // Berlin falls back on 2024-10-27, a 25-hour local day [10-26T22:00Z, 10-27T23:00Z). Own floor:
        // 10-29T10:00 - 24h = 10-28T10:00 -> local midnight 10-27T23:00Z, where the backfill's local day ends;
        // frontier 10-27T23:00Z + 24h
        assertTimeZoneGridAcceptedFrontier(
                "('a', 1.0, '2024-10-27T10:00'), ('a', 2.0, '2024-10-29T10:00')",
                "2024-10-29T12:00:00",
                "2024-10-27T05:00",
                "2024-10-29",
                "2024-10-28T23:00:00",
                false
        );
    }

    @Test
    public void testUnlimitedFirstBuildOfOneRowBasePublishesItsBucket() throws Exception {
        // The first build of a base with one row, at 08:30, read no limit and replaces that row's bucket only: it
        // publishes the bucket's floor, 08:00, and holds it to its unlock. The ALTER applies right before the unlock:
        // the check's own floor, min(08:30, 14:30) - 1h -> 07:00, lies below the running floor, so the check takes 06:20,
        // whose bucket ends at 07:00, and refuses 07:20 at 07:00.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T08:30')");
            createView();
            setClock("2024-09-10T14:30:00");
            final MatViewState state = viewState();
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            runRefresh("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL", job -> state.setOnBeforeUnlockForTesting(guarded(seamFailure, () -> {
                Assert.assertEquals(ts("2024-09-10T08:00:00"), state.getRunningRefreshFrozenBoundaryFloor());
                setRefreshLimit("1 HOUR");
                insertBackfill("o", "2024-09-10T06:20:00");
                assertBackfillRefused("p", "2024-09-10T07:20:00", "2024-09-10T07:00:00", "2024-09-10T08:00:00", "2024-09-10T07:00:00");
                assertBackfillMaxTs("2024-09-10T07:00:00.000000Z");
            })));
            rethrow(seamFailure);
            Assert.assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    o\t99.0\t2024-09-10T06:20:00.000000Z
                    a\t1.0\t2024-09-10T08:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testUnlimitedFirstBuildOnFiberHoldsFloorToUnlock() throws Exception {
        // A first build without a limit on a fiber publishes the floor of its lowest bucket, 08:00, holds it to its
        // unlock, and the unlock clears it; it commits no floor.
        assertMemoryLeak(() -> {
            createUnlimitedView();
            final MatViewState state = viewState();
            final AtomicLong floorBeforeUnlock = new AtomicLong(0);
            drainMatViewQueue(engine);
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            state.setOnBeforeUnlockForTesting(() -> floorBeforeUnlock.set(state.getRunningRefreshFrozenBoundaryFloor()));
            runOnFiber();
            Assert.assertEquals(ts("2024-09-10T08:00:00"), floorBeforeUnlock.get());
            Assert.assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
            Assert.assertEquals(Numbers.LONG_NULL, state.getLastRefreshFrozenBoundaryFloor());
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-10T08:00:00.000000Z
                    a\t2.0\t2024-09-10T11:00:00.000000Z
                    a\t3.0\t2024-09-10T14:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testUnlimitedFirstBuildRefusesBackfillInItsRange() throws Exception {
        // The first build read no limit and publishes the floor of its lowest bucket, 08:00, once it planned. The ALTER
        // applies at its first batch commit: 09:20, in a base gap that its next replace range covers, and 12:20 are
        // refused at 08:00 though the own floor is min(14:00, 14:30) - 1h = 13:00; 06:20, older than the base, is
        // accepted. Before the change the check accepted 09:20, and the build's next replace range deleted it.
        oneBucketPerCommit();
        assertMemoryLeak(() -> {
            createUnlimitedView();
            final MatViewState state = viewState();
            final AtomicInteger batches = new AtomicInteger();
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            runRefresh("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL", job -> job.setOnBatchCommittedForTesting(guarded(seamFailure, () -> {
                if (batches.getAndIncrement() == 0) {
                    setRefreshLimit("1 HOUR");
                    assertBackfillRefused("g", "2024-09-10T09:20:00", "2024-09-10T09:00:00", "2024-09-10T10:00:00", "2024-09-10T08:00:00");
                    assertBackfillRefused("s", "2024-09-10T12:20:00", "2024-09-10T12:00:00", "2024-09-10T13:00:00", "2024-09-10T08:00:00");
                    insertBackfill("o", "2024-09-10T06:20:00");
                    Assert.assertEquals(ts("2024-09-10T08:00:00"), state.getRunningRefreshFrozenBoundaryFloor());
                }
            })));
            rethrow(seamFailure);
            Assert.assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
            // a build without a limit commits no floor
            Assert.assertEquals(Numbers.LONG_NULL, state.getLastRefreshFrozenBoundaryFloor());
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    o\t99.0\t2024-09-10T06:20:00.000000Z
                    a\t1.0\t2024-09-10T08:00:00.000000Z
                    a\t2.0\t2024-09-10T11:00:00.000000Z
                    a\t3.0\t2024-09-10T14:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testUnlimitedFullFailureClearsAllRowsFloorAtUnlock() throws Exception {
        // The FULL read no limit and fails at its snapshot seam, after the ALTER applied: until then the check refused
        // 09:20 at the floor below every row, and the failure's unlock clears that floor. The view is invalid, and the
        // check takes 09:20 at its own floor min(14:00, 14:30) - 1h = 13:00 on the writer that the FULL held.
        assertMemoryLeak(() -> {
            createUnlimitedView();
            final MatViewState state = viewState();
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            runRefresh("REFRESH MATERIALIZED VIEW price_1h FULL", job -> job.setOnBaseReaderSnapshotForTesting(() -> {
                job.setOnBaseReaderSnapshotForTesting(null);
                guarded(seamFailure, () -> {
                    setRefreshLimit("1 HOUR");
                    assertBackfillRefused("g", "2024-09-10T09:20:00", "2024-09-10T09:00:00", "2024-09-10T10:00:00", "1970-01-01T00:00:00");
                }).run();
                throw CairoException.nonCritical().put("simulated refresh failure");
            }));
            rethrow(seamFailure);
            Assert.assertTrue(state.isInvalid());
            Assert.assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
            Assert.assertEquals(Numbers.LONG_NULL, state.getLastRefreshFrozenBoundaryFloor());
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                Assert.assertFalse(writer.isDistressed());
                appendViewRow(writer, "g", "2024-09-10T09:20:00");
                writer.commit();
            }
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    g\t99.0\t2024-09-10T09:20:00.000000Z
                    """);
        });
    }

    @Test
    public void testUnlimitedFullOnEmptyBaseClearsFloorAfterTruncate() throws Exception {
        // The FULL over an empty base read no limit: the ALTER applies at its snapshot seam, and the check refuses 06:20
        // at the floor below every row. Once the FULL truncated, its range is empty, so it holds no floor for the rest of
        // its run: before its unlock the check takes 06:20 at its own floor 14:30 - 1h -> 13:00.
        assertMemoryLeak(() -> {
            createBase(null);
            createView();
            setClock("2024-09-10T14:30:00");
            final MatViewState state = viewState();
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            runRefresh("REFRESH MATERIALIZED VIEW price_1h FULL", job -> job.setOnBaseReaderSnapshotForTesting(guarded(seamFailure, () -> {
                job.setOnBaseReaderSnapshotForTesting(null);
                setRefreshLimit("1 HOUR");
                assertBackfillRefused("o", "2024-09-10T06:20:00", "2024-09-10T06:00:00", "2024-09-10T07:00:00", "1970-01-01T00:00:00");
                state.setOnBeforeUnlockForTesting(guarded(seamFailure, () -> {
                    Assert.assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
                    insertBackfill("o", "2024-09-10T06:20:00");
                }));
            })));
            rethrow(seamFailure);
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    o\t99.0\t2024-09-10T06:20:00.000000Z
                    """);
        });
    }

    @Test
    public void testUnlimitedFullOnMidnightDstGridNarrowsToLocalBucket() throws Exception {
        // ALIGN TO CALENDAR TIME ZONE 'Africa/Cairo', which falls back at local midnight 2023-10-27, 10-26T21:00Z, from
        // UTC+3 to UTC+2: local 10-26 23:00-24:00 repeats, so local day 10-26 spans [10-25T21:00Z, 10-26T22:00Z). The
        // local midnight that ends the repeated hour occurs once, so local day 10-27 starts at 10-26T22:00Z and the grid
        // joins no buckets, see MatViewTest#testMatViewBackfillTimeZoneAlignedMidnightDstRefreshLimit. The FULL's first
        // row, 10-27T01:00Z, lies in local day 10-27. The ALTER applies at the FULL's first batch commit: a row of that
        // day is refused at its start 10-26T22:00Z, though the own floor, min(10-28T12:00, 10-28T13:00) - 1h on the
        // local grid, 10-27T22:00Z, would take it; rows of local days 10-25 and 10-26, the fall-back day, are accepted
        // and kept.
        oneBucketPerCommit();
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2023-10-27T01:00'), ('a', 2.0, '2023-10-28T12:00')");
            final String viewSql = "SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'Africa/Cairo'";
            execute("CREATE MATERIALIZED VIEW price_1d REFRESH MANUAL DEFERRED AS (" + viewSql + ") PARTITION BY MONTH");
            drainWalQueue();
            setClock("2023-10-28T13:00:00");
            final MatViewState state = engine.getMatViewStateStore().getViewState(engine.verifyTableName("price_1d"));
            final AtomicInteger batches = new AtomicInteger();
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            runRefresh("REFRESH MATERIALIZED VIEW price_1d FULL", job -> job.setOnBatchCommittedForTesting(guarded(seamFailure, () -> {
                if (batches.getAndIncrement() == 0) {
                    execute("ALTER MATERIALIZED VIEW price_1d SET REFRESH LIMIT 1 HOUR");
                    drainWalQueue();
                    assertRefused(
                            managedZoneMessage("price_1d", "2023-10-26T22:30:00", "2023-10-26T22:00:00", "2023-10-27T22:00:00", "2023-10-26T22:00:00"),
                            () -> execute("INSERT INTO price_1d VALUES ('d', 99.0, '2023-10-26T22:30')")
                    );
                    execute("INSERT INTO price_1d VALUES ('b', 99.0, '2023-10-25T12:00'), ('c', 98.0, '2023-10-25T21:30')");
                    Assert.assertEquals(ts("2023-10-26T22:00:00"), state.getRunningRefreshFrozenBoundaryFloor());
                }
            })));
            rethrow(seamFailure);
            drainWalQueue();
            assertQuery("SELECT sym, price, ts FROM price_1d WHERE sym <> 'a'").timestamp("ts").noLeakCheck().returns(replaceTs("""
                    sym\tprice\tts
                    b\t99.0\t2023-10-25T12:00:00.000000Z
                    c\t98.0\t2023-10-25T21:30:00.000000Z
                    """));
            assertSqlCursors(viewSql, "SELECT sym, price, ts FROM price_1d WHERE sym = 'a'");
        });
    }

    @Test
    public void testUnlimitedFullOnTimeZoneGridNarrowsToLocalBucket() throws Exception {
        // ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin': the FULL's lowest bucket is the local day of its first row,
        // 09-10T10:00Z, which starts at local midnight 09-09T22:00Z in summer time, UTC+2. The ALTER applies at the
        // FULL's first batch commit, and its floor follows that grid: a row whose local day ends at 09-09T22:00Z is
        // accepted; a row an hour later, in the local day that the FULL starts with, is refused at 09-09T22:00Z, though
        // the own floor, min(09-12T10:00, 09-12T12:00) - 24h -> local midnight 09-10T22:00Z, would take it.
        oneBucketPerCommit();
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:00'), ('a', 2.0, '2024-09-12T10:00')");
            execute("CREATE MATERIALIZED VIEW price_1d REFRESH MANUAL DEFERRED AS (SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin') PARTITION BY MONTH");
            drainWalQueue();
            setClock("2024-09-12T12:00:00");
            final MatViewState state = engine.getMatViewStateStore().getViewState(engine.verifyTableName("price_1d"));
            final AtomicInteger batches = new AtomicInteger();
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            runRefresh("REFRESH MATERIALIZED VIEW price_1d FULL", job -> job.setOnBatchCommittedForTesting(guarded(seamFailure, () -> {
                if (batches.getAndIncrement() == 0) {
                    execute("ALTER MATERIALIZED VIEW price_1d SET REFRESH LIMIT 1 DAY");
                    drainWalQueue();
                    // local day [09-08T22:00Z, 09-09T22:00Z)
                    execute("INSERT INTO price_1d VALUES ('b', 99.0, '2024-09-09T05:00')");
                    assertRefused(
                            managedZoneMessage("price_1d", "2024-09-09T23:00:00", "2024-09-09T22:00:00", "2024-09-10T22:00:00", "2024-09-09T22:00:00"),
                            () -> execute("INSERT INTO price_1d VALUES ('c', 99.0, '2024-09-09T23:00')")
                    );
                    Assert.assertEquals(ts("2024-09-09T22:00:00"), state.getRunningRefreshFrozenBoundaryFloor());
                }
            })));
            rethrow(seamFailure);
            drainWalQueue();
            assertQuery("price_1d ORDER BY ts, sym").timestamp("ts").noLeakCheck().expectSize().returns(replaceTs("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-09T05:00:00.000000Z
                    a\t1.0\t2024-09-09T22:00:00.000000Z
                    a\t2.0\t2024-09-11T22:00:00.000000Z
                    """));
        });
    }

    @Test
    public void testUnlimitedFullRefusesBackfillUntilRangeKnown() throws Exception {
        // A FULL that read no limit truncates the view, so until it knows its range it holds a floor below every row:
        // the ALTER applies at its snapshot seam, before the truncate, and the check refuses every row at 1970-01-01,
        // the smallest designated timestamp included. Once the FULL planned, its floor is its lowest bucket, 08:00: a
        // row whose bucket ends at or below it is accepted, a row above it refused, also one above the run's newest
        // bucket. Before the change the check accepted 06:20 and 09:20 at its own floor 13:00, and the truncate deleted
        // them.
        oneBucketPerCommit();
        assertMemoryLeak(() -> {
            createUnlimitedView();
            final MatViewState state = viewState();
            final AtomicInteger batches = new AtomicInteger();
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            runRefresh("REFRESH MATERIALIZED VIEW price_1h FULL", job -> {
                job.setOnBaseReaderSnapshotForTesting(guarded(seamFailure, () -> {
                    job.setOnBaseReaderSnapshotForTesting(null);
                    setRefreshLimit("1 HOUR");
                    assertBackfillRefused("k", "2024-09-10T06:20:00", "2024-09-10T06:00:00", "2024-09-10T07:00:00", "1970-01-01T00:00:00");
                    assertBackfillRefused("l", "2024-09-10T09:20:00", "2024-09-10T09:00:00", "2024-09-10T10:00:00", "1970-01-01T00:00:00");
                    assertBackfillRefused("m", "1970-01-01T00:00:00", "1970-01-01T00:00:00", "1970-01-01T01:00:00", "1970-01-01T00:00:00");
                    Assert.assertEquals(ts("1970-01-01T00:00:00"), state.getRunningRefreshFrozenBoundaryFloor());
                    assertBackfillMaxTs("1970-01-01T00:00:00.000000Z");
                }));
                job.setOnBatchCommittedForTesting(guarded(seamFailure, () -> {
                    if (batches.getAndIncrement() == 0) {
                        insertBackfill("o", "2024-09-10T06:20:00");
                        // bucket [07:00, 08:00) ends at the floor
                        insertBackfill("p", "2024-09-10T07:20:00");
                        assertBackfillRefused("q", "2024-09-10T08:20:00", "2024-09-10T08:00:00", "2024-09-10T09:00:00", "2024-09-10T08:00:00");
                        assertBackfillRefused("g", "2024-09-10T09:20:00", "2024-09-10T09:00:00", "2024-09-10T10:00:00", "2024-09-10T08:00:00");
                        // own floor min(20:00, 20:30) - 1h = 19:00; the running floor has no upper end
                        execute("INSERT INTO base_price VALUES ('a', 4.0, '2024-09-10T20:00')");
                        applyBaseWalOnly();
                        setClock("2024-09-10T20:30:00");
                        assertBackfillRefused("r", "2024-09-10T16:20:00", "2024-09-10T16:00:00", "2024-09-10T17:00:00", "2024-09-10T08:00:00");
                        Assert.assertEquals(ts("2024-09-10T08:00:00"), state.getRunningRefreshFrozenBoundaryFloor());
                        assertBackfillMaxTs("2024-09-10T08:00:00.000000Z");
                    }
                }));
            });
            rethrow(seamFailure);
            Assert.assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    o\t99.0\t2024-09-10T06:20:00.000000Z
                    p\t99.0\t2024-09-10T07:20:00.000000Z
                    a\t1.0\t2024-09-10T08:00:00.000000Z
                    a\t2.0\t2024-09-10T11:00:00.000000Z
                    a\t3.0\t2024-09-10T14:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testUnlimitedFullRefusesEveryEntryPointInWindow() throws Exception {
        // While the FULL that read no limit holds its floor below every row, after the ALTER: an INSERT, an INSERT AS
        // SELECT, a compiled INSERT with bind variables and a prepared commit are refused at 1970-01-01, and the refused
        // prepare leaves its writer usable. At the FULL's first batch commit its floor is 08:00, and the compiled INSERT
        // runs again and lands 06:20.
        oneBucketPerCommit();
        assertMemoryLeak(() -> {
            createUnlimitedView();
            final String refusal = managedZoneMessage("2024-09-10T06:20:00", "2024-09-10T06:00:00", "2024-09-10T07:00:00", "1970-01-01T00:00:00");
            final AtomicReference<InsertOperation> insert = new AtomicReference<>();
            final AtomicInteger batches = new AtomicInteger();
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                runRefresh("REFRESH MATERIALIZED VIEW price_1h FULL", job -> {
                    job.setOnBaseReaderSnapshotForTesting(guarded(seamFailure, () -> {
                        job.setOnBaseReaderSnapshotForTesting(null);
                        setRefreshLimit("1 HOUR");
                        assertRefused(refusal, () -> execute("INSERT INTO price_1h VALUES ('b', 99.0, '2024-09-10T06:20')"));
                        assertRefused(refusal, () -> execute("INSERT INTO price_1h SELECT 'c', 99.0, '2024-09-10T06:20'::" + timestampType.getTypeName() + " FROM long_sequence(1)"));
                        // the gate lets the INSERT compile once the limit applied
                        insert.set(compileBackfillInsert(compiler));
                        assertRefused(refusal, () -> executeBackfillInsert(insert.get(), "d", "2024-09-10T06:20:00"));
                        try (WalWriter writer = engine.getWalWriter(viewToken())) {
                            appendViewRow(writer, "e", "2024-09-10T06:20:00");
                            assertRefused(refusal, writer::prepareCommit);
                            Assert.assertFalse(writer.isDistressed());
                            Assert.assertFalse(writer.isCommitPrepared());
                        }
                    }));
                    job.setOnBatchCommittedForTesting(guarded(seamFailure, () -> {
                        if (batches.getAndIncrement() == 0) {
                            executeBackfillInsert(insert.get(), "d", "2024-09-10T06:20:00");
                        }
                    }));
                });
            } finally {
                Misc.free(insert.get());
            }
            rethrow(seamFailure);
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    d\t99.0\t2024-09-10T06:20:00.000000Z
                    a\t1.0\t2024-09-10T08:00:00.000000Z
                    a\t2.0\t2024-09-10T11:00:00.000000Z
                    a\t3.0\t2024-09-10T14:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testUnlimitedIncrementalRefusesBackfillInItsRange() throws Exception {
        // The incremental refresh of a view built without a limit replaces from 09:00, the bucket of the new base rows'
        // first row, and publishes 09:00 once it planned. The ALTER applies at its first batch commit: 12:20, in the
        // bucket it replaces next, and 10:20 are refused at 09:00 though the own floor is min(14:00, 14:30) - 1h =
        // 13:00; 08:20, whose bucket ends at the floor, and 06:20 are accepted. Before the change the check accepted
        // 12:20, and the refresh's next replace range deleted it.
        oneBucketPerCommit();
        assertMemoryLeak(() -> {
            createBuiltViewWithNewBaseRows();
            final MatViewState state = viewState();
            final AtomicInteger batches = new AtomicInteger();
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            runRefresh("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL", job -> job.setOnBatchCommittedForTesting(guarded(seamFailure, () -> {
                if (batches.getAndIncrement() == 0) {
                    setRefreshLimit("1 HOUR");
                    backfillAroundIncrementalFloor();
                    Assert.assertEquals(ts("2024-09-10T09:00:00"), state.getRunningRefreshFrozenBoundaryFloor());
                }
            })));
            rethrow(seamFailure);
            Assert.assertEquals(1, batches.get());
            drainWalQueue();
            assertViewRows(ROWS_AFTER_UNLIMITED_INCREMENTAL);
        });
    }

    @Test
    public void testUnlimitedIncrementalRefusesBackfillInMergedPartitionGap() throws Exception {
        // The base holds days 09-10 and 09-12; one commit adds rows on both. The incremental refresh of the view built
        // without a limit crosses the missing 09-11 partition with one replace range, since the view holds no row there,
        // and replaces from 09-10T20:00. The ALTER applies at its first batch commit: a row on 09-11 is refused at
        // 09-10T20:00, though the own floor min(09-12T14:00, 09-12T14:30) - 1h = 09-12T13:00 would take it; a row older
        // than the base is accepted. Before the change the check accepted the 09-11 row, and the replace range across
        // the gap deleted it.
        oneBucketPerCommit();
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T08:30'), ('a', 3.0, '2024-09-12T14:00')");
            createView();
            setClock("2024-09-12T14:30:00");
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();
            execute("INSERT INTO base_price VALUES ('a', 5.0, '2024-09-10T20:30'), ('a', 6.0, '2024-09-12T03:30')");
            drainWalQueue();
            final MatViewState state = viewState();
            final AtomicInteger batches = new AtomicInteger();
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            runRefresh("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL", job -> job.setOnBatchCommittedForTesting(guarded(seamFailure, () -> {
                if (batches.getAndIncrement() == 0) {
                    setRefreshLimit("1 HOUR");
                    assertBackfillRefused("m", "2024-09-11T10:20:00", "2024-09-11T10:00:00", "2024-09-11T11:00:00", "2024-09-10T20:00:00");
                    insertBackfill("o", "2024-09-09T06:20:00");
                    Assert.assertEquals(ts("2024-09-10T20:00:00"), state.getRunningRefreshFrozenBoundaryFloor());
                }
            })));
            rethrow(seamFailure);
            Assert.assertEquals(1, batches.get());
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    o\t99.0\t2024-09-09T06:20:00.000000Z
                    a\t1.0\t2024-09-10T08:00:00.000000Z
                    a\t5.0\t2024-09-10T20:00:00.000000Z
                    a\t6.0\t2024-09-12T03:00:00.000000Z
                    a\t3.0\t2024-09-12T14:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testUserRangeReplansUnderLimitAddedWhilePlanningKeepsGapBackfill() throws Exception {
        // A user RANGE refresh planned without REFRESH LIMIT merges empty base partition gaps. If ALTER ... SET
        // REFRESH LIMIT applies and a user backfills into such a gap before the RANGE publishes its floor, the RANGE
        // reads the definition again, sees the limit and re-plans with every gap kept, so the gap backfill survives.
        assertMemoryLeak(() -> {
            createBase("""
                    ('a', 1.0, '2024-09-08T08:30'),
                    ('c', 3.0, '2024-09-10T10:30'),
                    ('e', 5.0, '2024-09-12T12:30')
                    """);
            createView();
            setClock("2024-09-12T15:00:00");
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();
            final MatViewState state = viewState();
            final AtomicBoolean isSeamFired = new AtomicBoolean();
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            runRefresh("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-09-08T00:00' TO '2024-09-13T00:00'", job ->
                    job.setOnBeforeRunningRefreshFloorPublishForTesting(guarded(seamFailure, () -> {
                        job.setOnBeforeRunningRefreshFloorPublishForTesting(null);
                        isSeamFired.set(true);
                        Assert.assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
                        // base max 2024-09-12T12:30 - 2d = 2024-09-10T12:30 -> floor 2024-09-10T12:00
                        setRefreshLimit("2 DAYS");
                        // 2024-09-09 is a base partition gap in the frozen zone
                        insertBackfill("g", "2024-09-09T05:20:00");
                    }))
            );
            rethrow(seamFailure);
            Assert.assertTrue("unlimited user RANGE must hit the floor-publish seam and re-read the definition", isSeamFired.get());
            Assert.assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
            drainWalQueue();
            Assert.assertFalse(state.isInvalid());
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-08T08:00:00.000000Z
                    g\t99.0\t2024-09-09T05:20:00.000000Z
                    c\t3.0\t2024-09-10T10:00:00.000000Z
                    e\t5.0\t2024-09-12T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testUserRangeWithoutLimitCapsGapBackfillAddedMidExecution() throws Exception {
        // A user RANGE refresh that planned without REFRESH LIMIT and saw no limit on its re-read keeps its lowest
        // bucket floor published until unlock: if ALTER ... SET REFRESH LIMIT applies mid-execution, a backfill into a
        // merged gap above that floor is refused instead of accepted and silently deleted, while a backfill below the
        // floor is accepted and survives. Once the RANGE finishes, the gap backfill succeeds.
        oneBucketPerCommit();
        assertMemoryLeak(() -> {
            createBase("""
                    ('a', 1.0, '2024-09-08T08:30'),
                    ('c', 3.0, '2024-09-10T10:30'),
                    ('e', 5.0, '2024-09-12T12:30')
                    """);
            createView();
            setClock("2024-09-12T15:00:00");
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();
            final MatViewState state = viewState();
            final AtomicBoolean isCheckedMidRange = new AtomicBoolean();
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            runRefresh("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-09-08T00:00' TO '2024-09-13T00:00'", job ->
                    job.setOnBatchCommittedForTesting(guarded(seamFailure, () -> {
                        if (isCheckedMidRange.compareAndSet(false, true)) {
                            Assert.assertEquals(ts("2024-09-08T08:00:00"), state.getRunningRefreshFrozenBoundaryFloor());
                            setRefreshLimit("2 DAYS");
                            // gap row above the RANGE's lowest bucket 2024-09-08T08:00 must be refused while RANGE runs
                            assertBackfillRefused("g", "2024-09-09T05:20:00", "2024-09-09T05:00:00", "2024-09-09T06:00:00", "2024-09-08T08:00:00");
                            // row below the RANGE's lowest bucket is accepted and survives
                            insertBackfill("o", "2024-09-07T05:20:00");
                        }
                    }))
            );
            rethrow(seamFailure);
            Assert.assertTrue(isCheckedMidRange.get());
            Assert.assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
            // after unlock, the gap backfill succeeds
            insertBackfill("g", "2024-09-09T05:20:00");
            drainWalQueue();
            Assert.assertFalse(state.isInvalid());
            assertViewRows("""
                    sym\tprice\tts
                    o\t99.0\t2024-09-07T05:20:00.000000Z
                    a\t1.0\t2024-09-08T08:00:00.000000Z
                    g\t99.0\t2024-09-09T05:20:00.000000Z
                    c\t3.0\t2024-09-10T10:00:00.000000Z
                    e\t5.0\t2024-09-12T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testUserRangeRefreshWithLimitPublishesNoFloor() throws Exception {
        // A user REFRESH ... RANGE that already reads a REFRESH LIMIT keeps every base partition gap unmerged and
        // overwrites base-partition buckets in its range whatever the limit, so it publishes no floor and fires
        // neither publication seam.
        oneBucketPerCommit();
        assertMemoryLeak(() -> {
            createUnlimitedView();
            setRefreshLimit("1 HOUR");
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();
            final MatViewState state = viewState();
            final AtomicInteger publications = new AtomicInteger();
            final LongList batchFloors = new LongList();
            runRefresh("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-09-10T08:00' TO '2024-09-10T15:00'", job -> {
                job.setOnBeforeRunningRefreshFloorPublishForTesting(publications::incrementAndGet);
                job.setOnLowestBucketRunningRefreshFloorPublishedForTesting(publications::incrementAndGet);
                job.setOnBatchCommittedForTesting(() -> batchFloors.add(state.getRunningRefreshFrozenBoundaryFloor()));
            });
            Assert.assertEquals(0, publications.get());
            // three buckets with rows, three commits; the seam fires after every commit but the last
            assertNoFloors(batchFloors, 2);
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-10T08:00:00.000000Z
                    a\t2.0\t2024-09-10T11:00:00.000000Z
                    a\t3.0\t2024-09-10T14:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testUserRangeRefreshWithoutLimitPublishesLowestBucketFloor() throws Exception {
        // A user REFRESH ... RANGE that plans without a REFRESH LIMIT merges empty base partition gaps, so it
        // publishes its lowest bucket floor and fires both publication seams to close the race with a concurrent
        // ALTER ... SET REFRESH LIMIT.
        oneBucketPerCommit();
        assertMemoryLeak(() -> {
            createUnlimitedView();
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();
            final MatViewState state = viewState();
            final AtomicInteger publications = new AtomicInteger();
            final LongList batchFloors = new LongList();
            runRefresh("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-09-10T08:00' TO '2024-09-10T15:00'", job -> {
                job.setOnBeforeRunningRefreshFloorPublishForTesting(publications::incrementAndGet);
                job.setOnLowestBucketRunningRefreshFloorPublishedForTesting(publications::incrementAndGet);
                job.setOnBatchCommittedForTesting(() -> batchFloors.add(state.getRunningRefreshFrozenBoundaryFloor()));
            });
            Assert.assertEquals(2, publications.get());
            Assert.assertEquals(2, batchFloors.size());
            Assert.assertEquals(ts("2024-09-10T08:00:00"), batchFloors.getQuick(0));
            Assert.assertEquals(ts("2024-09-10T08:00:00"), batchFloors.getQuick(1));
            Assert.assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-10T08:00:00.000000Z
                    a\t2.0\t2024-09-10T11:00:00.000000Z
                    a\t3.0\t2024-09-10T14:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testValidatorRecordsBeforeSecondRunningFloorRead() throws Exception {
        // The check passes against its own floor 13:00 while the refresh holds its snapshot, base max 11:00, and has
        // not published its floor. Between that check and the record, the refresh publishes 10:00, reads the frontier
        // before the record and replaces [10:00, 12:00). The check records 13:00, reads the floor again, and refuses
        // 11:20: the record stays as the over-pin of a refused race.
        oneBucketPerCommit();
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:30'), ('a', 2.0, '2024-09-10T11:00')");
            createView();
            setRefreshLimit("1 HOUR");
            setClock("2024-09-10T11:30:00");
            final MatViewState state = viewState();
            final CountDownLatch refreshAtPublish = new CountDownLatch(1);
            final CountDownLatch publishReleased = new CountDownLatch(1);
            final CountDownLatch refreshAtFirstBatch = new CountDownLatch(1);
            final CountDownLatch firstBatchReleased = new CountDownLatch(1);
            final AtomicInteger batches = new AtomicInteger();
            final AtomicReference<Throwable> refreshFailure = new AtomicReference<>();
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            try (MatViewRefreshJob job = createMatViewRefreshJob()) {
                job.setOnBeforeRunningRefreshFloorPublishForTesting(() -> {
                    refreshAtPublish.countDown();
                    await(publishReleased);
                });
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
                    execute("INSERT INTO base_price VALUES ('a', 7.0, '2024-09-10T14:00')");
                    applyBaseWalOnly();
                    setClock("2024-09-10T14:30:00");
                    final TableToken viewToken = viewToken();
                    try (WalWriter writer = engine.getWalWriter(viewToken)) {
                        final MatViewBackfillValidator validator = new MatViewBackfillValidator(engine, viewToken);
                        validator.setOnBackfillCheckedForTesting(() -> {
                            publishReleased.countDown();
                            await(refreshAtFirstBatch);
                        });
                        writer.setPreCommitValidator(validator);
                        appendViewRow(writer, "b", "2024-09-10T11:20:00");
                        assertRefused(
                                managedZoneMessage("2024-09-10T11:20:00", "2024-09-10T11:00:00", "2024-09-10T12:00:00", "2024-09-10T10:00:00"),
                                writer::commit
                        );
                        Assert.assertEquals(ts("2024-09-10T13:00:00"), state.getAcceptedBackfillFrontier());
                        Assert.assertFalse(writer.isDistressed());
                        firstBatchReleased.countDown();
                        refreshThread.join(TimeUnit.MINUTES.toMillis(1));
                        Assert.assertFalse(refreshThread.isAlive());
                        // the writer stays usable: the committed floor 10:00 takes 09:20
                        appendViewRow(writer, "c", "2024-09-10T09:20:00");
                        writer.commit();
                    }
                } finally {
                    publishReleased.countDown();
                    firstBatchReleased.countDown();
                    refreshThread.join(TimeUnit.MINUTES.toMillis(1));
                }
            }
            rethrow(refreshFailure);
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    c\t99.0\t2024-09-10T09:20:00.000000Z
                    a\t1.0\t2024-09-10T10:00:00.000000Z
                    a\t2.0\t2024-09-10T11:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testWallClockEscapeHatchRefreshIgnoresAcceptedFrontier() throws Exception {
        // With the wall-clock escape hatch on, the view has no frozen zone: a FULL truncates the view and rebuilds it
        // from now - LIMIT, as it ignores the applied backfill frontier, so it publishes no running floor and folds no
        // accepted-backfill frontier either. Clock 11:30: boundary 10:30, so it rebuilds the 10:00, 11:00 and 20:00
        // buckets; folding the frontier 13:00 would start the rebuild at 12:00 and leave out 10:00 and 11:00.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:30'), ('a', 2.0, '2024-09-10T11:00'), ('a', 3.0, '2024-09-10T20:00')");
            createView();
            setRefreshLimit("1 HOUR");
            // floor: min(20:00, 14:30) - 1h = 13:30 -> 13:00
            setClock("2024-09-10T14:30:00");
            insertBackfill("b", "2024-09-10T11:20:00");
            Assert.assertEquals(ts("2024-09-10T13:00:00"), viewState().getAcceptedBackfillFrontier());
            setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_LIMIT_WALL_CLOCK_ENABLED, "true");
            setClock("2024-09-10T11:30:00");
            final AtomicInteger publications = new AtomicInteger();
            runRefresh("REFRESH MATERIALIZED VIEW price_1h FULL", job -> countPublications(job, publications));
            Assert.assertEquals(0, publications.get());
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-10T10:00:00.000000Z
                    a\t2.0\t2024-09-10T11:00:00.000000Z
                    a\t3.0\t2024-09-10T20:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testWallClockUnlimitedRefreshPublishesNoFloor() throws Exception {
        // With the wall-clock escape hatch on, the check refuses every user row, so a refresh that reads no limit
        // publishes no floor: neither the first build nor the FULL after it fires a publication seam, and neither holds
        // a floor at its batch commits, the FULL's base snapshot or its unlock.
        oneBucketPerCommit();
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_LIMIT_WALL_CLOCK_ENABLED, "true");
            createUnlimitedView();
            final MatViewState state = viewState();
            final AtomicInteger publications = new AtomicInteger();
            final LongList snapshotFloors = new LongList();
            final LongList batchFloors = new LongList();
            final LongList unlockFloors = new LongList();
            for (String refreshSql : new String[]{"REFRESH MATERIALIZED VIEW price_1h INCREMENTAL", "REFRESH MATERIALIZED VIEW price_1h FULL"}) {
                runRefresh(refreshSql, job -> {
                    job.setOnBeforeRunningRefreshFloorPublishForTesting(publications::incrementAndGet);
                    job.setOnAllRowsRunningRefreshFloorPublishedForTesting(publications::incrementAndGet);
                    job.setOnLowestBucketRunningRefreshFloorPublishedForTesting(publications::incrementAndGet);
                    job.setOnBaseReaderSnapshotForTesting(() -> snapshotFloors.add(state.getRunningRefreshFrozenBoundaryFloor()));
                    job.setOnBatchCommittedForTesting(() -> batchFloors.add(state.getRunningRefreshFrozenBoundaryFloor()));
                    state.setOnBeforeUnlockForTesting(() -> unlockFloors.add(state.getRunningRefreshFrozenBoundaryFloor()));
                });
            }
            Assert.assertEquals(0, publications.get());
            assertNoFloors(snapshotFloors, 1);
            // each run: three buckets with rows, three commits; the seam fires after every commit but the last
            assertNoFloors(batchFloors, 4);
            assertNoFloors(unlockFloors, 2);
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-10T08:00:00.000000Z
                    a\t2.0\t2024-09-10T11:00:00.000000Z
                    a\t3.0\t2024-09-10T14:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testZeroCurrentLimitDoesNotFoldFrontierAsAnchor() throws Exception {
        // The removal of the limit applies while a limited FULL runs: the run keeps its 1h definition and folds the
        // frontier under it only. The applied backfill at 11:20 gives the frontier 13:00 and 13:00 - 1h = 12:00; the
        // refresh's own boundary min(20:00, 11:30) - 1h = 10:30 is lower, so it replaces from 12:00. Folding the
        // frontier under the current zero limit would start it at 13:00 and skip the 12:00 bucket.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:30'), ('a', 2.0, '2024-09-10T11:00'), ('a', 3.0, '2024-09-10T12:30'), ('a', 4.0, '2024-09-10T20:00')");
            createView();
            setRefreshLimit("1 HOUR");
            // floor min(20:00, 14:30) - 1h = 13:30 -> 13:00
            setClock("2024-09-10T14:30:00");
            insertBackfill("b", "2024-09-10T11:20:00");
            drainWalQueue();
            setClock("2024-09-10T11:30:00");
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            runRefresh("REFRESH MATERIALIZED VIEW price_1h FULL", job -> job.setOnBaseReaderSnapshotForTesting(guarded(seamFailure, () -> {
                job.setOnBaseReaderSnapshotForTesting(null);
                setRefreshLimit("0 HOUR");
            })));
            rethrow(seamFailure);
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-10T11:20:00.000000Z
                    a\t3.0\t2024-09-10T12:00:00.000000Z
                    a\t4.0\t2024-09-10T20:00:00.000000Z
                    """);
        });
    }

    private static void applyBaseWalOnly() {
        try (ApplyWal2TableJob job = createWalApplyJob()) {
            job.applyWalDirect(engine.verifyTableName("base_price"), Job.RUNNING_STATUS);
        }
    }

    private static void armInsertBeforeUnlock(String viewName, AtomicInteger runs, AtomicReference<Throwable> seamFailure) {
        final MatViewState state = engine.getMatViewStateStore().getViewState(engine.verifyTableName(viewName));
        state.setOnBeforeUnlockForTesting(guarded(seamFailure, () -> {
            Assert.assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
            execute("INSERT INTO " + viewName + " VALUES ('b" + runs.getAndIncrement() + "', 99.0, '2024-09-10T11:20')");
        }));
    }

    // The floors that a seam recorded: as many as expected, each none.
    private static void assertNoFloors(LongList floors, int expectedCount) {
        Assert.assertEquals(expectedCount, floors.size());
        for (int i = 0; i < expectedCount; i++) {
            Assert.assertEquals(Numbers.LONG_NULL, floors.getQuick(i));
        }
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

    private static void closeRuntime(FiberRuntime runtime) throws Exception {
        runtime.beginQuiesce();
        TestUtils.assertEventually(() -> {
            runtime.drain(8);
            Assert.assertEquals(FiberRuntimeState.CLOSED, runtime.state());
        });
    }

    // Counts the publications of the running refresh floor.
    private static void countPublications(MatViewRefreshJob job, AtomicInteger publications) {
        job.setOnRunningRefreshFloorPublishedForTesting(publications::incrementAndGet);
    }

    private static void createView() throws Exception {
        execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
        drainWalQueue();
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
                return "mat-view-backfill-fiber-test";
            }

            @Override
            public int getWorkerCount() {
                return 1;
            }

            @Override
            public WorkerPoolMode getWorkerPoolMode() {
                return WorkerPoolMode.FIBER_HOST;
            }
        });
    }

    // one bucket per query step and one row per batch, so a refresh commits once per bucket and onBatchCommitted
    // fires between its buckets
    private static void oneBucketPerCommit() {
        setProperty(PropertyKey.CAIRO_MAT_VIEW_ROWS_PER_QUERY_ESTIMATE, 1);
        setProperty(PropertyKey.CAIRO_MAT_VIEW_INSERT_AS_SELECT_BATCH_SIZE, 1);
    }

    private static MatViewState restartedViewState(CairoEngine restarted) {
        return restartedViewState(restarted, "price_1h");
    }

    private static MatViewState restartedViewState(CairoEngine restarted, String viewName) {
        final MatViewState state = restarted.getMatViewStateStore().getViewState(restarted.verifyTableName(viewName));
        Assert.assertNotNull(state);
        return state;
    }

    private static void rethrow(AtomicReference<Throwable> failure) {
        final Throwable th = failure.get();
        if (th != null) {
            throw new AssertionError(th);
        }
    }

    // Runs the queued refresh on a fiber host's fiber, drained on this thread as on an unstarted host, see
    // MatViewFiberRefreshTest.
    private static void runOnFiber() throws Exception {
        final WorkerPool pool = newFiberHostPool();
        final FiberRuntime runtime = pool.getFiberRuntime();
        final MatViewRefreshJob job = new MatViewRefreshJob(engine, 1, runtime);
        pool.assign(job);
        try {
            Assert.assertTrue(job.run());
            TestUtils.assertEventually(() -> {
                runtime.drain(8);
                Assert.assertEquals(0, runtime.getOutstandingTaskCount());
            });
            Assert.assertEquals(1, runtime.getMountCount());
            // the refresh was the only task
            Assert.assertFalse(job.run());
        } finally {
            closeRuntime(runtime);
            Assert.assertTrue(pool.haltWithin(TimeUnit.SECONDS.toNanos(10)));
        }
    }

    private static void runRefresh(String refreshSql, Consumer<MatViewRefreshJob> seams) throws Exception {
        execute(refreshSql);
        try (MatViewRefreshJob job = createMatViewRefreshJob()) {
            seams.accept(job);
            drainMatViewQueue(job);
        }
    }

    private static void setClock(String ts) {
        currentMicros = parseFloorPartialTimestamp(ts + ".000000Z");
    }

    private static void setRefreshLimit(String limit) throws Exception {
        execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT " + limit);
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

    // Inside a run: a base row at 14:00 applies and the clock reads 14:30, so the check's own floor is
    // min(14:00, 14:30) - 1h = 13:00.
    private void advanceBaseAndClockDuringRun() throws Exception {
        execute("INSERT INTO base_price VALUES ('a', 7.0, '2024-09-10T14:00')");
        applyBaseWalOnly();
        setClock("2024-09-10T14:30:00");
    }

    // Commits, unapplied: a backfill at 11:20, a definition event, a backfill at 09:20, a refresh commit and a range
    // replace commit. Returns the definition event's seqTxn.
    private long appendBackfillsAroundDefinition() throws Exception {
        insertBackfill("b", "2024-09-10T11:20:00");
        final long definitionSeqTxn;
        try (WalWriter writer = engine.getWalWriter(viewToken())) {
            definitionSeqTxn = writer.appendMatViewDefinition("base_price", VIEW_SQL, false, MatViewState.BASE_TABLE_ID_UNKNOWN, 0);
        }
        insertBackfill("c", "2024-09-10T09:20:00");
        try (WalWriter writer = engine.getWalWriter(viewToken())) {
            appendViewRow(writer, "a", "2024-09-10T20:00:00");
            writer.commitMatView(
                    engine.getTableSequencerAPI().lastTxn(engine.verifyTableName("base_price")),
                    parseFloorPartialTimestamp("2024-09-10T14:30:00.000000Z"),
                    Numbers.LONG_NULL,
                    ts("2024-09-10T20:00:00"),
                    ts("2024-09-10T21:00:00")
            );
            appendViewRow(writer, "a", "2024-09-10T19:00:00");
            writer.commitWithParams(ts("2024-09-10T19:00:00"), ts("2024-09-10T20:00:00"), WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE);
        }
        return definitionSeqTxn;
    }

    private void appendViewRow(WalWriter writer, String sym, String ts) {
        final TableWriter.Row row = writer.newRow(ts(ts));
        row.putSym(0, sym);
        row.putDouble(1, 99.0);
        row.append();
    }

    private void assertBackfillMaxTs(String expected) throws Exception {
        assertQuery("SELECT backfill_max_ts FROM materialized_views() WHERE view_name = 'price_1h'").noLeakCheck().noRandomAccess().returns(
                "backfill_max_ts\n" + expected + "\n"
        );
    }

    private void assertBackfillRefused(String sym, String ts, String bucketLo, String bucketHi, String floor) {
        assertRefused(managedZoneMessage(ts, bucketLo, bucketHi, floor), () -> insertBackfill(sym, ts));
    }

    private void assertManagedZoneMatchesBase(String boundary) throws Exception {
        assertSqlCursors(
                "SELECT sym, last(price) AS price, ts FROM base_price WHERE ts >= '" + fmt(boundary) + "' SAMPLE BY 1h",
                "SELECT sym, price, ts FROM price_1h WHERE ts >= '" + fmt(boundary) + "'"
        );
    }

    // REFRESH LIMIT 2 MONTHS on a day view. The backfill is accepted against the base's newest row; after the newest
    // partition is dropped, the FULL anchors on 09-15T10:00, two months below which lies the month-end bucket, and the
    // frontier keeps that bucket out of its range. With isRestartedBeforeFull, the engine restarts between the drop and
    // the FULL, and the boot load seeds the frontier from the unapplied backfill.
    private void assertMonthsLimitAcceptedFrontierKeepsMonthEndBucket(boolean isRestartedBeforeFull) throws Exception {
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-07-01T10:00'), ('a', 2.0, '2024-09-15T10:00'), ('a', 3.0, '2024-10-05T10:00')");
            execute("CREATE MATERIALIZED VIEW price_1d REFRESH MANUAL DEFERRED AS (SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1d) PARTITION BY MONTH");
            drainWalQueue();
            execute("ALTER MATERIALIZED VIEW price_1d SET REFRESH LIMIT 2 MONTHS");
            drainWalQueue();
            // floor: addMonths(min(10-05T10:00, 10-05T12:00), -2) = 08-05T10:00 -> 08-05
            setClock("2024-10-05T12:00:00");
            execute("ALTER MATERIALIZED VIEW price_1d SUSPEND WAL");
            // bucket [07-30, 07-31) ends at 07-31; addMonths(07-31, 2) clamps to 09-30, whose inverse 07-30 falls
            // short of 07-31, so the anchor moves one day on to 10-01, whose inverse is 08-01
            execute("INSERT INTO price_1d VALUES ('b', 99.0, '2024-07-30T05:00')");
            final MatViewState state = engine.getMatViewStateStore().getViewState(engine.verifyTableName("price_1d"));
            Assert.assertEquals(ts("2024-10-01T00:00:00"), state.getAcceptedBackfillFrontier());
            execute("ALTER TABLE base_price DROP PARTITION LIST '2024-10-05'");
            drainWalQueue();
            // The FULL anchors on 09-15T10:00: boundary 07-15T10:00, floor 07-15. The frontier lifts it to 08-01.
            final String expectedRows = """
                    sym\tprice\tts
                    b\t99.0\t2024-07-30T05:00:00.000000Z
                    a\t2.0\t2024-09-15T00:00:00.000000Z
                    """;
            if (isRestartedBeforeFull) {
                restartEngine((restarted, context) -> {
                    final MatViewState restartedState = restartedViewState(restarted, "price_1d");
                    Assert.assertEquals(ts("2024-10-01T00:00:00"), restartedState.getAcceptedBackfillFrontier());
                    Assert.assertEquals(Long.MIN_VALUE, restartedState.getBackfillFrontier());
                    assertRowsAfterFullThenResume(restarted, context, "price_1d", expectedRows);
                });
            } else {
                assertRowsAfterFullThenResume(engine, sqlExecutionContext, "price_1d", expectedRows);
            }
        });
    }

    // The check runs after the refresh took its snapshot, base max 11:00, and before it published its floor 10:00: it
    // accepts 11:20 under its own floor min(14:00, 14:30) - 1h = 13:00 and records 13:00. The refresh publishes and then
    // reads the frontier: its boundary rises to 12:00, past the snapshot's newest row, and it replaces nothing. The next
    // refresh materializes the 14:00 bucket only.
    private void assertRefreshFoldsRowAcceptedBeforeItsPublication(String refreshKind) throws Exception {
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:30'), ('a', 2.0, '2024-09-10T11:00')");
            createView();
            setRefreshLimit("1 HOUR");
            setClock("2024-09-10T11:30:00");
            final MatViewState state = viewState();
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            final LongList publishedFloors = new LongList();
            runRefresh("REFRESH MATERIALIZED VIEW price_1h " + refreshKind, job -> {
                final Runnable backfill = guarded(seamFailure, () -> {
                    Assert.assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
                    advanceBaseAndClockDuringRun();
                    insertBackfill("b", "2024-09-10T11:20:00");
                    Assert.assertEquals(ts("2024-09-10T13:00:00"), state.getAcceptedBackfillFrontier());
                });
                if ("FULL".equals(refreshKind)) {
                    job.setOnBaseReaderSnapshotForTesting(backfill);
                } else {
                    job.setOnBeforeRunningRefreshFloorPublishForTesting(backfill);
                }
                job.setOnRunningRefreshFloorPublishedForTesting(() -> publishedFloors.add(state.getRunningRefreshFrozenBoundaryFloor()));
            });
            rethrow(seamFailure);
            Assert.assertEquals(1, publishedFloors.size());
            Assert.assertEquals(ts("2024-09-10T10:00:00"), publishedFloors.getQuick(0));
            Assert.assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-10T11:20:00.000000Z
                    """);
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainWalAndMatViewQueues();
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-10T11:20:00.000000Z
                    a\t7.0\t2024-09-10T14:00:00.000000Z
                    """);
        });
    }

    // Runs the refresh with batch-committed seam that, at the first batch commit of a run that replaces [10:00, 12:00)
    // under the published floor 10:00, moves the base and the clock forward and backfills: 11:20 is refused at the
    // running floor although the own floor is 13:00, 09:20 is accepted and survives. After the run the committed
    // floor 10:00 refuses 11:20 again, as before the change.
    private void assertRowAboveRunningFloorRefusedDuringRun(String refreshSql) throws Exception {
        final MatViewState state = viewState();
        final AtomicInteger batches = new AtomicInteger();
        final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
        runRefresh(refreshSql, job -> job.setOnBatchCommittedForTesting(guarded(seamFailure, () -> {
            if (batches.getAndIncrement() == 0) {
                Assert.assertEquals(ts("2024-09-10T10:00:00"), state.getRunningRefreshFrozenBoundaryFloor());
                advanceBaseAndClockDuringRun();
                assertBackfillRefused("b", "2024-09-10T11:20:00", "2024-09-10T11:00:00", "2024-09-10T12:00:00", "2024-09-10T10:00:00");
                insertBackfill("c", "2024-09-10T09:20:00");
                assertBackfillMaxTs("2024-09-10T10:00:00.000000Z");
            }
        })));
        rethrow(seamFailure);
        // two buckets, two commits; the seam fires after every commit but the last
        Assert.assertEquals(1, batches.get());
        Assert.assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
        drainWalQueue();
        assertBackfillRefused("b", "2024-09-10T11:20:00", "2024-09-10T11:00:00", "2024-09-10T12:00:00", "2024-09-10T10:00:00");
        assertViewRows("""
                sym\tprice\tts
                c\t99.0\t2024-09-10T09:20:00.000000Z
                a\t1.0\t2024-09-10T10:00:00.000000Z
                a\t2.0\t2024-09-10T11:00:00.000000Z
                """);
    }

    // Runs REFRESH FULL on the view while its WAL holds the backfill unapplied, then RESUME WAL, and asserts the view's
    // rows.
    private void assertRowsAfterFullThenResume(CairoEngine engine, SqlExecutionContext context, String viewName, String expectedRows) throws Exception {
        engine.execute("REFRESH MATERIALIZED VIEW " + viewName + " FULL", context);
        drainMatViewQueue(engine);
        engine.execute("ALTER MATERIALIZED VIEW " + viewName + " RESUME WAL", context);
        drainWalQueue(engine);
        assertQuery(viewName + " ORDER BY ts, sym").withEngine(engine).withContext(context).timestamp("ts").noLeakCheck().expectSize().returns(replaceTs(expectedRows));
    }

    // A run that published its floor and then fails leaves no floor behind: after the unlock the check judges 11:20 by
    // its own floor 13:00 and the committed floor, which the failed run never published, so it accepts it, as without
    // a running refresh. The failure invalidates the view, which keeps the failed run's first batch [10:00, 11:00).
    private void assertRunningFloorClearedAtUnlockAfterFailure(String refreshKind) throws Exception {
        oneBucketPerCommit();
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:30'), ('a', 2.0, '2024-09-10T11:00')");
            createView();
            setRefreshLimit("1 HOUR");
            setClock("2024-09-10T11:30:00");
            final MatViewState state = viewState();
            final AtomicInteger batches = new AtomicInteger();
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            runRefresh("REFRESH MATERIALIZED VIEW price_1h " + refreshKind, job -> job.setOnBatchCommittedForTesting(() -> {
                if (batches.getAndIncrement() == 0) {
                    guarded(seamFailure, () -> {
                        advanceBaseAndClockDuringRun();
                        assertBackfillRefused("b", "2024-09-10T11:20:00", "2024-09-10T11:00:00", "2024-09-10T12:00:00", "2024-09-10T10:00:00");
                    }).run();
                    throw CairoException.nonCritical().put("simulated refresh failure");
                }
            }));
            rethrow(seamFailure);
            Assert.assertEquals(1, batches.get());
            Assert.assertTrue(state.isInvalid());
            Assert.assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
            Assert.assertEquals(Numbers.LONG_NULL, state.getLastRefreshFrozenBoundaryFloor());
            insertBackfill("b", "2024-09-10T11:20:00");
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-10T10:00:00.000000Z
                    b\t99.0\t2024-09-10T11:20:00.000000Z
                    """);
        });
    }

    // The first refresh under 3h read its definition; then ALTER shrinks the limit to 1h and a backfill checks under 1h
    // before the refresh publishes its floor: own floor min(12:30, 12:45) - 1h = 11:30 -> 11:00, no committed floor, so
    // 10:20 is accepted with the frontier 11:00 + 1h = 12:00. The 3h refresh stages 12:30 - 3h = 09:30 -> 09:00, then
    // folds the frontier under the current 1h limit as well: 12:00 - 1h = 11:00, where its range starts.
    private void assertShrinkAppliedAfterRunReadItsDefinitionKeepsBackfill(String refreshKind) throws Exception {
        oneBucketPerCommit();
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T09:30'), ('a', 2.0, '2024-09-10T10:30'), ('a', 3.0, '2024-09-10T11:30'), ('a', 4.0, '2024-09-10T12:30')");
            createView();
            setRefreshLimit("3 HOURS");
            setClock("2024-09-10T12:45:00");
            final MatViewState state = viewState();
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            final LongList publishedFloors = new LongList();
            runRefresh("REFRESH MATERIALIZED VIEW price_1h " + refreshKind, job -> {
                final Runnable shrinkAndBackfill = guarded(seamFailure, () -> {
                    setRefreshLimit("1 HOUR");
                    insertBackfill("b", "2024-09-10T10:20:00");
                    Assert.assertEquals(ts("2024-09-10T12:00:00"), state.getAcceptedBackfillFrontier());
                });
                if ("FULL".equals(refreshKind)) {
                    job.setOnBaseReaderSnapshotForTesting(shrinkAndBackfill);
                } else {
                    job.setOnBeforeRunningRefreshFloorPublishForTesting(shrinkAndBackfill);
                }
                job.setOnRunningRefreshFloorPublishedForTesting(() -> publishedFloors.add(state.getRunningRefreshFrozenBoundaryFloor()));
            });
            rethrow(seamFailure);
            Assert.assertEquals(1, publishedFloors.size());
            Assert.assertEquals(ts("2024-09-10T09:00:00"), publishedFloors.getQuick(0));
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-10T10:20:00.000000Z
                    a\t3.0\t2024-09-10T11:00:00.000000Z
                    a\t4.0\t2024-09-10T12:00:00.000000Z
                    """);
            Assert.assertEquals(ts("2024-09-10T09:00:00"), state.getLastRefreshFrozenBoundaryFloor());
            Assert.assertEquals(3, state.getLastRefreshFrozenBoundaryLimitHoursOrMonths());
        });
    }

    // ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin' with REFRESH LIMIT 1 DAY: the day buckets start at local midnight,
    // 22:00Z in summer time and 23:00Z in winter time. The backfill is accepted against the base's newest row; after the
    // newest partition is dropped, the FULL anchors on the base's remaining row, a day below, and the frontier keeps the
    // backfill's bucket out of its range. With isRestartedBeforeFull, the engine restarts between the drop and the FULL,
    // and the boot load seeds the frontier from the unapplied backfill.
    private void assertTimeZoneGridAcceptedFrontier(
            String baseRows,
            String clock,
            String backfillTs,
            String droppedPartition,
            String expectedFrontier,
            boolean isRestartedBeforeFull
    ) throws Exception {
        assertMemoryLeak(() -> {
            createBase(baseRows);
            execute("CREATE MATERIALIZED VIEW price_1d REFRESH MANUAL DEFERRED AS (SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin') PARTITION BY MONTH");
            drainWalQueue();
            execute("ALTER MATERIALIZED VIEW price_1d SET REFRESH LIMIT 1 DAY");
            drainWalQueue();
            setClock(clock);
            execute("ALTER MATERIALIZED VIEW price_1d SUSPEND WAL");
            execute("INSERT INTO price_1d VALUES ('b', 99.0, '" + backfillTs + "')");
            final MatViewState state = engine.getMatViewStateStore().getViewState(engine.verifyTableName("price_1d"));
            Assert.assertEquals(ts(expectedFrontier), state.getAcceptedBackfillFrontier());
            execute("ALTER TABLE base_price DROP PARTITION LIST '" + droppedPartition + "'");
            drainWalQueue();
            final String expectedRows = "sym\tprice\tts\nb\t99.0\t" + backfillTs + ":00.000000Z\n";
            if (isRestartedBeforeFull) {
                restartEngine((restarted, context) -> {
                    final MatViewState restartedState = restartedViewState(restarted, "price_1d");
                    Assert.assertEquals(ts(expectedFrontier), restartedState.getAcceptedBackfillFrontier());
                    Assert.assertEquals(Long.MIN_VALUE, restartedState.getBackfillFrontier());
                    assertRowsAfterFullThenResume(restarted, context, "price_1d", expectedRows);
                });
            } else {
                assertRowsAfterFullThenResume(engine, sqlExecutionContext, "price_1d", expectedRows);
            }
        });
    }

    private void assertViewRows(String expected) throws Exception {
        assertQuery("price_1h ORDER BY ts, sym").timestamp("ts").noLeakCheck().expectSize().returns(replaceTs(expected));
    }

    // Inside a refresh of createBuiltViewWithNewBaseRows() that replaces from 09:00, after ALTER added a limit of 1
    // hour: own floor min(14:00, 14:30) - 1h = 13:00. 12:20, in the bucket that the refresh replaces last, and 10:20 are
    // refused at 09:00; 08:20, whose bucket ends at 09:00, and 06:20 are accepted.
    private void backfillAroundIncrementalFloor() throws Exception {
        assertBackfillRefused("s", "2024-09-10T12:20:00", "2024-09-10T12:00:00", "2024-09-10T13:00:00", "2024-09-10T09:00:00");
        assertBackfillRefused("r", "2024-09-10T10:20:00", "2024-09-10T10:00:00", "2024-09-10T11:00:00", "2024-09-10T09:00:00");
        insertBackfill("f", "2024-09-10T08:20:00");
        insertBackfill("o", "2024-09-10T06:20:00");
    }

    // Commits the rows one by one on one view writer, each in the 09:00 bucket.
    private void commitBackfillRows(int count) {
        try (WalWriter writer = engine.getWalWriter(viewToken())) {
            for (int i = 0; i < count; i++) {
                appendViewRow(writer, "b", "2024-09-10T09:20:00");
                writer.commit();
            }
        }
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
        if (rows != null) {
            execute("INSERT INTO base_price VALUES " + rows);
        }
        drainWalQueue();
    }

    // A view without a limit, built at 14:30 over base rows at 08:30 and 14:00, so it holds the 08:00 and 14:00
    // buckets; then base rows at 09:30 and 12:30 commit in one transaction, which the next incremental refresh replaces
    // from 09:00.
    private void createBuiltViewWithNewBaseRows() throws Exception {
        createBase("('a', 1.0, '2024-09-10T08:30'), ('a', 3.0, '2024-09-10T14:00')");
        createView();
        setClock("2024-09-10T14:30:00");
        execute("REFRESH MATERIALIZED VIEW price_1h FULL");
        drainWalAndMatViewQueues();
        execute("INSERT INTO base_price VALUES ('a', 5.0, '2024-09-10T09:30'), ('a', 6.0, '2024-09-10T12:30')");
        drainWalQueue();
    }

    // Base rows at 08:30, 11:00 and 14:00, a view without a limit that is not built, and the clock at 14:30: once ALTER
    // adds a limit of 1 hour, the check's own floor is min(14:00, 14:30) - 1h = 13:00.
    private void createUnlimitedView() throws Exception {
        createBase("('a', 1.0, '2024-09-10T08:30'), ('a', 2.0, '2024-09-10T11:00'), ('a', 3.0, '2024-09-10T14:00')");
        createView();
        setClock("2024-09-10T14:30:00");
    }

    private void executeBackfillInsert(InsertOperation insert, String sym, String ts) throws Exception {
        bindVariableService.setStr("sym", sym);
        bindVariableService.setTimestamp("ts", parseFloorPartialTimestamp(ts));
        insert.execute(sqlExecutionContext);
    }

    private String fmt(String ts) {
        return ts + (ColumnType.isTimestampMicro(timestampType.getTimestampType()) ? ".000000Z" : ".000000000Z");
    }

    private void insertBackfill(String sym, String ts) throws Exception {
        execute("INSERT INTO price_1h VALUES ('" + sym + "', 99.0, '" + ts + "')");
    }

    private String managedZoneMessage(String maxRowTs, String rowBucketLo, String rowBucketHi, String boundaryBucketFloor) {
        return managedZoneMessage("price_1h", maxRowTs, rowBucketLo, rowBucketHi, boundaryBucketFloor);
    }

    private String managedZoneMessage(String viewName, String maxRowTs, String rowBucketLo, String rowBucketHi, String boundaryBucketFloor) {
        return "backfill row falls in or past the managed zone of materialized view [view=" + viewName + ", maxRowTs=" + fmt(maxRowTs)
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

    private long ts(String ts) {
        return timestampType.getDriver().fromMicros(parseFloorPartialTimestamp(ts + ".000000Z"));
    }

    @FunctionalInterface
    private interface RestartedEngineCheck {
        void run(CairoEngine restarted, SqlExecutionContext context) throws Exception;
    }
}
