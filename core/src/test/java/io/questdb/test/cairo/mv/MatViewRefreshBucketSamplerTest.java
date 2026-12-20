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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.O3PartitionJob;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.mv.ForwardingMatViewStateStore;
import io.questdb.cairo.mv.MatViewDefinition;
import io.questdb.cairo.mv.MatViewRefreshJob;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.mv.MatViewStateStore;
import io.questdb.cairo.mv.MatViewStateStoreImpl;
import io.questdb.cairo.mv.MatViewTimerJob;
import io.questdb.cairo.mv.NoOpMatViewStateStore;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.groupby.TimestampSampler;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.TestTimestampType;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * The refresh of a materialized view with {@code REFRESH LIMIT} rounds its frozen-zone floors on the view's bucket
 * grid. It keeps the bucket sampler of that grid on the view's state, under the view latch: the first refresh that
 * rounds a floor under a definition builds it, and every later refresh under the same definition reuses it, whichever
 * job or thread runs it. A refresh under another definition builds a new one, and so does the state of a promoted
 * store, which shares the definition with the old store's state while a refresh of the old state can still run. A
 * refresh without REFRESH LIMIT builds none.
 * <p>
 * Setup unless a test says otherwise: base rows at 2024-09-08T12:00 and 2024-09-13T12:00, a MANUAL DEFERRED view with
 * {@code REFRESH LIMIT 48 HOURS} and the clock at 2024-09-13T12:30. A refresh's floor is the bucket floor of
 * {@code min(max(base_ts), now) - LIMIT} on the view's grid, raised to the floor that the last refresh committed under
 * the same LIMIT; a test reads it after each refresh as the floor the refresh committed. A refresh pass inserts a base
 * row with the price 5.0 and sets the clock 30 minutes past it, which moves the anchor to the row. The expected floors
 * are calendar arithmetic, the time zone ones checked against the zones' rules: Europe/Berlin is UTC+2 in summer time
 * and UTC+1 in winter time, and moves its clocks at 01:00Z on 2023-03-26, 2023-10-29, 2024-03-31 and 2024-10-27, so
 * that none of its shifts meets a day boundary; Africa/Cairo moves its clocks back at local midnight, at
 * 2023-10-26T21:00Z and 2024-10-31T21:00Z, where the refresh's iterator folds the repeated hour into the bucket below:
 * the floor of the local day that follows the shift is the start of the day before.
 */
@RunWith(Parameterized.class)
public class MatViewRefreshBucketSamplerTest extends AbstractCairoTest {
    private static final String BASE_ROWS = "('a', 1.0, '2024-09-08T12:00'), ('a', 3.0, '2024-09-13T12:00')";
    private static final String CLOCK = "2024-09-13T12:30:00";
    // the refresh rounds this grid's floors with a RefreshGridSampler, which walks the refresh's time zone iterator
    private static final String DST_ZONE_DAY = "SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'";
    private static final String FIXED_ZONE_DAY = "SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE '+02:00'";
    private static final long HAND_OFF_TIMEOUT_SECONDS = 60;
    private static final int MEASURED_PASSES = 50;
    private static final int WARMUP_PASSES = 30;
    private static ForwardingMatViewStateStore forwardingStore;
    private final TestTimestampType timestampType;

    public MatViewRefreshBucketSamplerTest(TestTimestampType timestampType) {
        this.timestampType = timestampType;
    }

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> params() {
        return Arrays.asList(new Object[][]{
                {TestTimestampType.MICRO}, {TestTimestampType.NANO}
        });
    }

    @BeforeClass
    public static void setUpStatic() throws Exception {
        AbstractCairoTest.engineFactory = conf -> new CairoEngine(conf) {
            @Override
            protected MatViewStateStore createMatViewStateStore() {
                forwardingStore = new ForwardingMatViewStateStore(super.createMatViewStateStore());
                return forwardingStore;
            }
        };
        AbstractCairoTest.setUpStatic();
    }

    @AfterClass
    public static void tearDownStatic() {
        AbstractCairoTest.tearDownStatic();
        AbstractCairoTest.engineFactory = null;
        forwardingStore = null;
    }

    @Override
    @Before
    public void setUp() {
        super.setUp();
        // a test that failed while the node was a replica leaves the no-op store installed
        if (!(forwardingStore.getDelegate() instanceof MatViewStateStoreImpl)) {
            forwardingStore.swapDelegate(new MatViewStateStoreImpl(engine));
        }
    }

    @Test
    public void testEmptyBaseRefreshKeepsBucketSampler() throws Exception {
        // The FULL refresh of a view over an empty base runs the REFRESH LIMIT block, on the clock as its anchor, and
        // builds the sampler, but it replaces nothing, so it commits no floor. The refresh of the first base rows
        // reuses the sampler and commits the floor of min(2024-09-13T12:00, 2024-09-13T12:30) - 48h.
        assertMemoryLeak(() -> {
            createBase(null);
            createView("v", "SAMPLE BY 1h", "48 HOURS");
            drainWalQueue();
            setClock(CLOCK);
            final MatViewState state = viewState("v");
            try (MatViewRefreshJob job = createMatViewRefreshJob()) {
                refresh(job, "v", "FULL");
                final TimestampSampler sampler = state.getRefreshBucketSamplerForTesting();
                Assert.assertNotNull(sampler);
                Assert.assertEquals(Numbers.LONG_NULL, state.getLastRefreshFrozenBoundaryFloor());

                execute("INSERT INTO base_price VALUES " + BASE_ROWS);
                drainWalQueue();
                refresh(job, "v", "INCREMENTAL");
                Assert.assertSame(sampler, state.getRefreshBucketSamplerForTesting());
                assertCommittedFloor(state, "2024-09-11T12:00:00", 48);
            }
            assertViewRows("v", """
                    sym\tprice\tts
                    a\t3.0\t2024-09-13T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testGetRefreshBucketSamplerKeysOnDefinition() {
        // The state keeps one sampler, with the definition it was built for: a call under that definition returns it,
        // and a call under another definition, even one on the same grid, builds one for it. The caller holds the
        // latch. Both definitions bucket by UTC hours.
        final TableToken viewToken = new TableToken("v", "v~1", null, 1, TableToken.Type.MAT_VIEW, true, false, false, true);
        final MatViewDefinition firstDefinition = new MatViewDefinition();
        initDefinition(firstDefinition, viewToken);
        final MatViewDefinition secondDefinition = firstDefinition.updateRefreshLimit(24);
        final MatViewState state = new MatViewState(firstDefinition, null);
        Assert.assertThrows(AssertionError.class, () -> state.getRefreshBucketSampler(firstDefinition));
        Assert.assertNull(state.getRefreshBucketSamplerForTesting());

        Assert.assertTrue(state.tryLock());
        try {
            final TimestampSampler firstSampler = state.getRefreshBucketSampler(firstDefinition);
            Assert.assertNotNull(firstSampler);
            Assert.assertEquals(ts("2024-09-11T12:00:00"), firstSampler.round(ts("2024-09-11T12:40:00")));
            Assert.assertSame(firstSampler, state.getRefreshBucketSampler(firstDefinition));
            Assert.assertSame(firstSampler, state.getRefreshBucketSamplerForTesting());

            final TimestampSampler secondSampler = state.getRefreshBucketSampler(secondDefinition);
            Assert.assertNotNull(secondSampler);
            Assert.assertNotSame(firstSampler, secondSampler);
            Assert.assertEquals(ts("2024-09-11T12:00:00"), secondSampler.round(ts("2024-09-11T12:40:00")));
            Assert.assertSame(secondSampler, state.getRefreshBucketSampler(secondDefinition));

            final TimestampSampler thirdSampler = state.getRefreshBucketSampler(firstDefinition);
            Assert.assertNotNull(thirdSampler);
            Assert.assertNotSame(firstSampler, thirdSampler);
            Assert.assertNotSame(secondSampler, thirdSampler);
            Assert.assertEquals(ts("2024-09-11T13:00:00"), thirdSampler.round(ts("2024-09-11T13:00:00")));
            Assert.assertSame(thirdSampler, state.getRefreshBucketSamplerForTesting());
        } finally {
            state.unlock();
        }
        Assert.assertThrows(AssertionError.class, () -> state.getRefreshBucketSampler(firstDefinition));
    }

    @Test
    public void testPeriodRefreshReusesBucketSampler() throws Exception {
        // IMMEDIATE PERIOD (LENGTH 1d) with LIMIT 24h, which covers the period; D = 2024-09-10. The view's first build at
        // D 08:00 ran without the limit, so the period timer's refresh at D+1 10:00 is the first refresh under the
        // limit: it builds the sampler before it publishes the floor of its lowest bucket, lastPeriodHi D 00:00 on the
        // hour grid. The base commit's incremental refresh after it reuses the sampler: it rounds its floor, but the
        // period it reaches, which ends at D+1 00:00, is refreshed already, so it replaces nothing and publishes no
        // floor. The period refresh at D+2 00:00 reuses it for the floor D+1 00:00.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-09T12:00'), ('a', 2.0, '2024-09-10T03:00')");
            setClock("2024-09-10T08:00:00");
            execute("CREATE MATERIALIZED VIEW v REFRESH IMMEDIATE PERIOD (LENGTH 1d) AS (" + viewSql("SAMPLE BY 1h") + ") PARTITION BY DAY");
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            drainMatViewTimerQueue(timerJob);
            drainWalAndMatViewQueues();
            final MatViewState state = viewState("v");
            Assert.assertEquals(ts("2024-09-10T00:00:00"), state.getLastPeriodHi());
            setRefreshLimit("v", "24 HOURS");
            Assert.assertNull(state.getRefreshBucketSamplerForTesting());

            final LongList publishedFloors = new LongList();
            final ObjList<TimestampSampler> publishingSamplers = new ObjList<>();
            try (MatViewRefreshJob job = createMatViewRefreshJob()) {
                job.setOnRunningRefreshFloorPublishedForTesting(() -> {
                    publishedFloors.add(state.getRunningRefreshFrozenBoundaryFloor());
                    publishingSamplers.add(state.getRefreshBucketSamplerForTesting());
                });
                setClock("2024-09-11T10:00:00");
                drainMatViewTimerQueue(timerJob);
                drainMatViewQueue(job);
                drainWalQueue();
                Assert.assertEquals(ts("2024-09-11T00:00:00"), state.getLastPeriodHi());
                Assert.assertEquals(1, publishedFloors.size());
                Assert.assertEquals(ts("2024-09-10T00:00:00"), publishedFloors.getQuick(0));
                final TimestampSampler sampler = publishingSamplers.getQuick(0);
                Assert.assertNotNull(sampler);
                Assert.assertSame(sampler, state.getRefreshBucketSamplerForTesting());

                execute("INSERT INTO base_price VALUES ('a', 3.0, '2024-09-11T09:59')");
                drainWalQueue();
                drainMatViewQueue(job);
                drainWalQueue();
                Assert.assertEquals(baseTableTxn(), state.getLastRefreshBaseTxn());
                Assert.assertEquals(1, publishedFloors.size());
                Assert.assertSame(sampler, state.getRefreshBucketSamplerForTesting());

                setClock("2024-09-12T00:00:00");
                drainMatViewTimerQueue(timerJob);
                drainMatViewQueue(job);
                drainWalQueue();
                Assert.assertEquals(ts("2024-09-12T00:00:00"), state.getLastPeriodHi());
                Assert.assertEquals(2, publishedFloors.size());
                Assert.assertEquals(ts("2024-09-11T00:00:00"), publishedFloors.getQuick(1));
                Assert.assertSame(sampler, publishingSamplers.getQuick(1));
                Assert.assertSame(sampler, state.getRefreshBucketSamplerForTesting());
            }
            assertViewRows("v", """
                    sym\tprice\tts
                    a\t1.0\t2024-09-09T12:00:00.000000Z
                    a\t2.0\t2024-09-10T03:00:00.000000Z
                    a\t3.0\t2024-09-11T09:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testPromotedStateBuildsOwnBucketSampler() throws Exception {
        // A demote and a promote give the view a new state in the promoted store, which shares the view definition
        // with the old store's state. A refresh of the old state that started before the demote holds the old latch and
        // waits right before it publishes its floor, with the sampler it rounded the floor with. The refresh of the new
        // state builds its own sampler meanwhile: a RefreshGridSampler that both rounded with would rewrite one iterator
        // from two threads. Both refreshes put the floor at the Berlin midnight that starts 2024-09-11, the floor of
        // min(2024-09-13T12:10, 2024-09-13T12:30) - 48h.
        assertMemoryLeak(() -> {
            createBase(BASE_ROWS);
            createView("v", DST_ZONE_DAY, "48 HOURS");
            drainWalQueue();
            setClock(CLOCK);
            final MatViewState oldState = viewState("v");
            final MatViewDefinition definition = oldState.getViewDefinition();
            try (MatViewRefreshJob job = createMatViewRefreshJob()) {
                refresh(job, "v", "FULL");
            }
            final TimestampSampler oldSampler = oldState.getRefreshBucketSamplerForTesting();
            Assert.assertNotNull(oldSampler);
            insertBaseRow("2024-09-13T12:10:00");
            execute("REFRESH MATERIALIZED VIEW v INCREMENTAL");

            final CountDownLatch oldRefreshWaits = new CountDownLatch(1);
            final CountDownLatch releaseOldRefresh = new CountDownLatch(1);
            final AtomicReference<Throwable> workerError = new AtomicReference<>();
            final AtomicLong oldRefreshFloor = new AtomicLong(Numbers.LONG_NULL);
            final Thread oldRefreshWorker = new Thread(() -> {
                try (MatViewRefreshJob job = createMatViewRefreshJob()) {
                    job.setOnBeforeRunningRefreshFloorPublishForTesting(() -> {
                        oldRefreshWaits.countDown();
                        try {
                            if (!releaseOldRefresh.await(HAND_OFF_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                                throw new AssertionError("the old refresh was not released");
                            }
                        } catch (InterruptedException e) {
                            throw new RuntimeException(e);
                        }
                    });
                    job.setOnRunningRefreshFloorPublishedForTesting(() -> oldRefreshFloor.set(oldState.getRunningRefreshFrozenBoundaryFloor()));
                    drainMatViewQueue(job);
                } catch (Throwable th) {
                    workerError.set(th);
                } finally {
                    oldRefreshWaits.countDown();
                    Path.clearThreadLocals();
                    Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
                }
            });
            oldRefreshWorker.start();
            try {
                Assert.assertTrue(oldRefreshWaits.await(HAND_OFF_TIMEOUT_SECONDS, TimeUnit.SECONDS));
                Assert.assertNull(workerError.get());
                Assert.assertTrue(oldState.isLocked());
                Assert.assertSame(oldSampler, oldState.getRefreshBucketSamplerForTesting());

                demote();
                promote();
                final MatViewState newState = viewState("v");
                Assert.assertNotSame(oldState, newState);
                Assert.assertSame(definition, newState.getViewDefinition());
                Assert.assertNull(newState.getRefreshBucketSamplerForTesting());

                final AtomicLong newRefreshFloor = new AtomicLong(Numbers.LONG_NULL);
                execute("REFRESH MATERIALIZED VIEW v INCREMENTAL");
                try (MatViewRefreshJob job = createMatViewRefreshJob()) {
                    job.setOnRunningRefreshFloorPublishedForTesting(() -> newRefreshFloor.set(newState.getRunningRefreshFrozenBoundaryFloor()));
                    drainMatViewQueue(job);
                }
                Assert.assertTrue(oldState.isLocked());
                Assert.assertEquals(ts("2024-09-10T22:00:00"), newRefreshFloor.get());
                final TimestampSampler newSampler = newState.getRefreshBucketSamplerForTesting();
                Assert.assertNotNull(newSampler);
                Assert.assertNotSame(oldSampler, newSampler);
            } finally {
                releaseOldRefresh.countDown();
                oldRefreshWorker.join();
            }
            Assert.assertNull(workerError.get());
            Assert.assertEquals(ts("2024-09-10T22:00:00"), oldRefreshFloor.get());
            Assert.assertSame(oldSampler, oldState.getRefreshBucketSamplerForTesting());
            drainWalQueue();
            assertViewRows("v", """
                    sym\tprice\tts
                    a\t5.0\t2024-09-12T22:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testRefreshAllocatesNoBucketSamplerPerPass() throws Exception {
        // One job refreshes a view on the '+02:00' day grid and then one on the Europe/Berlin day grid, in turn, each
        // refresh after a base row at 2024-09-13T12:00 of its own. Both grids put the floor at the local midnight
        // 2024-09-10T22:00Z, and the refresh's iterators serve both alike, so the passes differ in the floor's sampler
        // alone: a pass that built the Berlin grid's sampler, a RefreshGridSampler with its iterator and list, allocated
        // more than one that built the fixed zone's bare sampler. With the sampler kept on the view state only the first
        // refresh of each view builds one, so the fewest bytes that a measured pass allocates are the same on both grids.
        // The rest of what a pass allocates must not differ either: the first refresh after a base commit allocates more
        // than a later one, and how much more depends on the length of the view's name, so each refresh follows its own
        // base commit, and the two names have the same length.
        assertMemoryLeak(() -> {
            createBase(BASE_ROWS);
            createView("price_plus_2_1d", FIXED_ZONE_DAY, "48 HOURS");
            createView("price_berlin_1d", DST_ZONE_DAY, "48 HOURS");
            drainWalQueue();
            setClock(CLOCK);
            try (
                    MatViewRefreshJob job = createMatViewRefreshJob();
                    TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()
            ) {
                refresh(job, "price_plus_2_1d", "FULL");
                refresh(job, "price_berlin_1d", "FULL");
                long minFixedZonePassBytes = Long.MAX_VALUE;
                long minDstZonePassBytes = Long.MAX_VALUE;
                for (int i = 0; i < WARMUP_PASSES + MEASURED_PASSES; i++) {
                    insertBaseRow("2024-09-13T12:00:00");
                    final long fixedZonePassBytes = refreshMeasured(job, scope.getBean(), "price_plus_2_1d");
                    insertBaseRow("2024-09-13T12:00:00");
                    final long dstZonePassBytes = refreshMeasured(job, scope.getBean(), "price_berlin_1d");
                    if (i >= WARMUP_PASSES) {
                        minFixedZonePassBytes = Math.min(minFixedZonePassBytes, fixedZonePassBytes);
                        minDstZonePassBytes = Math.min(minDstZonePassBytes, dstZonePassBytes);
                    }
                }
                Assert.assertEquals(
                        "fewest bytes that a refresh pass allocated on the fixed-offset zone day grid and on the DST zone day grid",
                        minFixedZonePassBytes,
                        minDstZonePassBytes
                );
            }
            Assert.assertEquals(ts("2024-09-10T22:00:00"), viewState("price_plus_2_1d").getLastRefreshFrozenBoundaryFloor());
            Assert.assertEquals(ts("2024-09-10T22:00:00"), viewState("price_berlin_1d").getLastRefreshFrozenBoundaryFloor());
        });
    }

    @Test
    public void testRefreshBucketSamplerHandsOffBetweenWorkers() throws Exception {
        // Two threads, each with its own job, refresh the view in turn, and the sampler that the first refresh built
        // serves both. The day grid's RefreshGridSampler rewrites its iterator and list at every call; the main thread
        // hands the view from one worker to the other through a barrier between the refreshes.
        assertMemoryLeak(() -> {
            createBase(BASE_ROWS);
            createView("v", DST_ZONE_DAY, "48 HOURS");
            drainWalQueue();
            final MatViewState state = viewState("v");
            final MatViewDefinition definition = state.getViewDefinition();
            // the first pass is the FULL refresh
            final RefreshPass[] passes = {
                    new RefreshPass(null, CLOCK, "2024-09-10T22:00:00"),
                    new RefreshPass("2024-09-13T15:00:00", "2024-09-13T15:30:00", "2024-09-10T22:00:00"),
                    new RefreshPass("2024-09-14T12:00:00", "2024-09-14T12:30:00", "2024-09-11T22:00:00"),
                    new RefreshPass("2024-09-15T12:00:00", "2024-09-15T12:30:00", "2024-09-12T22:00:00")
            };
            final CyclicBarrier[] handOffs = {new CyclicBarrier(2), new CyclicBarrier(2)};
            final AtomicReference<Throwable> workerError = new AtomicReference<>();
            final Thread[] workers = new Thread[handOffs.length];
            for (int w = 0; w < workers.length; w++) {
                final CyclicBarrier handOff = handOffs[w];
                // worker w runs the refreshes of the passes w, w + 2, ...
                final int passCount = (passes.length - w + 1) / 2;
                workers[w] = new Thread(() -> {
                    try (MatViewRefreshJob job = createMatViewRefreshJob()) {
                        for (int i = 0; i < passCount; i++) {
                            handOff.await(HAND_OFF_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                            drainMatViewQueue(job);
                            handOff.await(HAND_OFF_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                        }
                    } catch (Throwable th) {
                        workerError.compareAndSet(null, th);
                        handOff.reset();
                    } finally {
                        Path.clearThreadLocals();
                        Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
                    }
                });
                workers[w].start();
            }
            try {
                TimestampSampler sampler = null;
                for (int i = 0; i < passes.length; i++) {
                    final RefreshPass pass = passes[i];
                    setClock(pass.clock());
                    if (pass.rowTimestamp() != null) {
                        insertBaseRow(pass.rowTimestamp());
                    }
                    execute("REFRESH MATERIALIZED VIEW v " + (i == 0 ? "FULL" : "INCREMENTAL"));
                    final CyclicBarrier handOff = handOffs[i % handOffs.length];
                    // the worker runs the refresh, then the main thread reads what it left
                    awaitHandOff(handOff, workerError);
                    awaitHandOff(handOff, workerError);
                    drainWalQueue();
                    Assert.assertEquals(ts(pass.floor()), state.getLastRefreshFrozenBoundaryFloor());
                    if (i == 0) {
                        sampler = state.getRefreshBucketSamplerForTesting();
                        Assert.assertNotNull(sampler);
                    } else {
                        Assert.assertSame(sampler, state.getRefreshBucketSamplerForTesting());
                    }
                }
            } finally {
                for (CyclicBarrier handOff : handOffs) {
                    handOff.reset();
                }
                for (Thread worker : workers) {
                    worker.join();
                }
            }
            Assert.assertNull(workerError.get());
            Assert.assertSame(definition, state.getViewDefinition());
            assertViewRows("v", """
                    sym\tprice\tts
                    a\t5.0\t2024-09-12T22:00:00.000000Z
                    a\t5.0\t2024-09-13T22:00:00.000000Z
                    a\t5.0\t2024-09-14T22:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testRefreshBucketSamplerReuseAcrossDstShifts() throws Exception {
        // One sampler on the Europe/Berlin day grid serves the floors in both years' summer time starts and ends, which
        // shorten and lengthen their local day, and in summer and winter time: a reused RefreshGridSampler keeps nothing
        // from the call before. The boundary of the refresh at 2024-09-12T22:00, 2024-09-11T22:00Z, is a local
        // midnight, a bucket boundary itself.
        assertMemoryLeak(() -> assertBucketSamplerReusedAcrossYears(
                DST_ZONE_DAY,
                new RefreshPass("2023-03-27T12:00:00", "2023-03-27T12:30:00", "2023-03-25T23:00:00"),
                new RefreshPass("2023-10-30T12:00:00", "2023-10-30T12:30:00", "2023-10-28T22:00:00"),
                new RefreshPass("2024-04-01T12:00:00", "2024-04-01T12:30:00", "2024-03-30T23:00:00"),
                new RefreshPass("2024-09-12T22:00:00", "2024-09-12T22:30:00", "2024-09-11T22:00:00"),
                new RefreshPass("2024-10-28T12:00:00", "2024-10-28T12:30:00", "2024-10-26T22:00:00"),
                new RefreshPass("2024-12-29T12:00:00", "2024-12-29T12:30:00", "2024-12-27T23:00:00")
        ));
    }

    @Test
    public void testRefreshBucketSamplerReuseAcrossMidnightDstShifts() throws Exception {
        // Africa/Cairo moves its clocks back at local midnight, the day grid's own boundary: the repeated hour is the
        // last hour of the local day before the shift, and the local midnight that ends it occurs once. The day that
        // follows the shift starts at that midnight, as timestamp_floor_utc buckets it, so the refresh's iterator
        // joins no buckets there. The boundary of the first refresh, 2023-10-26T22:00Z, is local 2023-10-27 00:00,
        // the end of the repeated hour, and is its own floor; so is the floor of the boundary 2023-10-27T10:00Z. Local
        // 2024-10-28 is a plain day, which starts at 2024-10-27T21:00Z; the boundary 2024-11-01T10:00Z, in the day
        // that follows the 2024 shift, gets the start of local 2024-11-01, 2024-10-31T22:00Z. A sampler that kept the
        // shifts of an earlier call would floor a later boundary on them.
        assertMemoryLeak(() -> assertBucketSamplerReusedAcrossYears(
                "SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'Africa/Cairo'",
                new RefreshPass("2023-10-27T22:00:00", "2023-10-27T22:30:00", "2023-10-26T22:00:00"),
                new RefreshPass("2023-10-28T10:00:00", "2023-10-28T10:30:00", "2023-10-26T22:00:00"),
                new RefreshPass("2024-10-29T10:00:00", "2024-10-29T10:30:00", "2024-10-27T21:00:00"),
                new RefreshPass("2024-11-02T10:00:00", "2024-11-02T10:30:00", "2024-10-31T22:00:00")
        ));
    }

    @Test
    public void testRefreshBuildsBucketSamplerForNewDefinition() throws Exception {
        // ALTER ... SET REFRESH LIMIT gives the view a new definition. Under LIMIT 0 the refresh rounds no floor and
        // leaves the sampler of the 48h definition in place, and the floor committed under 48h stays. Under 24h the
        // refresh builds a sampler for the new definition and commits the floor of 2024-09-13T12:00 - 24h, and the next
        // refresh reuses the sampler.
        assertMemoryLeak(() -> {
            createBase(BASE_ROWS);
            createView("v", "SAMPLE BY 1h", "48 HOURS");
            drainWalQueue();
            setClock(CLOCK);
            final MatViewState state = viewState("v");
            final MatViewDefinition firstDefinition = state.getViewDefinition();
            try (MatViewRefreshJob job = createMatViewRefreshJob()) {
                refresh(job, "v", "FULL");
                assertCommittedFloor(state, "2024-09-11T12:00:00", 48);
                final TimestampSampler firstSampler = state.getRefreshBucketSamplerForTesting();
                Assert.assertNotNull(firstSampler);

                setRefreshLimit("v", "0 HOURS");
                final MatViewDefinition noLimitDefinition = state.getViewDefinition();
                Assert.assertNotSame(firstDefinition, noLimitDefinition);
                Assert.assertEquals(0, noLimitDefinition.getRefreshLimitHoursOrMonths());
                insertBaseRow("2024-09-13T10:00:00");
                refresh(job, "v", "INCREMENTAL");
                Assert.assertEquals(baseTableTxn(), state.getLastRefreshBaseTxn());
                Assert.assertSame(firstSampler, state.getRefreshBucketSamplerForTesting());
                assertCommittedFloor(state, "2024-09-11T12:00:00", 48);

                setRefreshLimit("v", "24 HOURS");
                final MatViewDefinition secondDefinition = state.getViewDefinition();
                Assert.assertNotSame(noLimitDefinition, secondDefinition);
                Assert.assertEquals(24, secondDefinition.getRefreshLimitHoursOrMonths());
                insertBaseRow("2024-09-13T11:00:00");
                refresh(job, "v", "INCREMENTAL");
                final TimestampSampler secondSampler = state.getRefreshBucketSamplerForTesting();
                Assert.assertNotNull(secondSampler);
                Assert.assertNotSame(firstSampler, secondSampler);
                assertCommittedFloor(state, "2024-09-12T12:00:00", 24);

                insertBaseRow("2024-09-13T11:30:00");
                refresh(job, "v", "INCREMENTAL");
                Assert.assertSame(secondSampler, state.getRefreshBucketSamplerForTesting());
                assertCommittedFloor(state, "2024-09-12T12:00:00", 24);
                Assert.assertSame(secondDefinition, state.getViewDefinition());
            }
            assertViewRows("v", """
                    sym\tprice\tts
                    a\t5.0\t2024-09-13T10:00:00.000000Z
                    a\t5.0\t2024-09-13T11:00:00.000000Z
                    a\t3.0\t2024-09-13T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testRefreshBuildsOneBucketSamplerPerDefinitionDstZoneDay() throws Exception {
        // A RefreshGridSampler. In September Berlin's local days start at 22:00Z. The WAL apply of a backfill into the
        // frozen zone builds its own sampler on the view definition, which the refresh after it does not take. The
        // backfill at 2024-09-09T10:00 lies in the local day that ends at 2024-09-09T22:00Z, below the floor
        // 2024-09-11T22:00Z, and its frontier anchor is that bucket end plus 48h.
        assertMemoryLeak(() -> {
            assertOneBucketSamplerPerDefinition(
                    DST_ZONE_DAY,
                    BASE_ROWS,
                    "48 HOURS",
                    "2024-09-10T22:00:00",
                    new RefreshPass("2024-09-13T15:00:00", "2024-09-13T15:30:00", "2024-09-10T22:00:00"),
                    new RefreshPass("2024-09-14T12:00:00", "2024-09-14T12:30:00", "2024-09-11T22:00:00")
            );
            final MatViewState state = viewState("v");
            final MatViewDefinition definition = state.getViewDefinition();
            final TimestampSampler sampler = state.getRefreshBucketSamplerForTesting();
            Assert.assertNull(definition.getWalApplyBucketSampler());
            execute("INSERT INTO v VALUES ('b', 99.0, '2024-09-09T10:00')");
            drainWalQueue();
            Assert.assertEquals(ts("2024-09-11T22:00:00"), state.getBackfillFrontier());
            final TimestampSampler walApplySampler = definition.getWalApplyBucketSampler();
            Assert.assertNotNull(walApplySampler);
            Assert.assertNotSame(sampler, walApplySampler);

            try (MatViewRefreshJob job = createMatViewRefreshJob()) {
                refreshPass(job, "v", new RefreshPass("2024-09-15T12:00:00", "2024-09-15T12:30:00", "2024-09-12T22:00:00"));
            }
            Assert.assertEquals(ts("2024-09-12T22:00:00"), state.getLastRefreshFrozenBoundaryFloor());
            Assert.assertSame(sampler, state.getRefreshBucketSamplerForTesting());
            Assert.assertSame(walApplySampler, definition.getWalApplyBucketSampler());
            Assert.assertSame(definition, state.getViewDefinition());
            assertViewRows("v", """
                    sym\tprice\tts
                    b\t99.0\t2024-09-09T10:00:00.000000Z
                    a\t5.0\t2024-09-12T22:00:00.000000Z
                    a\t5.0\t2024-09-13T22:00:00.000000Z
                    a\t5.0\t2024-09-14T22:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testRefreshBuildsOneBucketSamplerPerDefinitionDstZoneHour() throws Exception {
        // An hour grid under a DST zone is a bare sampler offset by the zone's standard offset, a whole hour for
        // Berlin, so its buckets are UTC hours.
        assertMemoryLeak(() -> assertOneBucketSamplerPerDefinition(
                "SAMPLE BY 1h ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'",
                BASE_ROWS,
                "48 HOURS",
                "2024-09-11T12:00:00",
                new RefreshPass("2024-09-13T15:00:00", "2024-09-13T15:30:00", "2024-09-11T15:00:00"),
                new RefreshPass("2024-09-14T12:00:00", "2024-09-14T12:30:00", "2024-09-12T12:00:00")
        ));
    }

    @Test
    public void testRefreshBuildsOneBucketSamplerPerDefinitionDstZoneMonth() throws Exception {
        // A RefreshGridSampler over a month sampler, under REFRESH LIMIT 2 MONTHS. 2024-09-13T12:00 - 2 months lies in
        // July, whose local month starts at 2024-06-30T22:00Z, in summer time; 2025-01-02T12:00 - 2 months lies in
        // November, which starts at 2024-10-31T23:00Z, in winter time.
        assertMemoryLeak(() -> assertOneBucketSamplerPerDefinition(
                "SAMPLE BY 1M ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'",
                BASE_ROWS,
                "2 MONTHS",
                "2024-06-30T22:00:00",
                new RefreshPass("2025-01-02T12:00:00", "2025-01-02T12:30:00", "2024-10-31T23:00:00")
        ));
    }

    @Test
    public void testRefreshBuildsOneBucketSamplerPerDefinitionFixedZoneDay() throws Exception {
        // A fixed-offset zone shifts the bare day sampler by its offset: the local days of '+02:00' start at 22:00Z.
        assertMemoryLeak(() -> assertOneBucketSamplerPerDefinition(
                FIXED_ZONE_DAY,
                BASE_ROWS,
                "48 HOURS",
                "2024-09-10T22:00:00",
                new RefreshPass("2024-09-13T15:00:00", "2024-09-13T15:30:00", "2024-09-10T22:00:00"),
                new RefreshPass("2024-09-14T12:00:00", "2024-09-14T12:30:00", "2024-09-11T22:00:00")
        ));
    }

    @Test
    public void testRefreshBuildsOneBucketSamplerPerDefinitionFixedZoneWeek() throws Exception {
        // The local weeks of '+02:00' start on Monday at 22:00Z the day before: 2024-09-11T12:00 lies in the week that
        // starts at 2024-09-08T22:00Z, and 2024-09-16T12:00 in the week that starts at 2024-09-15T22:00Z.
        assertMemoryLeak(() -> assertOneBucketSamplerPerDefinition(
                "SAMPLE BY 1w ALIGN TO CALENDAR TIME ZONE '+02:00'",
                BASE_ROWS,
                "48 HOURS",
                "2024-09-08T22:00:00",
                new RefreshPass("2024-09-18T12:00:00", "2024-09-18T12:30:00", "2024-09-15T22:00:00")
        ));
    }

    @Test
    public void testRefreshBuildsOneBucketSamplerPerDefinitionFixedZoneWeekWithOffset() throws Exception {
        // An offset anchors the local weeks at the epoch's Thursday shifted by it: with '+02:00' WITH OFFSET '02:00'
        // they start on Thursday at 00:00Z, on 2024-09-05 for 2024-09-11T12:00 and on 2024-09-12 for 2024-09-16T12:00.
        assertMemoryLeak(() -> assertOneBucketSamplerPerDefinition(
                "SAMPLE BY 1w ALIGN TO CALENDAR TIME ZONE '+02:00' WITH OFFSET '02:00'",
                BASE_ROWS,
                "48 HOURS",
                "2024-09-05T00:00:00",
                new RefreshPass("2024-09-18T12:00:00", "2024-09-18T12:30:00", "2024-09-12T00:00:00")
        ));
    }

    @Test
    public void testRefreshBuildsOneBucketSamplerPerDefinitionMonth() throws Exception {
        // A month sampler under REFRESH LIMIT 2 MONTHS. Base rows at 2024-01-10T12:00 and 2024-09-13T12:00 put the
        // floor at the month of 2024-07-13T12:00, 2024-07-01; a base row at 2024-10-02T12:00 at the month of
        // 2024-08-02T12:00.
        assertMemoryLeak(() -> assertOneBucketSamplerPerDefinition(
                "SAMPLE BY 1M",
                "('a', 1.0, '2024-01-10T12:00'), ('a', 3.0, '2024-09-13T12:00')",
                "2 MONTHS",
                "2024-07-01T00:00:00",
                new RefreshPass("2024-10-02T12:00:00", "2024-10-02T12:30:00", "2024-08-01T00:00:00")
        ));
    }

    @Test
    public void testRefreshBuildsOneBucketSamplerPerDefinitionOffsetHour() throws Exception {
        // WITH OFFSET '00:30' starts the hour buckets at half past.
        assertMemoryLeak(() -> assertOneBucketSamplerPerDefinition(
                "SAMPLE BY 1h ALIGN TO CALENDAR WITH OFFSET '00:30'",
                BASE_ROWS,
                "48 HOURS",
                "2024-09-11T11:30:00",
                new RefreshPass("2024-09-13T15:00:00", "2024-09-13T15:30:00", "2024-09-11T14:30:00"),
                new RefreshPass("2024-09-14T12:00:00", "2024-09-14T12:30:00", "2024-09-12T11:30:00")
        ));
    }

    @Test
    public void testRefreshBuildsOneBucketSamplerPerDefinitionUtcHour() throws Exception {
        // The base row at 2024-09-08T12:00 lies below every floor, in the frozen zone, and stays out of the view.
        assertMemoryLeak(() -> {
            assertOneBucketSamplerPerDefinition(
                    "SAMPLE BY 1h",
                    BASE_ROWS,
                    "48 HOURS",
                    "2024-09-11T12:00:00",
                    new RefreshPass("2024-09-13T15:00:00", "2024-09-13T15:30:00", "2024-09-11T15:00:00"),
                    new RefreshPass("2024-09-14T12:00:00", "2024-09-14T12:30:00", "2024-09-12T12:00:00")
            );
            assertViewRows("v", """
                    sym\tprice\tts
                    a\t3.0\t2024-09-13T12:00:00.000000Z
                    a\t5.0\t2024-09-13T15:00:00.000000Z
                    a\t5.0\t2024-09-14T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testRefreshBuildsOneBucketSamplerPerDefinitionWeek() throws Exception {
        // Weeks start on Monday: 2024-09-11T12:00, a Wednesday, lies in the week of 2024-09-09, and 2024-09-16T12:00 in
        // the week that starts that day.
        assertMemoryLeak(() -> assertOneBucketSamplerPerDefinition(
                "SAMPLE BY 1w",
                BASE_ROWS,
                "48 HOURS",
                "2024-09-09T00:00:00",
                new RefreshPass("2024-09-18T12:00:00", "2024-09-18T12:30:00", "2024-09-16T00:00:00")
        ));
    }

    @Test
    public void testRefreshBuildsOneBucketSamplerPerDefinitionYear() throws Exception {
        // A year sampler under REFRESH LIMIT 2 MONTHS: 2024-07-13T12:00 lies in 2024, 2025-01-02T12:00 in 2025.
        assertMemoryLeak(() -> assertOneBucketSamplerPerDefinition(
                "SAMPLE BY 1y",
                BASE_ROWS,
                "2 MONTHS",
                "2024-01-01T00:00:00",
                new RefreshPass("2025-03-02T12:00:00", "2025-03-02T12:30:00", "2025-01-01T00:00:00")
        ));
    }

    @Test
    public void testRefreshWithWallClockBoundaryReusesBucketSampler() throws Exception {
        // With the wall-clock escape hatch on, the boundary's anchor is the clock alone: the FULL refresh at
        // 2024-09-13T12:30 commits the floor of 2024-09-11T12:30, and the refresh of a base row at 13:00 with the clock
        // at 15:30 that of 2024-09-11T15:30, where the hatch off would anchor it at the row. One sampler rounds both.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_LIMIT_WALL_CLOCK_ENABLED, "true");
            assertOneBucketSamplerPerDefinition(
                    "SAMPLE BY 1h",
                    BASE_ROWS,
                    "48 HOURS",
                    "2024-09-11T12:00:00",
                    new RefreshPass("2024-09-13T13:00:00", "2024-09-13T15:30:00", "2024-09-11T15:00:00")
            );
        });
    }

    @Test
    public void testRefreshWithoutLimitBuildsNoBucketSampler() throws Exception {
        // Without REFRESH LIMIT no refresh rounds a frozen-zone floor: the FULL and incremental refreshes of a MANUAL
        // view, and the first build, the incremental refresh and the period timer's refresh of an IMMEDIATE PERIOD
        // (LENGTH 1d) view build no sampler. Both views end with every base row, D = 2024-09-10.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-09T12:00'), ('a', 2.0, '2024-09-10T03:00')");
            setClock("2024-09-10T08:00:00");
            createView("manual_1h", "SAMPLE BY 1h", null);
            execute("CREATE MATERIALIZED VIEW period_1h REFRESH IMMEDIATE PERIOD (LENGTH 1d) AS (" + viewSql("SAMPLE BY 1h") + ") PARTITION BY DAY");
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            drainMatViewTimerQueue(timerJob);
            drainWalAndMatViewQueues();
            final MatViewState manualState = viewState("manual_1h");
            final MatViewState periodState = viewState("period_1h");
            Assert.assertEquals(ts("2024-09-10T00:00:00"), periodState.getLastPeriodHi());
            try (MatViewRefreshJob job = createMatViewRefreshJob()) {
                refresh(job, "manual_1h", "FULL");
                // the base commit queues the period view's incremental refresh, which runs with the MANUAL view's refresh
                insertBaseRow("2024-09-10T05:00:00");
                refresh(job, "manual_1h", "INCREMENTAL");
                Assert.assertEquals(baseTableTxn(), manualState.getLastRefreshBaseTxn());
                Assert.assertEquals(baseTableTxn(), periodState.getLastRefreshBaseTxn());
                setClock("2024-09-11T00:00:00");
                drainMatViewTimerQueue(timerJob);
                drainMatViewQueue(job);
                drainWalQueue();
            }
            Assert.assertEquals(ts("2024-09-11T00:00:00"), periodState.getLastPeriodHi());
            Assert.assertNull(manualState.getRefreshBucketSamplerForTesting());
            Assert.assertNull(periodState.getRefreshBucketSamplerForTesting());
            final String allRows = """
                    sym\tprice\tts
                    a\t1.0\t2024-09-09T12:00:00.000000Z
                    a\t2.0\t2024-09-10T03:00:00.000000Z
                    a\t5.0\t2024-09-10T05:00:00.000000Z
                    """;
            assertViewRows("manual_1h", allRows);
            assertViewRows("period_1h", allRows);
        });
    }

    @Test
    public void testReplannedRefreshBuildsBucketSamplerForLatestDefinition() throws Exception {
        // An incremental refresh that planned without REFRESH LIMIT reads the definition again once it published the
        // floor of its lowest bucket, and plans again under a limit that an ALTER added meanwhile: that plan builds the
        // sampler for the new definition and commits the floor of 2024-09-13T12:00 - 48h. The next refresh runs under
        // the same definition and reuses the sampler.
        assertMemoryLeak(() -> {
            createBase(BASE_ROWS);
            createView("v", "SAMPLE BY 1h", null);
            drainWalQueue();
            setClock(CLOCK);
            final MatViewState state = viewState("v");
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            try (MatViewRefreshJob job = createMatViewRefreshJob()) {
                refresh(job, "v", "FULL");
                Assert.assertNull(state.getRefreshBucketSamplerForTesting());
                Assert.assertEquals(Numbers.LONG_NULL, state.getLastRefreshFrozenBoundaryFloor());

                insertBaseRow("2024-09-13T11:00:00");
                job.setOnLowestBucketRunningRefreshFloorPublishedForTesting(() -> {
                    job.setOnLowestBucketRunningRefreshFloorPublishedForTesting(null);
                    try {
                        Assert.assertNull(state.getRefreshBucketSamplerForTesting());
                        setRefreshLimit("v", "48 HOURS");
                    } catch (Throwable th) {
                        seamFailure.compareAndSet(null, th);
                    }
                });
                refresh(job, "v", "INCREMENTAL");
                final Throwable failure = seamFailure.get();
                if (failure != null) {
                    throw new AssertionError("the seam failed", failure);
                }
                final MatViewDefinition limitDefinition = state.getViewDefinition();
                Assert.assertEquals(48, limitDefinition.getRefreshLimitHoursOrMonths());
                final TimestampSampler sampler = state.getRefreshBucketSamplerForTesting();
                Assert.assertNotNull(sampler);
                assertCommittedFloor(state, "2024-09-11T12:00:00", 48);

                insertBaseRow("2024-09-13T11:30:00");
                refresh(job, "v", "INCREMENTAL");
                Assert.assertSame(sampler, state.getRefreshBucketSamplerForTesting());
                Assert.assertSame(limitDefinition, state.getViewDefinition());
                assertCommittedFloor(state, "2024-09-11T12:00:00", 48);
            }
            assertViewRows("v", """
                    sym\tprice\tts
                    a\t1.0\t2024-09-08T12:00:00.000000Z
                    a\t5.0\t2024-09-13T11:00:00.000000Z
                    a\t3.0\t2024-09-13T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testRestartBuildsBucketSamplerAnew() throws Exception {
        // A restart loads a new state for the view, without a sampler, and the floor that the last refresh committed,
        // from the state file. The restarted engine's first refresh builds a sampler, and its next refresh reuses it.
        // The first refresh after the restart keeps the anchor 2024-09-13T12:00; the second moves it to 15:00.
        assertMemoryLeak(() -> {
            createBase(BASE_ROWS);
            createView("v", "SAMPLE BY 1h", "48 HOURS");
            drainWalQueue();
            setClock(CLOCK);
            final MatViewState state = viewState("v");
            try (MatViewRefreshJob job = createMatViewRefreshJob()) {
                refresh(job, "v", "FULL");
            }
            final TimestampSampler sampler = state.getRefreshBucketSamplerForTesting();
            Assert.assertNotNull(sampler);
            assertCommittedFloor(state, "2024-09-11T12:00:00", 48);
            restartEngine((restarted, context) -> {
                final MatViewState restartedState = restarted.getMatViewStateStore().getViewState(restarted.verifyTableName("v"));
                Assert.assertNotNull(restartedState);
                Assert.assertNull(restartedState.getRefreshBucketSamplerForTesting());
                assertCommittedFloor(restartedState, "2024-09-11T12:00:00", 48);
                try (MatViewRefreshJob restartedJob = createMatViewRefreshJob(restarted)) {
                    restarted.execute("INSERT INTO base_price VALUES ('a', 5.0, '2024-09-13T11:00')", context);
                    drainWalQueue(restarted);
                    restarted.execute("REFRESH MATERIALIZED VIEW v INCREMENTAL", context);
                    drainMatViewQueue(restartedJob);
                    drainWalQueue(restarted);
                    final TimestampSampler restartedSampler = restartedState.getRefreshBucketSamplerForTesting();
                    Assert.assertNotNull(restartedSampler);
                    Assert.assertNotSame(sampler, restartedSampler);
                    assertCommittedFloor(restartedState, "2024-09-11T12:00:00", 48);

                    setClock("2024-09-13T15:30:00");
                    restarted.execute("INSERT INTO base_price VALUES ('a', 5.0, '2024-09-13T15:00')", context);
                    drainWalQueue(restarted);
                    restarted.execute("REFRESH MATERIALIZED VIEW v INCREMENTAL", context);
                    drainMatViewQueue(restartedJob);
                    drainWalQueue(restarted);
                    Assert.assertSame(restartedSampler, restartedState.getRefreshBucketSamplerForTesting());
                    assertCommittedFloor(restartedState, "2024-09-11T15:00:00", 48);
                }
            });
        });
    }

    // Waits for the worker at the barrier; a worker that failed broke the barrier, and its failure is the cause.
    private static void awaitHandOff(CyclicBarrier handOff, AtomicReference<Throwable> workerError) throws Exception {
        try {
            handOff.await(HAND_OFF_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (BrokenBarrierException e) {
            final Throwable cause = workerError.get();
            if (cause != null) {
                throw new AssertionError("the worker failed", cause);
            }
            throw e;
        }
    }

    private static long baseTableTxn() {
        return engine.getTableSequencerAPI().lastTxn(engine.verifyTableName("base_price"));
    }

    private static void createView(String viewName, String sampleBy, @Nullable String refreshLimit) throws SqlException {
        execute("CREATE MATERIALIZED VIEW " + viewName + " REFRESH MANUAL DEFERRED AS (" + viewSql(sampleBy) + ") PARTITION BY DAY");
        if (refreshLimit != null) {
            execute("ALTER MATERIALIZED VIEW " + viewName + " SET REFRESH LIMIT " + refreshLimit);
        }
    }

    // The node stops refreshing views: its WAL apply runs on no view state, as on a replica.
    private static void demote() {
        Misc.free(forwardingStore.swapDelegate(NoOpMatViewStateStore.INSTANCE));
    }

    private static void insertBaseRow(String timestamp) throws SqlException {
        execute("INSERT INTO base_price VALUES ('a', 5.0, '" + timestamp + "')");
        drainWalQueue();
    }

    // The node refreshes views again, on a store that loads the views as a role promote does.
    private static void promote() {
        final MatViewStateStoreImpl target = new MatViewStateStoreImpl(engine);
        engine.hydrateMatViewStateStore(target);
        Misc.free(forwardingStore.swapDelegate(target));
    }

    // Runs the refresh of the given kind on the job, then applies the view's WAL.
    private static void refresh(MatViewRefreshJob job, String viewName, String kind) throws SqlException {
        execute("REFRESH MATERIALIZED VIEW " + viewName + " " + kind);
        drainMatViewQueue(job);
        drainWalQueue();
    }

    // Runs the view's incremental refresh, and returns the bytes that the refresh job allocated on this thread.
    private static long refreshMeasured(MatViewRefreshJob job, com.sun.management.ThreadMXBean bean, String viewName) throws SqlException {
        execute("REFRESH MATERIALIZED VIEW " + viewName + " INCREMENTAL");
        final long threadId = Thread.currentThread().threadId();
        final long before = bean.getThreadAllocatedBytes(threadId);
        drainMatViewQueue(job);
        final long allocated = bean.getThreadAllocatedBytes(threadId) - before;
        drainWalQueue();
        return allocated;
    }

    // Inserts the pass's base row at the pass's clock, then runs the view's incremental refresh.
    private static void refreshPass(MatViewRefreshJob job, String viewName, RefreshPass pass) throws SqlException {
        setClock(pass.clock());
        insertBaseRow(pass.rowTimestamp());
        refresh(job, viewName, "INCREMENTAL");
    }

    private static void setClock(String timestamp) {
        currentMicros = parseFloorPartialTimestamp(timestamp + ".000000Z");
    }

    private static void setRefreshLimit(String viewName, String refreshLimit) throws SqlException {
        execute("ALTER MATERIALIZED VIEW " + viewName + " SET REFRESH LIMIT " + refreshLimit);
        drainWalQueue();
    }

    private static String viewSql(String sampleBy) {
        return "SELECT sym, last(price) AS price, ts FROM base_price " + sampleBy;
    }

    private static MatViewState viewState(String viewName) {
        final MatViewState state = engine.getMatViewStateStore().getViewState(engine.verifyTableName(viewName));
        Assert.assertNotNull(state);
        return state;
    }

    // The view on the grid with REFRESH LIMIT 24 HOURS, over a base row at 2023-01-01T12:00; one job runs a FULL
    // refresh for the first pass and an incremental refresh for each later one.
    private void assertBucketSamplerReusedAcrossYears(String sampleBy, RefreshPass... passes) throws Exception {
        createBase("('a', 1.0, '2023-01-01T12:00')");
        createView("v", sampleBy, "24 HOURS");
        drainWalQueue();
        final MatViewState state = viewState("v");
        final MatViewDefinition definition = state.getViewDefinition();
        try (MatViewRefreshJob job = createMatViewRefreshJob()) {
            TimestampSampler sampler = null;
            for (int i = 0; i < passes.length; i++) {
                final RefreshPass pass = passes[i];
                setClock(pass.clock());
                insertBaseRow(pass.rowTimestamp());
                refresh(job, "v", i == 0 ? "FULL" : "INCREMENTAL");
                Assert.assertEquals("floor of the refresh at " + pass.clock(), ts(pass.floor()), state.getLastRefreshFrozenBoundaryFloor());
                if (i == 0) {
                    sampler = state.getRefreshBucketSamplerForTesting();
                    Assert.assertNotNull(sampler);
                } else {
                    Assert.assertSame(sampler, state.getRefreshBucketSamplerForTesting());
                }
            }
        }
        Assert.assertSame(definition, state.getViewDefinition());
    }

    private void assertCommittedFloor(MatViewState state, String floor, int limitHoursOrMonths) {
        Assert.assertEquals("committed floor", ts(floor), state.getLastRefreshFrozenBoundaryFloor());
        Assert.assertEquals("limit of the committed floor", limitHoursOrMonths, state.getLastRefreshFrozenBoundaryLimitHoursOrMonths());
    }

    // The view on the grid, built by a FULL refresh at the setup's clock, then refreshed incrementally once per pass,
    // by two jobs in turn: the sampler that the FULL refresh built rounds every floor.
    private void assertOneBucketSamplerPerDefinition(
            String sampleBy,
            String baseRows,
            String refreshLimit,
            String fullRefreshFloor,
            RefreshPass... passes
    ) throws Exception {
        createBase(baseRows);
        createView("v", sampleBy, refreshLimit);
        drainWalQueue();
        setClock(CLOCK);
        final MatViewState state = viewState("v");
        final MatViewDefinition definition = state.getViewDefinition();
        Assert.assertNull(state.getRefreshBucketSamplerForTesting());
        try (
                MatViewRefreshJob job = createMatViewRefreshJob();
                MatViewRefreshJob secondJob = createMatViewRefreshJob()
        ) {
            refresh(job, "v", "FULL");
            Assert.assertEquals("floor of the FULL refresh", ts(fullRefreshFloor), state.getLastRefreshFrozenBoundaryFloor());
            final TimestampSampler sampler = state.getRefreshBucketSamplerForTesting();
            Assert.assertNotNull(sampler);
            for (int i = 0; i < passes.length; i++) {
                final RefreshPass pass = passes[i];
                refreshPass(i % 2 == 0 ? secondJob : job, "v", pass);
                Assert.assertEquals("floor of the refresh at " + pass.clock(), ts(pass.floor()), state.getLastRefreshFrozenBoundaryFloor());
                Assert.assertSame(sampler, state.getRefreshBucketSamplerForTesting());
            }
        }
        Assert.assertSame(definition, state.getViewDefinition());
    }

    private void assertViewRows(String viewName, String expected) throws Exception {
        assertQuery(viewName + " ORDER BY ts, sym").timestamp("ts").noLeakCheck().expectSize().returns(replaceTs(expected));
    }

    private void createBase(@Nullable String rows) throws SqlException {
        execute("CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
        if (rows != null) {
            execute("INSERT INTO base_price VALUES " + rows);
        }
        drainWalQueue();
    }

    private void initDefinition(MatViewDefinition definition, TableToken viewToken) {
        definition.init(
                MatViewDefinition.REFRESH_TYPE_MANUAL,
                true,
                timestampType.getTimestampType(),
                viewToken,
                viewSql("SAMPLE BY 1h"),
                "base_price",
                1,
                'h',
                null,
                null,
                48,
                0,
                (char) 0,
                Numbers.LONG_NULL,
                null,
                0,
                (char) 0,
                0,
                (char) 0,
                false
        );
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

    private long ts(String timestamp) {
        return timestampType.getDriver().fromMicros(parseFloorPartialTimestamp(timestamp + ".000000Z"));
    }

    @FunctionalInterface
    private interface RestartedEngineCheck {
        void run(CairoEngine restarted, SqlExecutionContext context) throws Exception;
    }

    // A refresh: the timestamp of the base row it inserts first, or null for none, the clock it runs at, and the floor
    // it commits.
    private record RefreshPass(@Nullable String rowTimestamp, String clock, String floor) {
    }
}
