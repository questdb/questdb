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

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.O3PartitionJob;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.mv.MatViewBackfillValidator;
import io.questdb.cairo.mv.MatViewDefinition;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.wal.ApplyWal2TableJob;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.groupby.TimestampSampler;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.TestTimestampType;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * The WAL apply of a materialized view with {@code REFRESH LIMIT} records the bucket end and the frontier anchor of
 * every user backfill it applies, on the view's bucket grid. It keeps the bucket sampler of that grid on the view
 * definition: the first backfill that applies under a definition builds it, every later apply reuses it, whichever job
 * or thread runs it, and a new definition starts without one. A batch of refresh commits builds none.
 * <p>
 * Setup unless a test says otherwise: base rows at 2024-09-08T12:00 and 2024-09-13T12:00, a MANUAL DEFERRED view with
 * {@code REFRESH LIMIT 48 HOURS} and the clock at 2024-09-13T12:30. The check takes a backfill whose bucket ends at or
 * below the floor of {@code min(2024-09-13T12:00, 2024-09-13T12:30) - 48h = 2024-09-11T12:00} on the view's grid. The
 * expected bucket ends are calendar arithmetic, checked with Python zoneinfo: Europe/Berlin is UTC+2 in September and
 * moves its clocks at 01:00Z on 2023-03-26, 2023-10-29, 2024-03-31 and 2024-10-27; Africa/Cairo moves them at local
 * midnight, at 2023-04-27T22:00Z, 2023-10-26T21:00Z and 2024-10-31T21:00Z. A frontier anchor is the bucket end plus
 * the LIMIT. A test that applies passes of backfills gives each pass a backfill whose bucket ends above the earlier
 * passes', so the records, which only grow, show each pass's own values; the allocation test repeats one row. Backfill
 * rows carry the symbol b and the price 99.0.
 */
@RunWith(Parameterized.class)
public class MatViewBackfillApplySamplerTest extends AbstractCairoTest {
    private static final String BASE_ROWS = "('a', 1.0, '2024-09-08T12:00'), ('a', 3.0, '2024-09-13T12:00')";
    private static final String CLOCK = "2024-09-13T12:30:00";
    // the refresh buckets this grid through a RefreshGridSampler, which walks the refresh's time zone iterator
    private static final String DST_ZONE_DAY = "SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'";
    private static final long HAND_OFF_TIMEOUT_SECONDS = 60;
    private static final int MEASURED_PASSES = 50;
    private static final int WARMUP_PASSES = 30;
    private final TestTimestampType timestampType;

    public MatViewBackfillApplySamplerTest(TestTimestampType timestampType) {
        this.timestampType = timestampType;
    }

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> params() {
        return Arrays.asList(new Object[][]{
                {TestTimestampType.MICRO}, {TestTimestampType.NANO}
        });
    }

    @Test
    public void testDefinitionInitResetsWalApplyBucketSampler() {
        // Setting the grid of a definition, and clearing it, drops the sampler of the grid it had.
        final TableToken viewToken = new TableToken("v", "v~1", null, 1, TableToken.Type.MAT_VIEW, true, false, false, true);
        final MatViewDefinition definition = new MatViewDefinition();
        initDefinition(definition, viewToken, 'h', null);
        final TimestampSampler hourSampler = MatViewBackfillValidator.createBucketSampler(definition);
        Assert.assertNotNull(hourSampler);
        definition.setWalApplyBucketSampler(hourSampler);
        Assert.assertSame(hourSampler, definition.getWalApplyBucketSampler());

        initDefinition(definition, viewToken, 'd', "Europe/Berlin");
        Assert.assertNull(definition.getWalApplyBucketSampler());
        final TimestampSampler daySampler = MatViewBackfillValidator.createBucketSampler(definition);
        Assert.assertNotNull(daySampler);
        definition.setWalApplyBucketSampler(daySampler);
        Assert.assertSame(daySampler, definition.getWalApplyBucketSampler());

        definition.clear();
        Assert.assertNull(definition.getWalApplyBucketSampler());
    }

    @Test
    public void testWalApplyAllocatesNoBucketSamplerPerPass() throws Exception {
        // One job applies a backfill of a view on the UTC hour grid and then one of a view on the Europe/Berlin day
        // grid, in turn, the same row each time. The passes differ in the grid alone: a pass that built the day grid's
        // sampler, a RefreshGridSampler with its iterator and list, allocated more than one that built the hour grid's
        // bare sampler. With the sampler kept on the view definition only the first pass of each view builds one, in
        // the warm-up, so the fewest bytes that a measured pass allocates are the same on both grids.
        assertMemoryLeak(() -> {
            createBase(BASE_ROWS);
            createView("price_1h", "SAMPLE BY 1h", "48 HOURS");
            createView("price_1d", DST_ZONE_DAY, "48 HOURS");
            drainWalQueue();
            setClock(CLOCK);
            final TableToken hourViewToken = engine.verifyTableName("price_1h");
            final TableToken dayViewToken = engine.verifyTableName("price_1d");
            try (
                    ApplyWal2TableJob job = new ApplyWal2TableJob(engine, 0);
                    TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()
            ) {
                long minHourGridPassBytes = Long.MAX_VALUE;
                long minDayGridPassBytes = Long.MAX_VALUE;
                for (int i = 0; i < WARMUP_PASSES + MEASURED_PASSES; i++) {
                    final long hourGridPassBytes = applyBackfillMeasured(job, scope.getBean(), hourViewToken);
                    final long dayGridPassBytes = applyBackfillMeasured(job, scope.getBean(), dayViewToken);
                    if (i >= WARMUP_PASSES) {
                        minHourGridPassBytes = Math.min(minHourGridPassBytes, hourGridPassBytes);
                        minDayGridPassBytes = Math.min(minDayGridPassBytes, dayGridPassBytes);
                    }
                }
                Assert.assertEquals(
                        "fewest bytes that a backfill apply pass allocated on the hour grid and on the day grid",
                        minHourGridPassBytes,
                        minDayGridPassBytes
                );
            }
            assertBackfillRecords(viewState("price_1h"), "2024-09-09T11:00:00", "2024-09-11T11:00:00");
            assertBackfillRecords(viewState("price_1d"), "2024-09-09T22:00:00", "2024-09-11T22:00:00");
        });
    }

    @Test
    public void testWalApplyBucketSamplerHandsOffBetweenWorkers() throws Exception {
        // Two threads, each with its own job, apply the view's backfills in turn, and the sampler that the first pass
        // built serves both. The day grid's RefreshGridSampler rewrites its iterator and list at every call; the main
        // thread hands the view from one worker to the other through a barrier between the passes.
        assertMemoryLeak(() -> {
            createBase(BASE_ROWS);
            createView("v", DST_ZONE_DAY, "48 HOURS");
            drainWalQueue();
            setClock(CLOCK);
            final MatViewState state = viewState("v");
            final MatViewDefinition definition = state.getViewDefinition();
            final BackfillPass[] passes = {
                    new BackfillPass("2024-09-07T22:00:00", "2024-09-09T22:00:00", "2024-09-07T10:00:00"),
                    new BackfillPass("2024-09-08T22:00:00", "2024-09-10T22:00:00", "2024-09-08T10:00:00"),
                    new BackfillPass("2024-09-09T22:00:00", "2024-09-11T22:00:00", "2024-09-09T10:00:00"),
                    new BackfillPass("2024-09-10T22:00:00", "2024-09-12T22:00:00", "2024-09-09T23:30:00")
            };
            final CyclicBarrier[] handOffs = {new CyclicBarrier(2), new CyclicBarrier(2)};
            final AtomicReference<Throwable> workerError = new AtomicReference<>();
            final Thread[] workers = new Thread[handOffs.length];
            for (int w = 0; w < workers.length; w++) {
                final CyclicBarrier handOff = handOffs[w];
                // worker w applies the passes w, w + 2, ...
                final int passCount = (passes.length - w + 1) / 2;
                workers[w] = new Thread(() -> {
                    try (ApplyWal2TableJob job = new ApplyWal2TableJob(engine, 0)) {
                        for (int i = 0; i < passCount; i++) {
                            handOff.await(HAND_OFF_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                            drainWalQueue(job);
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
                    final BackfillPass pass = passes[i];
                    insertBackfill("v", pass.rowTimestamps()[0]);
                    final CyclicBarrier handOff = handOffs[i % handOffs.length];
                    // the worker applies the pass, then the main thread reads what it left
                    awaitHandOff(handOff, workerError);
                    awaitHandOff(handOff, workerError);
                    assertBackfillRecords(state, pass.bucketEnd(), pass.frontier());
                    if (i == 0) {
                        sampler = definition.getWalApplyBucketSampler();
                        Assert.assertNotNull(sampler);
                    } else {
                        Assert.assertSame(sampler, definition.getWalApplyBucketSampler());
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
        });
    }

    @Test
    public void testWalApplyBucketSamplerReuseAcrossDstShifts() throws Exception {
        // One sampler on the Europe/Berlin day grid serves backfills in both years' summer time starts and ends, which
        // shorten and lengthen their local day, and in winter time: a reused RefreshGridSampler keeps nothing from the
        // call before. Base rows at 2023-01-01T12:00 and 2024-12-31T12:00 and the clock at 2025-01-01T00:00 put the
        // floor at the local midnight that starts 2024-12-29, 2024-12-28T23:00Z.
        assertMemoryLeak(() -> assertBucketSamplerReusedAcrossYears(
                DST_ZONE_DAY,
                new BackfillPass("2023-03-26T22:00:00", "2023-03-28T22:00:00", "2023-03-26T12:00:00"),
                new BackfillPass("2023-10-29T23:00:00", "2023-10-31T23:00:00", "2023-10-29T12:00:00"),
                new BackfillPass("2024-03-31T22:00:00", "2024-04-02T22:00:00", "2024-03-31T12:00:00"),
                new BackfillPass("2024-10-27T23:00:00", "2024-10-29T23:00:00", "2024-10-27T12:00:00"),
                new BackfillPass("2024-12-28T23:00:00", "2024-12-30T23:00:00", "2024-12-28T12:00:00")
        ));
    }

    @Test
    public void testWalApplyBucketSamplerReuseAcrossMidnightDstShifts() throws Exception {
        // Africa/Cairo moves its clocks at local midnight, the day grid's own boundary, where the refresh's iterator
        // folds the shift into the bucket below; Europe/Berlin's shifts never meet a day boundary. The local day
        // 2023-04-28 starts in the gap of the spring-forward and ends at 2023-04-28T21:00Z. The fall-back repeats the
        // hour before the midnight that starts 2023-10-27 and 2024-11-01, so a row of either day lands in the bucket
        // of the day before, which ends at that midnight, 2023-10-26T22:00Z and 2024-10-31T22:00Z, where the plain
        // local days would end at 2023-10-27T22:00Z and 2024-11-01T22:00Z. A sampler that kept the shifts of an
        // earlier call would bucket a later row on them. The floor is the local midnight that starts 2024-12-29,
        // 2024-12-28T22:00Z.
        assertMemoryLeak(() -> assertBucketSamplerReusedAcrossYears(
                "SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'Africa/Cairo'",
                new BackfillPass("2023-04-28T21:00:00", "2023-04-30T21:00:00", "2023-04-28T12:00:00"),
                new BackfillPass("2023-10-26T22:00:00", "2023-10-28T22:00:00", "2023-10-27T01:00:00"),
                new BackfillPass("2024-10-31T22:00:00", "2024-11-02T22:00:00", "2024-11-01T01:00:00")
        ));
    }

    @Test
    public void testWalApplyBuildsBucketSamplerForNewDefinition() throws Exception {
        // ALTER ... SET REFRESH LIMIT gives the view a new definition, which starts without a sampler: the next
        // backfill builds one on it. The backfill at 2024-09-12T05:00 ends its bucket at 06:00, above the 48h floor
        // 2024-09-11T12:00 and below the 24h floor 2024-09-12T12:00, so the check takes it under the new limit
        // alone, and its frontier anchor is 06:00 + 24h.
        assertMemoryLeak(() -> {
            createBase(BASE_ROWS);
            try (ApplyWal2TableJob job = new ApplyWal2TableJob(engine, 0)) {
                createView("v", "SAMPLE BY 1h", "48 HOURS");
                drainWalQueue(job);
                setClock(CLOCK);
                final MatViewState state = viewState("v");
                final MatViewDefinition firstDefinition = state.getViewDefinition();
                insertBackfill("v", "2024-09-09T10:00:00");
                drainWalQueue(job);
                assertBackfillRecords(state, "2024-09-09T11:00:00", "2024-09-11T11:00:00");
                final TimestampSampler firstSampler = firstDefinition.getWalApplyBucketSampler();
                Assert.assertNotNull(firstSampler);

                execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 24 HOURS");
                drainWalQueue(job);
                final MatViewDefinition secondDefinition = state.getViewDefinition();
                Assert.assertNotSame(firstDefinition, secondDefinition);
                Assert.assertEquals(24, secondDefinition.getRefreshLimitHoursOrMonths());
                Assert.assertNull(secondDefinition.getWalApplyBucketSampler());

                insertBackfill("v", "2024-09-12T05:00:00");
                drainWalQueue(job);
                assertBackfillRecords(state, "2024-09-12T06:00:00", "2024-09-13T06:00:00");
                final TimestampSampler secondSampler = secondDefinition.getWalApplyBucketSampler();
                Assert.assertNotNull(secondSampler);
                Assert.assertNotSame(firstSampler, secondSampler);
                Assert.assertSame(secondDefinition, state.getViewDefinition());
            }
        });
    }

    @Test
    public void testWalApplyBuildsOneBucketSamplerPerDefinitionDstZoneDay() throws Exception {
        // A RefreshGridSampler. In September Berlin's local days start at 22:00Z. A restart loads a new definition,
        // which starts without a sampler; its first backfill builds one and lands in the bucket of the last pass, so
        // the records that the restart loaded stay.
        assertMemoryLeak(() -> {
            assertOneBucketSamplerPerDefinition(
                    DST_ZONE_DAY,
                    BASE_ROWS,
                    "48 HOURS",
                    new BackfillPass("2024-09-07T22:00:00", "2024-09-09T22:00:00", "2024-09-07T10:00:00"),
                    new BackfillPass("2024-09-08T22:00:00", "2024-09-10T22:00:00", "2024-09-08T10:00:00"),
                    new BackfillPass("2024-09-09T22:00:00", "2024-09-11T22:00:00", "2024-09-09T10:00:00"),
                    new BackfillPass("2024-09-10T22:00:00", "2024-09-12T22:00:00", "2024-09-08T12:00:00", "2024-09-09T23:30:00")
            );
            restartEngine((restarted, context) -> {
                final MatViewState restartedState = restarted.getMatViewStateStore().getViewState(restarted.verifyTableName("v"));
                Assert.assertNotNull(restartedState);
                final MatViewDefinition restartedDefinition = restartedState.getViewDefinition();
                assertBackfillRecords(restartedState, "2024-09-10T22:00:00", "2024-09-12T22:00:00");
                Assert.assertNull(restartedDefinition.getWalApplyBucketSampler());
                restarted.execute("INSERT INTO v VALUES ('b', 99.0, '2024-09-10T21:00:00')", context);
                try (ApplyWal2TableJob restartedJob = new ApplyWal2TableJob(restarted, 0)) {
                    drainWalQueue(restartedJob, restarted);
                }
                Assert.assertNotNull(restartedDefinition.getWalApplyBucketSampler());
                assertBackfillRecords(restartedState, "2024-09-10T22:00:00", "2024-09-12T22:00:00");
                assertQuery("SELECT sym, price, ts FROM v WHERE sym = 'b'")
                        .withEngine(restarted)
                        .withContext(context)
                        .timestamp("ts")
                        .noLeakCheck()
                        .returns(replaceTs("""
                                sym\tprice\tts
                                b\t99.0\t2024-09-07T10:00:00.000000Z
                                b\t99.0\t2024-09-08T10:00:00.000000Z
                                b\t99.0\t2024-09-08T12:00:00.000000Z
                                b\t99.0\t2024-09-09T10:00:00.000000Z
                                b\t99.0\t2024-09-09T23:30:00.000000Z
                                b\t99.0\t2024-09-10T21:00:00.000000Z
                                """));
            });
        });
    }

    @Test
    public void testWalApplyBuildsOneBucketSamplerPerDefinitionDstZoneHour() throws Exception {
        // An hour grid under a DST zone is a bare sampler offset by the zone's standard offset, a whole hour for
        // Berlin, so its buckets are UTC hours.
        assertMemoryLeak(() -> assertOneBucketSamplerPerDefinition(
                "SAMPLE BY 1h ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'",
                BASE_ROWS,
                "48 HOURS",
                new BackfillPass("2024-09-09T11:00:00", "2024-09-11T11:00:00", "2024-09-09T10:00:00"),
                new BackfillPass("2024-09-10T06:00:00", "2024-09-12T06:00:00", "2024-09-10T05:20:00"),
                new BackfillPass("2024-09-11T11:00:00", "2024-09-13T11:00:00", "2024-09-11T10:59:00"),
                new BackfillPass("2024-09-11T12:00:00", "2024-09-13T12:00:00", "2024-09-11T05:00:00", "2024-09-11T11:30:00")
        ));
    }

    @Test
    public void testWalApplyBuildsOneBucketSamplerPerDefinitionFixedZoneDay() throws Exception {
        // A fixed-offset zone shifts the bare day sampler by its offset: the local days of '+02:00' start at 22:00Z.
        // The last pass's bucket ends at the floor, 2024-09-10T22:00Z.
        assertMemoryLeak(() -> assertOneBucketSamplerPerDefinition(
                "SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE '+02:00'",
                BASE_ROWS,
                "48 HOURS",
                new BackfillPass("2024-09-07T22:00:00", "2024-09-09T22:00:00", "2024-09-07T10:00:00"),
                new BackfillPass("2024-09-08T22:00:00", "2024-09-10T22:00:00", "2024-09-08T10:00:00"),
                new BackfillPass("2024-09-09T22:00:00", "2024-09-11T22:00:00", "2024-09-09T10:00:00"),
                new BackfillPass("2024-09-10T22:00:00", "2024-09-12T22:00:00", "2024-09-08T12:00:00", "2024-09-09T23:00:00")
        ));
    }

    @Test
    public void testWalApplyBuildsOneBucketSamplerPerDefinitionMonth() throws Exception {
        // A month sampler under REFRESH LIMIT 2 MONTHS. Base rows at 2024-01-10T12:00 and 2024-09-13T12:00 put the
        // floor at the month of 2024-07-13T12:00, 2024-07-01; the frontier anchor is the bucket end two months on.
        assertMemoryLeak(() -> assertOneBucketSamplerPerDefinition(
                "SAMPLE BY 1M",
                "('a', 1.0, '2024-01-10T12:00'), ('a', 3.0, '2024-09-13T12:00')",
                "2 MONTHS",
                new BackfillPass("2024-03-01T00:00:00", "2024-05-01T00:00:00", "2024-02-09T10:00:00"),
                new BackfillPass("2024-04-01T00:00:00", "2024-06-01T00:00:00", "2024-03-09T10:00:00"),
                new BackfillPass("2024-06-01T00:00:00", "2024-08-01T00:00:00", "2024-05-20T00:00:00"),
                new BackfillPass("2024-07-01T00:00:00", "2024-09-01T00:00:00", "2024-04-15T00:00:00", "2024-06-15T00:00:00")
        ));
    }

    @Test
    public void testWalApplyBuildsOneBucketSamplerPerDefinitionOffsetHour() throws Exception {
        // WITH OFFSET '00:30' starts the hour buckets at half past, which puts the floor at 2024-09-11T11:30.
        assertMemoryLeak(() -> assertOneBucketSamplerPerDefinition(
                "SAMPLE BY 1h ALIGN TO CALENDAR WITH OFFSET '00:30'",
                BASE_ROWS,
                "48 HOURS",
                new BackfillPass("2024-09-09T10:30:00", "2024-09-11T10:30:00", "2024-09-09T10:00:00"),
                new BackfillPass("2024-09-10T05:30:00", "2024-09-12T05:30:00", "2024-09-10T05:20:00"),
                new BackfillPass("2024-09-11T03:30:00", "2024-09-13T03:30:00", "2024-09-11T03:00:00"),
                new BackfillPass("2024-09-11T11:30:00", "2024-09-13T11:30:00", "2024-09-11T01:00:00", "2024-09-11T11:00:00")
        ));
    }

    @Test
    public void testWalApplyBuildsOneBucketSamplerPerDefinitionUtcHour() throws Exception {
        assertMemoryLeak(() -> assertOneBucketSamplerPerDefinition(
                "SAMPLE BY 1h",
                BASE_ROWS,
                "48 HOURS",
                new BackfillPass("2024-09-09T11:00:00", "2024-09-11T11:00:00", "2024-09-09T10:00:00"),
                new BackfillPass("2024-09-10T06:00:00", "2024-09-12T06:00:00", "2024-09-10T05:20:00"),
                new BackfillPass("2024-09-11T11:00:00", "2024-09-13T11:00:00", "2024-09-11T10:59:00"),
                new BackfillPass("2024-09-11T12:00:00", "2024-09-13T12:00:00", "2024-09-11T05:00:00", "2024-09-11T11:30:00")
        ));
    }

    @Test
    public void testWalApplySamplerFollowsRecreatedView() throws Exception {
        // DROP and CREATE put a view of the same name on another grid, with a new token and a new definition, which
        // builds its own sampler. The recreated view's backfill ends its bucket at the end of its Berlin day,
        // 2024-09-09T22:00Z, where the dropped view's hour grid ended it at 11:00.
        assertMemoryLeak(() -> {
            createBase(BASE_ROWS);
            try (ApplyWal2TableJob job = new ApplyWal2TableJob(engine, 0)) {
                createView("v", "SAMPLE BY 1h", "48 HOURS");
                drainWalQueue(job);
                setClock(CLOCK);
                final MatViewState droppedState = viewState("v");
                insertBackfill("v", "2024-09-09T10:00:00");
                drainWalQueue(job);
                assertBackfillRecords(droppedState, "2024-09-09T11:00:00", "2024-09-11T11:00:00");
                final TimestampSampler droppedSampler = droppedState.getViewDefinition().getWalApplyBucketSampler();
                Assert.assertNotNull(droppedSampler);

                execute("DROP MATERIALIZED VIEW v");
                drainWalQueue(job);
                createView("v", DST_ZONE_DAY, "48 HOURS");
                drainWalQueue(job);
                final MatViewState state = viewState("v");
                Assert.assertNotSame(droppedState, state);
                Assert.assertNull(state.getViewDefinition().getWalApplyBucketSampler());
                insertBackfill("v", "2024-09-09T10:00:00");
                drainWalQueue(job);
                assertBackfillRecords(state, "2024-09-09T22:00:00", "2024-09-11T22:00:00");
                final TimestampSampler sampler = state.getViewDefinition().getWalApplyBucketSampler();
                Assert.assertNotNull(sampler);
                Assert.assertNotSame(droppedSampler, sampler);
                assertQuery("v").timestamp("ts").noLeakCheck().expectSize().returns(replaceTs("""
                        sym\tprice\tts
                        b\t99.0\t2024-09-09T10:00:00.000000Z
                        """));
            }
        });
    }

    // Inserts the backfill row into the view, and returns the bytes that the WAL apply of it allocated on this thread.
    private static long applyBackfillMeasured(
            ApplyWal2TableJob job,
            com.sun.management.ThreadMXBean bean,
            TableToken viewToken
    ) throws SqlException {
        insertBackfill(viewToken.getTableName(), "2024-09-09T10:00:00");
        final long threadId = Thread.currentThread().threadId();
        final long before = bean.getThreadAllocatedBytes(threadId);
        job.drain(0);
        final long allocated = bean.getThreadAllocatedBytes(threadId) - before;
        assertWalApplied(viewToken);
        return allocated;
    }

    private static void assertWalApplied(TableToken viewToken) {
        Assert.assertEquals(
                engine.getTableSequencerAPI().lastTxn(viewToken),
                engine.getTableSequencerAPI().getTxnTracker(viewToken).getWriterTxn()
        );
        Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(viewToken));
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

    private static void createView(String viewName, String sampleBy, String refreshLimit) throws SqlException {
        execute("CREATE MATERIALIZED VIEW " + viewName + " REFRESH MANUAL DEFERRED AS ("
                + "SELECT sym, last(price) AS price, ts FROM base_price " + sampleBy
                + ") PARTITION BY DAY");
        execute("ALTER MATERIALIZED VIEW " + viewName + " SET REFRESH LIMIT " + refreshLimit);
    }

    private static void insertBackfill(String viewName, String timestamp) throws SqlException {
        execute("INSERT INTO " + viewName + " VALUES ('b', 99.0, '" + timestamp + "')");
    }

    private static void setClock(String timestamp) {
        currentMicros = parseFloorPartialTimestamp(timestamp + ".000000Z");
    }

    private static MatViewState viewState(String viewName) {
        final MatViewState state = engine.getMatViewStateStore().getViewState(engine.verifyTableName(viewName));
        Assert.assertNotNull(state);
        return state;
    }

    // Applies each pass with the two jobs in turn, the first job taking the first pass, and asserts the view's records
    // after each pass and that the view definition keeps the sampler that the first pass built.
    private void applyBackfillPasses(
            MatViewState state,
            ApplyWal2TableJob job,
            ApplyWal2TableJob secondJob,
            BackfillPass... passes
    ) throws SqlException {
        final MatViewDefinition definition = state.getViewDefinition();
        final TableToken viewToken = definition.getMatViewToken();
        TimestampSampler sampler = null;
        for (int i = 0; i < passes.length; i++) {
            final BackfillPass pass = passes[i];
            for (String rowTimestamp : pass.rowTimestamps()) {
                insertBackfill(viewToken.getTableName(), rowTimestamp);
            }
            drainWalQueue(i % 2 == 0 ? job : secondJob);
            assertWalApplied(viewToken);
            assertBackfillRecords(state, pass.bucketEnd(), pass.frontier());
            if (i == 0) {
                sampler = definition.getWalApplyBucketSampler();
                Assert.assertNotNull(sampler);
            } else {
                Assert.assertSame(sampler, definition.getWalApplyBucketSampler());
            }
        }
        Assert.assertSame(definition, state.getViewDefinition());
    }

    private void assertBackfillRecords(MatViewState state, String bucketEnd, String frontier) {
        Assert.assertEquals("backfill bucket end", ts(bucketEnd), state.getBackfillBucketEnd());
        Assert.assertEquals("backfill frontier", ts(frontier), state.getBackfillFrontier());
    }

    // The view on the grid, over base rows from 2023 to 2024 and the clock at 2025-01-01T00:00; one job applies the
    // passes.
    private void assertBucketSamplerReusedAcrossYears(String sampleBy, BackfillPass... passes) throws Exception {
        createBase("('a', 1.0, '2023-01-01T12:00'), ('a', 3.0, '2024-12-31T12:00')");
        try (ApplyWal2TableJob job = new ApplyWal2TableJob(engine, 0)) {
            createView("v", sampleBy, "48 HOURS");
            drainWalQueue(job);
            setClock("2025-01-01T00:00:00");
            applyBackfillPasses(viewState("v"), job, job, passes);
        }
    }

    // A FULL refresh, whose commits apply in a batch without a backfill, builds no sampler. Then two jobs apply the
    // passes in turn.
    private void assertOneBucketSamplerPerDefinition(
            String sampleBy,
            String baseRows,
            String refreshLimit,
            BackfillPass... passes
    ) throws Exception {
        createBase(baseRows);
        createView("v", sampleBy, refreshLimit);
        drainWalQueue();
        setClock(CLOCK);
        final TableToken viewToken = engine.verifyTableName("v");
        final MatViewState state = viewState("v");
        try (
                ApplyWal2TableJob job = new ApplyWal2TableJob(engine, 0);
                ApplyWal2TableJob secondJob = new ApplyWal2TableJob(engine, 0)
        ) {
            final long seqTxnBeforeRefresh = engine.getTableSequencerAPI().lastTxn(viewToken);
            execute("REFRESH MATERIALIZED VIEW v FULL");
            drainMatViewQueue(engine);
            Assert.assertTrue(engine.getTableSequencerAPI().lastTxn(viewToken) > seqTxnBeforeRefresh);
            drainWalQueue(job);
            assertWalApplied(viewToken);
            Assert.assertNull(state.getViewDefinition().getWalApplyBucketSampler());
            Assert.assertEquals(Long.MIN_VALUE, state.getBackfillFrontier());
            applyBackfillPasses(state, job, secondJob, passes);
        }
    }

    private void createBase(String rows) throws SqlException {
        execute("CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("INSERT INTO base_price VALUES " + rows);
        drainWalQueue();
    }

    private void initDefinition(MatViewDefinition definition, TableToken viewToken, char samplingIntervalUnit, @Nullable String timeZone) {
        definition.init(
                MatViewDefinition.REFRESH_TYPE_MANUAL,
                true,
                timestampType.getTimestampType(),
                viewToken,
                "SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1" + samplingIntervalUnit,
                "base_price",
                1,
                samplingIntervalUnit,
                timeZone,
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

    // A pass of user backfills: the timestamps of its rows, one transaction each, and the view's backfill records after
    // the pass applied them, the bucket end and the frontier anchor.
    private record BackfillPass(String bucketEnd, String frontier, String... rowTimestamps) {
    }
}
