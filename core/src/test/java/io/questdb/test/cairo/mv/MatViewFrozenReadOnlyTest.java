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
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.mv.MatViewRefreshJob;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.mv.MatViewStateStore;
import io.questdb.cairo.mv.MatViewTimerJob;
import io.questdb.cairo.wal.WalPurgeJob;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Verifies OSS hooks for tables/materialized views that report {@link CairoEngine#isTableFrozenReadOnly(TableToken)}:
 * <ul>
 *     <li>{@link MatViewRefreshJob} skips incremental, dependent, interval, full, and range refreshes on a frozen MV
 *     without failing state, without invalidating active chained MVs, and without spinning.</li>
 *     <li>{@link MatViewRefreshJob} completes {@code INVALIDATE} cleanly on a frozen MV (both up-front and on a
 *     mid-lock freeze race) without acquiring a {@link WalWriter} and without re-enqueueing {@code INVALIDATE} in an
 *     infinite loop via {@code finalizeAndUnlock0} / {@code wakePendingMarker}.</li>
 *     <li>{@link MatViewTimerJob} skips expired timers and retry entries for frozen MVs without enqueueing tasks.</li>
 *     <li>{@link WalPurgeJob} excludes frozen MVs from the base-table WAL purge floor so they do not pin retention.</li>
 * </ul>
 */
public class MatViewFrozenReadOnlyTest extends AbstractCairoTest {
    private static final Set<String> frozenDirNames = ConcurrentHashMap.newKeySet();
    private static final AtomicInteger frozenWalWriterCalls = new AtomicInteger();

    @BeforeClass
    public static void setUpStatic() throws Exception {
        AbstractCairoTest.engineFactory = conf -> new CairoEngine(conf) {
            @Override
            public @NotNull WalWriter getWalWriter(TableToken tableToken) {
                if (isTableFrozenReadOnly(tableToken)) {
                    frozenWalWriterCalls.incrementAndGet();
                    throw CairoException.nonCritical()
                            .put("table is frozen read-only after leaving replication [table=")
                            .put(tableToken.getTableName())
                            .put(']');
                }
                return super.getWalWriter(tableToken);
            }

            @Override
            public boolean isTableFrozenReadOnly(TableToken tableToken) {
                return tableToken != null && frozenDirNames.contains(tableToken.getDirName());
            }
        };
        AbstractCairoTest.setUpStatic();
    }

    @Override
    public void setUp() {
        super.setUp();
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        frozenDirNames.clear();
        frozenWalWriterCalls.set(0);
    }

    @Test
    public void testFrozenMvInvalidateCompletesCleanlyWithoutReenqueueLoop() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "CREATE TABLE base_t (" +
                            "  sym SYMBOL," +
                            "  price DOUBLE," +
                            "  ts TIMESTAMP" +
                            ") TIMESTAMP(ts) PARTITION BY DAY WAL"
            );
            execute(
                    "CREATE MATERIALIZED VIEW mv_frozen REFRESH IMMEDIATE AS (" +
                            "  SELECT ts, sym, max(price) AS max_price FROM base_t SAMPLE BY 1h" +
                            ") PARTITION BY DAY"
            );
            execute(
                    "CREATE MATERIALIZED VIEW mv_chained REFRESH IMMEDIATE AS (" +
                            "  SELECT ts, max(max_price) AS max_price FROM mv_frozen SAMPLE BY 1d" +
                            ") PARTITION BY DAY"
            );

            execute("INSERT INTO base_t VALUES ('btc', 100.0, '2024-09-10T10:00:00.000000Z')");
            drainWalAndMatViewQueues();

            final TableToken frozenToken = engine.verifyTableName("mv_frozen");
            final TableToken chainedToken = engine.verifyTableName("mv_chained");
            final MatViewStateStore stateStore = engine.getMatViewStateStore();
            final MatViewState frozenState = stateStore.getViewState(frozenToken);
            final MatViewState chainedState = stateStore.getViewState(chainedToken);
            Assert.assertNotNull(frozenState);
            Assert.assertNotNull(chainedState);
            Assert.assertFalse(frozenState.isInvalid());
            Assert.assertFalse(chainedState.isInvalid());

            // Case 1: MV is already frozen before INVALIDATE arrives (both direct and via base TRUNCATE).
            frozenDirNames.add(frozenToken.getDirName());
            frozenWalWriterCalls.set(0);

            stateStore.enqueueInvalidate(frozenToken, "direct invalidate on frozen mv");
            execute("TRUNCATE TABLE base_t");
            drainWalQueue();

            final AtomicInteger dequeuedTasks = new AtomicInteger();
            try (MatViewRefreshJob refreshJob = new MatViewRefreshJob(engine, 1)) {
                refreshJob.setOnRefreshTaskDequeuedForTesting(() -> {
                    if (dequeuedTasks.incrementAndGet() > 32) {
                        Assert.fail("MatViewRefreshJob entered an infinite INVALIDATE re-enqueue loop");
                    }
                });
                int passes = 0;
                while (refreshJob.run()) {
                    Assert.assertTrue("MatViewRefreshJob did not quiesce", ++passes <= 16);
                }
                Assert.assertTrue("refresh queue must be empty after draining frozen INVALIDATE", stateStore.isRefreshQueueEmpty());
                Assert.assertFalse("follow-up pass must do no work", refreshJob.run());
            }
            Assert.assertEquals("getWalWriter must not be called for frozen MV", 0, frozenWalWriterCalls.get());
            Assert.assertFalse(frozenState.isLocked());
            Assert.assertFalse(frozenState.isInvalid());
            Assert.assertFalse(frozenState.hasPendingInvalidationReason());
            Assert.assertFalse("active chained MV must not be invalidated when parent is frozen", chainedState.isInvalid());

            // Case 2: MV becomes frozen AFTER invalidateView published its pending marker and acquired
            // the latch, right before getWalWriter would execute. finalizeAndUnlock0 must not wake
            // wakePendingMarker in an infinite loop.
            frozenDirNames.remove(frozenToken.getDirName());
            frozenWalWriterCalls.set(0);
            dequeuedTasks.set(0);

            stateStore.enqueueInvalidate(frozenToken, "mid-lock freeze invalidate");
            try (MatViewRefreshJob refreshJob = new MatViewRefreshJob(engine, 1)) {
                refreshJob.setOnHoldingLockForTesting(() -> frozenDirNames.add(frozenToken.getDirName()));
                refreshJob.setOnRefreshTaskDequeuedForTesting(() -> {
                    if (dequeuedTasks.incrementAndGet() > 16) {
                        Assert.fail("MatViewRefreshJob looped after mid-lock freeze");
                    }
                });
                int passes = 0;
                while (refreshJob.run()) {
                    Assert.assertTrue("MatViewRefreshJob did not quiesce after mid-lock freeze", ++passes <= 16);
                }
                Assert.assertEquals("only the initial INVALIDATE task should have been dequeued", 1, dequeuedTasks.get());
                Assert.assertTrue("refresh queue must be empty", stateStore.isRefreshQueueEmpty());
                Assert.assertFalse("follow-up pass must do no work", refreshJob.run());
            }
            Assert.assertEquals("getWalWriter must not be called after mid-lock freeze", 0, frozenWalWriterCalls.get());
            Assert.assertFalse(frozenState.isLocked());
            Assert.assertFalse(frozenState.isInvalid());
            Assert.assertFalse(frozenState.hasPendingInvalidationReason());
            Assert.assertFalse("active chained MV must remain valid", chainedState.isInvalid());
        });
    }

    @Test
    public void testFrozenMvSkipsAllRefreshesWithoutInvalidatingChainedMv() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "CREATE TABLE base_t (" +
                            "  sym SYMBOL," +
                            "  price DOUBLE," +
                            "  ts TIMESTAMP" +
                            ") TIMESTAMP(ts) PARTITION BY DAY WAL"
            );
            execute(
                    "CREATE MATERIALIZED VIEW mv_frozen REFRESH IMMEDIATE AS (" +
                            "  SELECT ts, sym, max(price) AS max_price FROM base_t SAMPLE BY 1h" +
                            ") PARTITION BY DAY"
            );
            execute(
                    "CREATE MATERIALIZED VIEW mv_chained REFRESH IMMEDIATE AS (" +
                            "  SELECT ts, max(max_price) AS max_price FROM mv_frozen SAMPLE BY 1d" +
                            ") PARTITION BY DAY"
            );
            execute(
                    "CREATE MATERIALIZED VIEW mv_sibling REFRESH IMMEDIATE AS (" +
                            "  SELECT ts, sym, max(price) AS max_price FROM base_t SAMPLE BY 1h" +
                            ") PARTITION BY DAY"
            );

            execute("INSERT INTO base_t VALUES ('btc', 100.0, '2024-09-10T10:00:00.000000Z')");
            drainWalAndMatViewQueues();

            final TableToken frozenToken = engine.verifyTableName("mv_frozen");
            final TableToken chainedToken = engine.verifyTableName("mv_chained");
            final TableToken siblingToken = engine.verifyTableName("mv_sibling");
            final MatViewStateStore stateStore = engine.getMatViewStateStore();
            final MatViewState frozenState = stateStore.getViewState(frozenToken);
            final MatViewState chainedState = stateStore.getViewState(chainedToken);
            final MatViewState siblingState = stateStore.getViewState(siblingToken);
            Assert.assertNotNull(frozenState);
            Assert.assertNotNull(chainedState);
            Assert.assertNotNull(siblingState);

            final long frozenBaseTxnBefore = frozenState.getLastRefreshBaseTxn();
            Assert.assertTrue(frozenBaseTxnBefore > 0);

            // Freeze mv_frozen; keep mv_chained and mv_sibling active.
            frozenDirNames.add(frozenToken.getDirName());
            frozenWalWriterCalls.set(0);

            // 1. Base-table commit triggers refreshDependentViewsIncremental.
            execute("INSERT INTO base_t VALUES ('btc', 250.0, '2024-09-10T11:00:00.000000Z')");
            drainWalQueue();
            drainMatViewQueue(engine);
            drainWalQueue();

            // Active sibling refreshed normally, frozen MV did not refresh and did not fail,
            // and active chained MV stayed valid (was not durably invalidated).
            Assert.assertTrue(siblingState.getLastRefreshBaseTxn() > frozenBaseTxnBefore);
            Assert.assertEquals(frozenBaseTxnBefore, frozenState.getLastRefreshBaseTxn());
            Assert.assertFalse(frozenState.isInvalid());
            Assert.assertFalse(chainedState.isInvalid());
            Assert.assertEquals(0, frozenWalWriterCalls.get());

            // 2. Direct INCREMENTAL_REFRESH on frozen MV skips cleanly and bumps refreshSeq.
            final long seqBefore = frozenState.getRefreshSeq();
            stateStore.enqueueIncrementalRefresh(frozenToken);
            drainMatViewQueue(engine);
            Assert.assertEquals(seqBefore + 1, frozenState.getRefreshSeq());
            Assert.assertFalse(frozenState.isInvalid());
            Assert.assertFalse(chainedState.isInvalid());
            Assert.assertEquals(0, frozenWalWriterCalls.get());

            // 3. UPDATE_REFRESH_INTERVALS on frozen MV skips cleanly without failing or cascading.
            stateStore.enqueueUpdateRefreshIntervals(frozenToken);
            drainMatViewQueue(engine);
            Assert.assertFalse(frozenState.isInvalid());
            Assert.assertFalse(chainedState.isInvalid());
            Assert.assertEquals(0, frozenWalWriterCalls.get());

            // 4. FULL_REFRESH on frozen MV skips cleanly without failing, cascading, or leaving pending owner.
            stateStore.enqueueFullRefresh(frozenToken);
            drainMatViewQueue(engine);
            Assert.assertFalse(frozenState.isInvalid());
            Assert.assertFalse(frozenState.isPendingInvalidation());
            Assert.assertFalse(chainedState.isInvalid());
            Assert.assertEquals(0, frozenWalWriterCalls.get());

            // 5. RANGE_REFRESH on frozen MV skips cleanly without failing or cascading.
            stateStore.enqueueRangeRefresh(
                    frozenToken,
                    Micros.DAY_MICROS * 19975L,
                    Micros.DAY_MICROS * 19977L
            );
            drainMatViewQueue(engine);
            Assert.assertFalse(frozenState.isInvalid());
            Assert.assertFalse(chainedState.isInvalid());
            Assert.assertEquals(0, frozenWalWriterCalls.get());

            // Verify queue is empty and refresh job does not spin.
            Assert.assertTrue(stateStore.isRefreshQueueEmpty());
            try (MatViewRefreshJob refreshJob = new MatViewRefreshJob(engine, 1)) {
                Assert.assertFalse(refreshJob.run());
            }
            // Confirm mv_chained is still valid and queryable with the original frozen snapshot.
            assertQuery("SELECT ts, max_price FROM mv_chained")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("ts\tmax_price\n2024-09-10T00:00:00.000000Z\t100.0\n");
            // Confirm mv_sibling picked up the new base row.
            assertQuery("SELECT ts, sym, max_price FROM mv_sibling")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(
                            "ts\tsym\tmax_price\n" +
                                    "2024-09-10T10:00:00.000000Z\tbtc\t100.0\n" +
                                    "2024-09-10T11:00:00.000000Z\tbtc\t250.0\n"
                    );
        });
    }

    @Test
    public void testFrozenMvTimerJobSkipsExpiredTimersAndRetries() throws Exception {
        assertMemoryLeak(() -> {
            currentMicros = 1_725_960_000_000_000L; // 2024-09-10T09:20:00Z
            execute(
                    "CREATE TABLE base_t (" +
                            "  sym SYMBOL," +
                            "  price DOUBLE," +
                            "  ts TIMESTAMP" +
                            ") TIMESTAMP(ts) PARTITION BY DAY WAL"
            );
            execute(
                    "CREATE MATERIALIZED VIEW mv_timer REFRESH EVERY 1m START '2024-09-10T09:20:00.000000Z' AS (" +
                            "  SELECT ts, sym, max(price) AS max_price FROM base_t SAMPLE BY 1h" +
                            ") PARTITION BY DAY"
            );
            execute(
                    "CREATE MATERIALIZED VIEW mv_manual REFRESH MANUAL AS (" +
                            "  SELECT ts, sym, max(price) AS max_price FROM base_t SAMPLE BY 1h" +
                            ") PARTITION BY DAY"
            );

            final TableToken timerToken = engine.verifyTableName("mv_timer");
            final TableToken manualToken = engine.verifyTableName("mv_manual");
            final MatViewStateStore stateStore = engine.getMatViewStateStore();

            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            // Process ADD timer tasks and initial immediate firings, then drain queues cleanly.
            timerJob.run();
            drainWalAndMatViewQueues();
            Assert.assertTrue(stateStore.isRefreshQueueEmpty());

            // Freeze both timer and manual views.
            frozenDirNames.add(timerToken.getDirName());
            frozenDirNames.add(manualToken.getDirName());

            // Trigger a base-table commit and also schedule a retry timer entry for mv_timer.
            execute("INSERT INTO base_t VALUES ('btc', 120.0, '2024-09-10T10:00:00.000000Z')");
            drainWalQueue();
            drainMatViewQueue(engine);
            Assert.assertTrue(stateStore.isRefreshQueueEmpty());

            final MatViewState timerState = stateStore.getViewState(timerToken);
            Assert.assertNotNull(timerState);
            final long retryDeadlineUs = currentMicros + Micros.SECOND_MICROS;
            timerState.scheduleRefreshRetry(retryDeadlineUs);
            stateStore.notifyRefreshRetry(timerToken, retryDeadlineUs);

            // Advance past multiple timer intervals, update-refresh-intervals periods, and the retry deadline.
            currentMicros += 5 * Micros.MINUTE_MICROS;
            timerJob.run();
            Assert.assertTrue("frozen MVs must not have timer/interval/retry tasks enqueued", stateStore.isRefreshQueueEmpty());

            // A subsequent tick at the same timestamp should not spin or enqueue anything.
            currentMicros += 5 * Micros.MINUTE_MICROS;
            timerJob.run();
            Assert.assertTrue("subsequent timer ticks must keep skipping frozen MVs", stateStore.isRefreshQueueEmpty());
        });
    }

    @Test
    public void testWalPurgeJobDoesNotPinBaseWalForFrozenMv() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "CREATE TABLE base_t (" +
                            "  sym SYMBOL," +
                            "  price DOUBLE," +
                            "  ts TIMESTAMP" +
                            ") TIMESTAMP(ts) PARTITION BY DAY WAL"
            );
            execute(
                    "CREATE MATERIALIZED VIEW mv_frozen REFRESH IMMEDIATE AS (" +
                            "  SELECT ts, sym, max(price) AS max_price FROM base_t SAMPLE BY 1h" +
                            ") PARTITION BY DAY"
            );

            execute("INSERT INTO base_t VALUES ('btc', 100.0, '2024-09-10T10:00:00.000000Z')");
            drainWalAndMatViewQueues();

            final TableToken baseToken = engine.verifyTableName("base_t");
            final TableToken frozenToken = engine.verifyTableName("mv_frozen");
            final MatViewState frozenState = engine.getMatViewStateStore().getViewState(frozenToken);
            Assert.assertNotNull(frozenState);
            final long frozenLastTxn = frozenState.getLastRefreshBaseTxn();
            Assert.assertTrue(frozenLastTxn > 0);

            // Apply a newer commit to the base table while leaving mv_frozen lagging.
            execute("INSERT INTO base_t VALUES ('btc', 200.0, '2024-09-10T11:00:00.000000Z')");
            drainWalQueue();
            engine.releaseInactive();
            if (engine.getConfiguration().getCommitMode() == CommitMode.ADAPTIVE) {
                // Advance adaptive durable epochs so only the lagging MV pins wal1.
                final long nowMs = engine.getConfiguration().getMicrosecondClock().getTicks() / 1000L;
                try (TableWriter writer = getWriter(baseToken)) {
                    writer.advanceDurableEpoch(nowMs);
                    writer.advanceDurableEpoch(nowMs + 1);
                }
            }

            // Control: while mv_frozen is NOT frozen, its lagging watermark pins base_t's wal1.
            try (WalPurgeJob purgeJob = new WalPurgeJob(engine)) {
                purgeJob.drain(0);
            }
            Assert.assertTrue("non-frozen lagging MV must pin base table WAL", baseWalDirExists(baseToken));

            // Freeze mv_frozen (while still valid and lagging at frozenLastTxn): WalPurgeJob must
            // ignore it and purge base_t's already-applied WAL.
            frozenDirNames.add(frozenToken.getDirName());
            Assert.assertEquals(frozenLastTxn, frozenState.getLastRefreshBaseTxn());
            Assert.assertFalse(frozenState.isInvalid());
            try (WalPurgeJob purgeJob = new WalPurgeJob(engine)) {
                purgeJob.drain(0);
            }
            Assert.assertFalse("frozen MV must not pin base table WAL retention", baseWalDirExists(baseToken));
        });
    }

    private boolean baseWalDirExists(TableToken baseToken) {
        try (Path path = new Path()) {
            path.of(configuration.getDbRoot()).concat(baseToken).concat(WalUtils.WAL_NAME_BASE).put(1);
            return configuration.getFilesFacade().exists(path.$());
        }
    }
}
