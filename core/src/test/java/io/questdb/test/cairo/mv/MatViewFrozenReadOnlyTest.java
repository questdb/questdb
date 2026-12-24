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
import io.questdb.cairo.CommitFailedException;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.RowExpiryCleanupJob;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.mv.MatViewRefreshJob;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.mv.MatViewStateStore;
import io.questdb.cairo.mv.MatViewTimerJob;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.wal.WalPurgeJob;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cutlass.http.DefaultHttpServerConfiguration;
import io.questdb.cutlass.line.tcp.DefaultColumnTypes;
import io.questdb.cutlass.line.tcp.SymbolCache;
import io.questdb.cutlass.line.tcp.WalTableUpdateDetails;
import io.questdb.griffin.SqlCompiler;
import io.questdb.std.Pool;
import io.questdb.std.WeakClosableObjectPool;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Lock;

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
    private static volatile Runnable onRoleSwitchReadLock;
    private static volatile Runnable onSqlCompilerAcquire;

    @BeforeClass
    public static void setUpStatic() throws Exception {
        AbstractCairoTest.engineFactory = conf -> new CairoEngine(conf) {
            @Override
            public Lock getRoleSwitchReadLock() {
                final Runnable hook = onRoleSwitchReadLock;
                if (hook != null) {
                    hook.run();
                }
                return super.getRoleSwitchReadLock();
            }

            @Override
            public SqlCompiler getSqlCompiler() {
                final Runnable hook = onSqlCompilerAcquire;
                if (hook != null) {
                    hook.run();
                }
                return super.getSqlCompiler();
            }

            @Override
            public @NotNull WalWriter getWalWriter(TableToken tableToken) {
                if (isTableFrozenReadOnly(tableToken)) {
                    frozenWalWriterCalls.incrementAndGet();
                    throw CairoException.nonCritical()
                            .put("table is frozen read-only [table=")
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
        onRoleSwitchReadLock = null;
        onSqlCompilerAcquire = null;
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
            Assert.assertEquals("mid-lock freeze must fail fast at getWalWriter without looping", 1, frozenWalWriterCalls.get());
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

    @Test
    public void testFrozenMvRefreshRejectedSynchronously() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "CREATE TABLE base_t (" +
                            "  sym SYMBOL," +
                            "  price DOUBLE," +
                            "  ts TIMESTAMP" +
                            ") TIMESTAMP(ts) PARTITION BY DAY WAL"
            );
            execute(
                    "CREATE MATERIALIZED VIEW mv_frozen REFRESH MANUAL AS (" +
                            "  SELECT ts, sym, max(price) AS max_price FROM base_t SAMPLE BY 1h" +
                            ") PARTITION BY DAY"
            );
            execute(
                    "CREATE MATERIALIZED VIEW mv_active REFRESH MANUAL AS (" +
                            "  SELECT ts, sym, max(price) AS max_price FROM base_t SAMPLE BY 1h" +
                            ") PARTITION BY DAY"
            );

            execute("INSERT INTO base_t VALUES ('btc', 100.0, '2024-09-10T10:00:00.000000Z')");
            drainWalAndMatViewQueues();
            execute("REFRESH MATERIALIZED VIEW mv_frozen FULL");
            execute("REFRESH MATERIALIZED VIEW mv_active FULL");
            drainWalAndMatViewQueues();
            drainMatViewQueue(engine);

            final TableToken frozenToken = engine.verifyTableName("mv_frozen");
            final MatViewStateStore stateStore = engine.getMatViewStateStore();
            Assert.assertTrue("refresh queue must be empty before testing frozen refusal", stateStore.isRefreshQueueEmpty());
            final MatViewState frozenState = stateStore.getViewState(frozenToken);
            Assert.assertNotNull(frozenState);

            // Seed non-zero EMA stats so we can verify REFRESH ... STATS does not clear them.
            Assert.assertTrue(frozenState.tryLock());
            try {
                frozenState.setRefreshMetricsForTesting(12_345L, 67_890L, 1_000_000L);
            } finally {
                frozenState.unlock();
            }

            final long refreshSeqBefore = frozenState.getRefreshSeq();
            final long avgCommitBefore = frozenState.getAvgCommitNanos();
            final long avgScanSampleBefore = frozenState.getAvgScanSampleNanos();
            final long avgScanRangeBefore = frozenState.getAvgScanRangeTsUnits();
            Assert.assertEquals(12_345L, avgCommitBefore);
            Assert.assertEquals(67_890L, avgScanSampleBefore);
            Assert.assertEquals(1_000_000L, avgScanRangeBefore);

            frozenDirNames.add(frozenToken.getDirName());
            frozenWalWriterCalls.set(0);

            final String[] refreshStatements = {
                    "REFRESH MATERIALIZED VIEW mv_frozen FULL",
                    "REFRESH MATERIALIZED VIEW mv_frozen INCREMENTAL",
                    "REFRESH MATERIALIZED VIEW mv_frozen RANGE FROM '2024-09-10T00:00:00.000000Z' TO '2024-09-11T00:00:00.000000Z'",
                    "REFRESH MATERIALIZED VIEW mv_frozen STATS"
            };
            for (String sql : refreshStatements) {
                try {
                    execute(sql);
                    Assert.fail("Expected frozen read-only refusal for: " + sql);
                } catch (CairoException e) {
                    Assert.assertTrue(
                            "Unexpected error message for " + sql + ": " + e.getFlyweightMessage(),
                            e.getMessage().contains("table is frozen read-only [table=mv_frozen]")
                    );
                }
                Assert.assertTrue("No refresh task must be enqueued for: " + sql, stateStore.isRefreshQueueEmpty());
                Assert.assertEquals("refreshSeq must stay untouched for: " + sql, refreshSeqBefore, frozenState.getRefreshSeq());
                Assert.assertEquals("avgCommitNanos must stay untouched for: " + sql, avgCommitBefore, frozenState.getAvgCommitNanos());
                Assert.assertEquals("avgScanSampleNanos must stay untouched for: " + sql, avgScanSampleBefore, frozenState.getAvgScanSampleNanos());
                Assert.assertEquals("avgScanRangeTsUnits must stay untouched for: " + sql, avgScanRangeBefore, frozenState.getAvgScanRangeTsUnits());
            }
            Assert.assertEquals(0, frozenWalWriterCalls.get());

            // Active sibling MV still accepts REFRESH normally.
            execute("INSERT INTO base_t VALUES ('btc', 250.0, '2024-09-10T11:00:00.000000Z')");
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW mv_active INCREMENTAL");
            drainMatViewQueue(engine);
            drainWalQueue();
            assertQuery("SELECT ts, sym, max_price FROM mv_active")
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
    public void testFrozenMvRowExpiryCleanupSkipsWithoutErrorsOrScans() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base_t (ts TIMESTAMP, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base_t VALUES
                    ('1970-01-01T00:00:00.000000Z', 1.0),
                    ('1970-01-02T00:00:00.000000Z', 2.0),
                    ('1970-01-03T00:00:00.000000Z', 3.0)""");
            drainWalAndMatViewQueues();

            // Scalar predicate (normally requires SELECT count() survivor scans) on frozen MV.
            execute("CREATE MATERIALIZED VIEW mv_frozen_scalar REFRESH IMMEDIATE AS (SELECT * FROM base_t)"
                    + " PARTITION BY DAY EXPIRE ROWS WHEN v < 3 CLEANUP EVERY 1s");
            // Bounds-based predicate on frozen MV.
            execute("CREATE MATERIALIZED VIEW mv_frozen_bounds REFRESH IMMEDIATE AS (SELECT * FROM base_t)"
                    + " PARTITION BY DAY EXPIRE ROWS WHEN ts < '1970-01-03T00:00:00.000000Z' CLEANUP EVERY 1s");
            drainWalAndMatViewQueues();

            final TableToken scalarToken = engine.verifyTableName("mv_frozen_scalar");
            final TableToken boundsToken = engine.verifyTableName("mv_frozen_bounds");
            final long scalarSeqBefore = engine.getTableSequencerAPI().lastTxn(scalarToken);
            final long boundsSeqBefore = engine.getTableSequencerAPI().lastTxn(boundsToken);

            frozenDirNames.add(scalarToken.getDirName());
            frozenDirNames.add(boundsToken.getDirName());
            frozenWalWriterCalls.set(0);

            final LogCapture logCapture = new LogCapture();
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                logCapture.start();
                setCurrentMicros(0);
                // Frozen MVs are skipped completely during discovery/loop start.
                Assert.assertFalse(job.runNow());
                setCurrentMicros(5_000_000L);
                Assert.assertFalse(job.runNow());
                // Direct cleanupTable() on frozen MVs also skips immediately without scanning or writing.
                Assert.assertFalse(job.cleanupTable(scalarToken, "v < 3"));
                Assert.assertFalse(job.cleanupTable(boundsToken, "ts < '1970-01-03T00:00:00.000000Z'"));

                Assert.assertEquals("frozen MVs must trigger zero survivor scans", 0, job.getScalarPartitionScanCount());
                Assert.assertEquals("frozen MVs must trigger zero WalWriter acquisitions", 0, frozenWalWriterCalls.get());
                Assert.assertEquals(scalarSeqBefore, engine.getTableSequencerAPI().lastTxn(scalarToken));
                Assert.assertEquals(boundsSeqBefore, engine.getTableSequencerAPI().lastTxn(boundsToken));

                // Active sibling policied MV is still reclaimed normally alongside frozen MVs.
                execute("CREATE MATERIALIZED VIEW mv_active_policied REFRESH IMMEDIATE AS (SELECT * FROM base_t)"
                        + " PARTITION BY DAY EXPIRE ROWS WHEN ts < '1970-01-03T00:00:00.000000Z' CLEANUP EVERY 1s");
                drainWalAndMatViewQueues();
                final TableToken activeToken = engine.verifyTableName("mv_active_policied");
                final long activeSeqBefore = engine.getTableSequencerAPI().lastTxn(activeToken);

                setCurrentMicros(10_000_000L);
                Assert.assertTrue(job.runNow());
                Assert.assertEquals("frozen MVs must still trigger zero WalWriter acquisitions", 0, frozenWalWriterCalls.get());
                Assert.assertEquals(scalarSeqBefore, engine.getTableSequencerAPI().lastTxn(scalarToken));
                Assert.assertEquals(boundsSeqBefore, engine.getTableSequencerAPI().lastTxn(boundsToken));
                Assert.assertEquals(activeSeqBefore + 2, engine.getTableSequencerAPI().lastTxn(activeToken));

                logCapture.drain();
                logCapture.assertNotLogged("row-expiry partition cleanup failed");
                logCapture.assertNotLogged("row-expiry cleanup failed");
                logCapture.assertNotLogged("table is frozen read-only");
            } finally {
                logCapture.stop();
            }
        });
    }

    @Test
    public void testFrozenMvRowExpiryCleanupMidSweepFreezeSkipsWithoutError() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base_t (ts TIMESTAMP, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base_t VALUES
                    ('1970-01-01T00:00:00.000000Z', 1.0),
                    ('1970-01-02T00:00:00.000000Z', 2.0),
                    ('1970-01-03T00:00:00.000000Z', 3.0)""");
            drainWalAndMatViewQueues();

            execute("CREATE MATERIALIZED VIEW mv_mid_sweep REFRESH IMMEDIATE AS (SELECT * FROM base_t)"
                    + " PARTITION BY DAY EXPIRE ROWS WHEN v < 3 CLEANUP EVERY 1s");
            drainWalAndMatViewQueues();

            final TableToken mvToken = engine.verifyTableName("mv_mid_sweep");
            final long seqBefore = engine.getTableSequencerAPI().lastTxn(mvToken);

            // Case 1: MV becomes frozen mid-sweep after survivor count compilation, right before getWalWriter.
            final AtomicInteger compilerCalls = new AtomicInteger();
            onSqlCompilerAcquire = () -> {
                // 1st call validates the predicate inside the reader block; 2nd call compiles the survivor
                // count query inside the partition loop, immediately before getWalWriter would run.
                if (compilerCalls.incrementAndGet() == 2) {
                    frozenDirNames.add(mvToken.getDirName());
                }
            };
            final LogCapture logCapture = new LogCapture();
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                logCapture.start();
                setCurrentMicros(0);
                Assert.assertFalse(job.runNow());
                Assert.assertTrue("mid-sweep freeze hook must have fired", frozenDirNames.contains(mvToken.getDirName()));
                Assert.assertEquals("mid-sweep freeze must fail fast at getWalWriter without looping", 1, frozenWalWriterCalls.get());
                Assert.assertEquals(seqBefore, engine.getTableSequencerAPI().lastTxn(mvToken));

                // Case 2: MV becomes frozen after getWalWriter succeeded, right before commitWithFence locks.
                onSqlCompilerAcquire = null;
                frozenDirNames.remove(mvToken.getDirName());
                frozenWalWriterCalls.set(0);
                onRoleSwitchReadLock = () -> frozenDirNames.add(mvToken.getDirName());
                setCurrentMicros(5_000_000L);
                Assert.assertFalse(job.runNow());
                Assert.assertTrue("commit-fence freeze hook must have fired", frozenDirNames.contains(mvToken.getDirName()));
                Assert.assertEquals(0, frozenWalWriterCalls.get());
                Assert.assertEquals(seqBefore, engine.getTableSequencerAPI().lastTxn(mvToken));

                logCapture.drain();
                logCapture.assertNotLogged("row-expiry partition cleanup failed");
                logCapture.assertNotLogged("row-expiry cleanup failed");
            } finally {
                onSqlCompilerAcquire = null;
                onRoleSwitchReadLock = null;
                logCapture.stop();
            }
        });
    }

    @Test
    public void testFrozenTableRejectsCachedWriterCommits() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_cached (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t_cached VALUES (1, '2024-09-10T10:00:00.000000Z')");
            drainWalQueue();

            final TableToken token = engine.verifyTableName("t_cached");
            final long seqBefore = engine.getTableSequencerAPI().lastTxn(token);
            final DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration lineHttpConf =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            final DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineHttpConf);
            try (WeakClosableObjectPool<SymbolCache> symbolCachePool = new WeakClosableObjectPool<>(
                    () -> new SymbolCache(lineHttpConf.getMicrosecondClock(), lineHttpConf.getSymbolCacheWaitUsBeforeReload()),
                    1
            )) {
                try (WalTableUpdateDetails tud = new WalTableUpdateDetails(
                        engine,
                        AllowAllSecurityContext.INSTANCE,
                        engine.getWalWriter(token),
                        defaultColumnTypes,
                        new Utf8String("t_cached"),
                        symbolCachePool,
                        -1,
                        false,
                        Long.MAX_VALUE
                )) {
                    final TableWriterAPI writer = tud.getWriter();
                    TableWriter.Row row = writer.newRow(1_725_962_401_000_000L);
                    row.putLong(0, 2L);
                    row.append();

                    frozenDirNames.add(token.getDirName());
                    try {
                        tud.commit(false);
                        Assert.fail("expected frozen read-only refusal");
                    } catch (CommitFailedException e) {
                        Assert.assertFalse(e.isTableDropped());
                        TestUtils.assertContains(e.getReason().getMessage(), "table is frozen read-only");
                    }
                    Assert.assertEquals(0, writer.getUncommittedRowCount());
                    Assert.assertEquals(seqBefore, engine.getTableSequencerAPI().lastTxn(token));

                    row = writer.newRow(1_725_962_402_000_000L);
                    row.putLong(0, 3L);
                    row.append();
                    final Lock lock = engine.getRoleSwitchReadLock();
                    lock.lock();
                    try {
                        tud.commitUnderRoleSwitchFence();
                        Assert.fail("expected frozen read-only refusal under fence");
                    } catch (CommitFailedException e) {
                        Assert.assertFalse(e.isTableDropped());
                        TestUtils.assertContains(e.getReason().getMessage(), "table is frozen read-only");
                    } finally {
                        lock.unlock();
                    }
                    Assert.assertEquals(0, writer.getUncommittedRowCount());
                    Assert.assertEquals(seqBefore, engine.getTableSequencerAPI().lastTxn(token));
                }

                frozenDirNames.remove(token.getDirName());
                try (WalTableUpdateDetails tud = new WalTableUpdateDetails(
                        engine,
                        AllowAllSecurityContext.INSTANCE,
                        engine.getWalWriter(token),
                        defaultColumnTypes,
                        new Utf8String("t_cached"),
                        symbolCachePool,
                        -1,
                        true,
                        Long.MAX_VALUE
                )) {
                    final TableWriter.Row row = tud.getWriter().newRow(1_725_962_403_000_000L);
                    row.putLong(0, 4L);
                    row.append();
                    frozenDirNames.add(token.getDirName());
                }
            }

            Assert.assertEquals(seqBefore, engine.getTableSequencerAPI().lastTxn(token));
            drainWalQueue();
            assertQuery("SELECT x FROM t_cached")
                    .noLeakCheck()
                    .expectSize()
                    .returns("x\n1\n");
        });
    }

    private boolean baseWalDirExists(TableToken baseToken) {
        try (Path path = new Path()) {
            path.of(configuration.getDbRoot()).concat(baseToken).concat(WalUtils.WAL_NAME_BASE).put(1);
            return configuration.getFilesFacade().exists(path.$());
        }
    }
}
