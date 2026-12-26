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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.file.BlockFileReader;
import io.questdb.cairo.mv.ForwardingMatViewStateStore;
import io.questdb.cairo.mv.MatViewBacklog;
import io.questdb.cairo.mv.MatViewDefinition;
import io.questdb.cairo.mv.MatViewRefreshJob;
import io.questdb.cairo.mv.MatViewRefreshTask;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.mv.MatViewStateReader;
import io.questdb.cairo.mv.MatViewStateStore;
import io.questdb.cairo.mv.MatViewStateStoreImpl;
import io.questdb.cairo.mv.MatViewTimerJob;
import io.questdb.cairo.wal.WalPurgeJob;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.griffin.SqlException;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * Pins the pending-invalidation handoff on a plain primary (no role switch). An apply-time
 * {@code INVALIDATE} publishes its marker before attempting the view latch. If a concurrent refresh owns
 * the latch, its post-release handoff wakes one retry while retaining the marker until a durable invalid
 * mint succeeds. The view therefore cannot remain {@code valid} on disk with stale rows.
 * <p>
 * Most tests drive the race deterministically with a {@code @TestOnly} seam that fires while a lock-holder
 * (a refresh, or {@code invalidateView} itself) holds the view lock and marks the view pending -- the marker
 * half of what a losing concurrent {@code invalidateView} issues; the holder's completion must wake it.
 * {@link #testRefreshHoldingLockFinalizesDeferredInvalidationWithQueuedTask()} exercises a marker plus an
 * already-queued duplicate delivery,
 * {@link #testLockContendedInvalidationDefersWithReason()} exercises the real defer site itself, and the
 * {@code testFullRefreshLosingLock*} pair drives the real reschedule-sentinel site (a full refresh losing
 * the latch) end-to-end.
 * <p>
 * The post-release handoff's read-only skip of the marker wake is pinned here by
 * {@link #testReadOnlyEngineLeavesDeferredInvalidationUntouched()}: a mutable-flag engine (injected via
 * {@link AbstractCairoTest#engineFactory}) lets the test turn {@code isReadOnlyMode()} true under a held view
 * latch and then route the unlock through {@code finalizeAndUnlock}, standing in for a demote that turns the
 * node read-only while a lock-holder completes. The OSS base engine only ever reads the static
 * {@code isReadOnlyInstance()} flag, so the flip is synthetic -- but the branch it drives is real, and its
 * production trigger (an in-place role switch) lives in the enterprise demote suite
 * ({@code MatViewInvalidateQuiesceWedgeTest}, {@code MatViewInvalidateRepromoteLosslessTest},
 * {@code MatViewSwitchInvariantsTest}), which drives the read-only deferral end-to-end through a live demote
 * cascade.
 */
public class MatViewPendingInvalidationTrapTest extends AbstractCairoTest {

    // The view rows of the fixture's base rows: the last price of each symbol in the 12:00 bucket.
    private static final String FIXTURE_ROWS = """
            sym\tprice\tts
            gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
            jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
            """;
    // The view rows once the base also holds gbpusd 1.5 at 13:01.
    private static final String GBPUSD_13H_ROWS = """
            sym\tprice\tts
            gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
            gbpusd\t1.5\t2024-09-10T13:00:00.000000Z
            jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
            """;
    // Counts 2-arg enqueueFullRefresh(TableToken, Object) calls that reach the engine-installed
    // store wrapper. The 1-arg overload forwards straight to the delegate, and impl-internal
    // redeliveries bypass the wrapper entirely, so neither is counted here.
    // Reset to 0 before every test.
    private static final AtomicInteger engineFullRefreshEnqueues = new AtomicInteger();
    // Counts enqueueIncrementalRefresh calls that reach the engine-installed store wrapper.
    // Impl-internal redeliveries bypass the wrapper and are not counted. Reset to 0 before
    // every test.
    private static final AtomicInteger engineIncrementalRefreshEnqueues = new AtomicInteger();
    // While set, the next 5-arg enqueueInvalidate on the engine store throws (a wake enqueue
    // failure at the engine-wrapper boundary). One-shot. Reset before every test.
    private static final AtomicBoolean isInvalidateWakeFailureArmed = new AtomicBoolean();
    // While set, the next reenqueueRefreshTask on the engine store models the impl-level
    // put-back failure contract (facet retry flag recorded, then OOM). One-shot.
    private static final AtomicBoolean isPutBackFailureArmed = new AtomicBoolean();
    // A test-controlled read-only flip. The OSS engine reads a static isReadOnlyInstance() flag; the
    // injected engine below ORs this in so a test can turn the node read-only mid-hold, standing in for the
    // enterprise demote that toggles isReadOnlyMode() dynamically. Reset to false before every test.
    private static final AtomicBoolean isReadOnly = new AtomicBoolean();
    // While set, the injected engine reports isMatViewRefreshSuspended() true, modelling the
    // promote window where the refresh job must put dequeued tasks back. Reset before every test.
    private static final AtomicBoolean isRefreshSuspended = new AtomicBoolean();
    // While set, the next reenqueuePendingOnResume on the engine store models the impl-level
    // redelivery failure contract (facet retry flags recorded, then OOM). One-shot.
    private static final AtomicBoolean isResumeRedeliveryFailureArmed = new AtomicBoolean();
    // One-shot: the next getWalWriter for the armed view token throws a generic critical error
    // (non-suspended, non-auth), then self-disarms. Models an unexpected terminal rebuild
    // failure. Reset to null before every test.
    private static final AtomicReference<TableToken> walGenericFailureToken = new AtomicReference<>();
    // A test-controlled sticky writer refusal: while set, getWalWriter refuses this view's token with a
    // read-only authorization error even though isReadOnlyMode() stays false -- the enterprise TOCTOU
    // where a demote flips the writer chokepoint after invalidateView's top-of-method guard passed.
    // Reset to null before every test.
    private static final AtomicReference<TableToken> walRefusalToken = new AtomicReference<>();
    // One-shot: the next getWalWriter for the armed view token throws the table-suspended
    // refusal, then self-disarms. Models a suspension landing in the window between a path's
    // up-front isViewWriteSuspended gate and its writer acquire. Reset to null before every test.
    private static final AtomicReference<TableToken> walSuspendedRefusalToken = new AtomicReference<>();

    @BeforeClass
    public static void setUpStatic() throws Exception {
        // Inject an engine whose isReadOnlyMode() follows the isReadOnly flag, so a lock-holder can be turned
        // read-only mid-hold without a live role switch. When isReadOnly is false (setup, and every other
        // test) this is identical to the base engine. getWalWriter additionally refuses the armed view
        // token, modelling the enterprise writer chokepoint refusing after the top-level guard passed.
        AbstractCairoTest.engineFactory = conf -> new CairoEngine(conf) {
            @Override
            protected MatViewStateStore createMatViewStateStore() {
                return new InstrumentedStateStore(super.createMatViewStateStore());
            }

            @Override
            public @NotNull WalWriter getWalWriter(TableToken tableToken) {
                if (tableToken.equals(walRefusalToken.get())) {
                    throw CairoException.readOnlyAccess();
                }
                final TableToken suspendedToken = walSuspendedRefusalToken.get();
                if (tableToken.equals(suspendedToken) && walSuspendedRefusalToken.compareAndSet(suspendedToken, null)) {
                    throw CairoException.tableSuspended(tableToken);
                }
                final TableToken genericToken = walGenericFailureToken.get();
                if (tableToken.equals(genericToken) && walGenericFailureToken.compareAndSet(genericToken, null)) {
                    throw CairoException.critical(0).put("test generic wal writer failure [table=").put(tableToken.getTableName()).put(']');
                }
                return super.getWalWriter(tableToken);
            }

            @Override
            public boolean isMatViewRefreshSuspended() {
                return isRefreshSuspended.get() || super.isMatViewRefreshSuspended();
            }

            @Override
            public boolean isReadOnlyMode() {
                return isReadOnly.get() || super.isReadOnlyMode();
            }
        };
        AbstractCairoTest.setUpStatic();
    }

    @Override
    public void setUp() {
        super.setUp();
        // Materialized views require dev mode; without it the engine installs a no-op state store.
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        engineFullRefreshEnqueues.set(0);
        engineIncrementalRefreshEnqueues.set(0);
        isInvalidateWakeFailureArmed.set(false);
        isPutBackFailureArmed.set(false);
        isReadOnly.set(false);
        isRefreshSuspended.set(false);
        isResumeRedeliveryFailureArmed.set(false);
        walGenericFailureToken.set(null);
        walRefusalToken.set(null);
        walSuspendedRefusalToken.set(null);
    }

    @Test
    public void testAddRefreshRangeLostOnSuspendedWriterAcquireInvalidatesView() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();
            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            // The view's WAL refuses the range task's writer as suspended. The task cannot persist the range, which
            // only it carries, so the view's backlog is lost and the view gets an invalidation, which goes through at
            // once, since the view's WAL takes writes again.
            execute("UPDATE base_price SET price = 9.9 WHERE sym = 'jpyusd'");
            drainWalQueue();
            walSuspendedRefusalToken.set(viewToken);
            drainWalAndMatViewQueues();

            Assert.assertNull("the range task must consume the one-shot refusal", walSuspendedRefusalToken.get());
            Assert.assertTrue(state.isInvalid());
            Assert.assertEquals(MatViewBacklog.LOST_UPDATE_FAILED, state.getBacklogLostReason());
            Assert.assertEquals(0, state.getRefreshIntervals().size());
            assertQuery("SELECT view_status, invalidation_reason FROM materialized_views() WHERE view_name = 'price_1h'")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("view_status\tinvalidation_reason\ninvalid\t" + MatViewRefreshJob.RANGE_LOST_WHILE_SUSPENDED_REASON + "\n");
            assertExceptionNoLeakCheck(
                    "REFRESH MATERIALIZED VIEW price_1h RESUME",
                    "REFRESH MATERIALIZED VIEW ".length(),
                    "materialized view backlog is lost [reason=backlog update failed]; RESUME cannot catch up on base"
                            + " changes made while the view was invalid. Run REFRESH MATERIALIZED VIEW price_1h RESUME SKIP"
                            + " BACKLOG, then REFRESH ... RANGE over the gap"
            );
            assertJpyPrice("103.21");
        });
    }

    @Test
    public void testAddRefreshRangeFailureInvalidatesView() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();
            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            // A generic writer-acquire failure of the range task is a refresh failure: the view goes invalid with
            // the error in memory, as for the refresh-intervals update. The view's cache, which becomes the backlog
            // it starts with, lacks the UPDATE's range, which only the task carries: the backlog is lost, and RESUME
            // refuses instead of catching up without the range.
            execute("UPDATE base_price SET price = 9.9 WHERE sym = 'jpyusd'");
            drainWalQueue();
            walGenericFailureToken.set(viewToken);
            drainMatViewQueue(engine);

            Assert.assertNull("the range task must consume the one-shot failure", walGenericFailureToken.get());
            Assert.assertTrue(state.isInvalid());
            Assert.assertFalse(state.isLocked());
            Assert.assertTrue(state.tryLock());
            try {
                TestUtils.assertContains(state.getInvalidationReason(), "test generic wal writer failure [table=price_1h]");
            } finally {
                state.unlock();
            }
            Assert.assertEquals(MatViewBacklog.LOST_UPDATE_FAILED, state.getBacklogLostReason());
            assertExceptionNoLeakCheck(
                    "REFRESH MATERIALIZED VIEW price_1h RESUME",
                    "REFRESH MATERIALIZED VIEW ".length(),
                    "materialized view backlog is lost [reason=backlog update failed]; RESUME cannot catch up on base"
                            + " changes made while the view was invalid. Run REFRESH MATERIALIZED VIEW price_1h RESUME SKIP"
                            + " BACKLOG, then REFRESH ... RANGE over the gap"
            );
            Assert.assertTrue(state.isInvalid());
            assertJpyPrice("103.21");
        });
    }

    @Test
    public void testAddRefreshRangeFollowsRenamedView() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();
            final TableToken viewToken = fixture.viewToken();

            // The view is renamed at the storage level after the UPDATE queues its range task, so the task carries
            // the old name and cannot open the view's writer. It re-queues itself under the new name, which then
            // recomputes the range. RENAME TABLE rejects materialized views, so the test renames the storage.
            execute("UPDATE base_price SET price = 9.9 WHERE sym = 'jpyusd'");
            drainWalQueue();
            engine.applyTableRename(viewToken, viewToken.renamed("price_1h_renamed"));
            drainWalAndMatViewQueues();

            assertQuery("SELECT view_name, view_status FROM materialized_views()")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            view_name\tview_status
                            price_1h_renamed\tvalid
                            """);
            assertQuery("SELECT sym, price FROM price_1h_renamed WHERE sym = 'jpyusd'")
                    .noLeakCheck()
                    .returns("sym\tprice\njpyusd\t9.9\n");
        });
    }

    @Test
    public void testAddRefreshRangeRetriesAfterReadOnlyRefusal() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();
            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            // The view's writer refuses with a read-only authorization error while the node still reports itself
            // writable (the enterprise demote TOCTOU). The range task re-queues itself instead of failing the view,
            // and recomputes the range once the refusal clears. Only the range task can bring the UPDATE's value:
            // the WAL scan of the incremental refresh skips the UPDATE.
            execute("UPDATE base_price SET price = 9.9 WHERE sym = 'jpyusd'");
            drainWalQueue();
            walRefusalToken.set(viewToken);
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                final AtomicInteger dequeueCount = new AtomicInteger();
                job.setOnRefreshTaskDequeuedForTesting(() -> {
                    final int dequeue = dequeueCount.incrementAndGet();
                    if (dequeue == 3) {
                        walRefusalToken.set(null);
                    }
                    Assert.assertTrue("the refused tasks must not grow the queue", dequeue <= 10);
                });
                drainMatViewQueue(job);
                Assert.assertTrue("the refused range task must run again", dequeueCount.get() > 2);
            } finally {
                walRefusalToken.set(null);
            }
            drainWalAndMatViewQueues();

            Assert.assertFalse(state.isInvalid());
            Assert.assertEquals(0, state.getRefreshIntervals().size());
            assertPriceViewValid();
            assertJpyPrice("9.9");
        });
    }

    @Test
    public void testAddRefreshRangeReadOnlyRefusalOfCacheWriteDefers() throws Exception {
        assertMemoryLeak(() -> {
            // a valid view, an invalid one, and a valid one with an invalidation pending
            for (int viewKind = 0; viewKind < 3; viewKind++) {
                final boolean isInvalid = viewKind == 1;
                final boolean isInvalidationPending = viewKind == 2;
                // A MANUAL view, whose UPDATE queues only its range task, refreshed at base txn 1.
                createBasePriceTable();
                execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL AS (" +
                        "SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h" +
                        ") PARTITION BY DAY");
                insertBasePriceRows();
                drainWalQueue();
                execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
                drainWalAndMatViewQueues();
                final MatViewFixture fixture = resolvePriceViewFixture();
                final TableToken viewToken = fixture.viewToken();
                final MatViewState state = fixture.state();
                if (isInvalid) {
                    engine.getMatViewStateStore().enqueueInvalidate(viewToken, "test invalidation");
                    drainWalAndMatViewQueues();
                    Assert.assertTrue(state.isInvalid());
                }
                if (isInvalidationPending) {
                    state.markAsPendingInvalidation("pending invalidation");
                }

                // The node turns read-only while the UPDATE's range task holds the view lock, after it acquired the
                // view's writer: the commit fence refuses the view state event that persists the cache with the range.
                // The refusal is a deferral, not a failure: the task neither invalidates the view nor loses its
                // backlog, and writes nothing, while the in-memory cache keeps the range. A pending invalidation stays
                // pending, as the release on a read-only node wakes nothing.
                execute("UPDATE base_price SET price = 9.9 WHERE sym = 'jpyusd'");
                drainWalQueue();
                final long viewSeqTxn = engine.getTableSequencerAPI().lastTxn(viewToken);
                final AtomicBoolean hasFired = new AtomicBoolean();
                try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                    job.setOnHoldingLockForTesting(() -> {
                        if (hasFired.compareAndSet(false, true)) {
                            isReadOnly.set(true);
                        }
                    });
                    drainMatViewQueue(job);
                } finally {
                    isReadOnly.set(false);
                }
                drainWalQueue();
                Assert.assertTrue("the seam must have fired during the hold", hasFired.get());
                Assert.assertFalse(state.isLocked());
                Assert.assertEquals(isInvalid, state.isInvalid());
                Assert.assertEquals(isInvalid ? "test invalidation" : null, state.getInvalidationReasonForReport());
                Assert.assertNull(state.getBacklogLostReason());
                Assert.assertEquals("the refused task must write nothing", viewSeqTxn, engine.getTableSequencerAPI().lastTxn(viewToken));
                Assert.assertEquals(2, state.getRefreshIntervalsBaseTxn());
                final LongList updatedDay = new LongList();
                updatedDay.add(parseFloorPartialTimestamp("2024-09-10T00:00:00.000000Z"));
                updatedDay.add(parseFloorPartialTimestamp("2024-09-10T23:59:59.999999Z"));
                TestUtils.assertEquals(updatedDay, state.getRefreshIntervals());
                assertQuery("SELECT view_name, view_status FROM materialized_views()")
                        .noRandomAccess()
                        .noLeakCheck()
                        .returns("view_name\tview_status\nprice_1h\t" + (isInvalid ? "invalid" : "valid") + "\n");
                assertJpyPrice("103.21");
                Assert.assertEquals(isInvalidationPending ? "pending invalidation" : null, state.getPendingInvalidationReason());
                if (isInvalidationPending) {
                    // A lock holder's release on the writable node wakes the invalidation, which persists the cache,
                    // the range included, as the backlog the view starts with.
                    Assert.assertTrue(state.tryLock());
                    MatViewRefreshJob.finalizeAndUnlock(engine, engine.getMatViewStateStore(), viewToken, state, false);
                    drainWalAndMatViewQueues();
                    Assert.assertTrue(state.isInvalid());
                    Assert.assertEquals(viewSeqTxn + 1, engine.getTableSequencerAPI().lastTxn(viewToken));
                    try (Path path = new Path(); BlockFileReader reader = new BlockFileReader(configuration)) {
                        path.of(configuration.getDbRoot()).concat(viewToken).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME);
                        reader.of(path.$());
                        final MatViewStateReader persisted = new MatViewStateReader().of(reader, viewToken);
                        Assert.assertTrue(persisted.isInvalid());
                        TestUtils.assertEquals("pending invalidation", persisted.getInvalidationReason());
                        Assert.assertEquals(2, persisted.getRefreshIntervalsBaseTxn());
                        TestUtils.assertEquals(updatedDay, persisted.getRefreshIntervals());
                    }
                    assertQuery("SELECT view_name, view_status, invalidation_reason FROM materialized_views()")
                            .noRandomAccess()
                            .noLeakCheck()
                            .returns("view_name\tview_status\tinvalidation_reason\nprice_1h\tinvalid\tpending invalidation\n");
                    assertJpyPrice("103.21");

                    // RESUME catches up on the range
                    execute("REFRESH MATERIALIZED VIEW price_1h RESUME");
                    drainWalQueue();
                    execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
                    drainWalAndMatViewQueues();
                    assertPriceViewValid();
                    assertJpyPrice("9.9");
                }
                execute("DROP MATERIALIZED VIEW price_1h");
                execute("DROP TABLE base_price");
                drainWalAndMatViewQueues();
            }
        });
    }

    @Test
    public void testAddRefreshRangeKeepsRangeOnInvalidationPublishedBeforeLock() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();
            final MatViewState state = fixture.state();

            // An invalidation lands between the range task's checks and its lock. The view is still valid once the task
            // holds the lock, so the task takes the range, which only it carries, into the view's cache, and its release
            // wakes the invalidation, which makes the cache, the range included, the backlog the view starts with.
            // RESUME then recomputes the range.
            execute("UPDATE base_price SET price = 9.9 WHERE sym = 'jpyusd'");
            drainWalQueue();
            final AtomicBoolean hasFired = new AtomicBoolean();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnBeforeRefreshLockForTesting(() -> {
                    if (hasFired.compareAndSet(false, true)) {
                        state.markAsPendingInvalidation("invalidation before the lock");
                    }
                });
                drainMatViewQueue(job);
            }
            drainWalAndMatViewQueues();

            Assert.assertTrue(hasFired.get());
            Assert.assertTrue(state.isInvalid());
            Assert.assertEquals(2, state.getRefreshIntervalsBaseTxn());
            final LongList updatedDay = new LongList();
            updatedDay.add(parseFloorPartialTimestamp("2024-09-10T00:00:00.000000Z"));
            updatedDay.add(parseFloorPartialTimestamp("2024-09-10T23:59:59.999999Z"));
            TestUtils.assertEquals(updatedDay, state.getRefreshIntervals());
            assertQuery("select view_name, base_table_name, view_status, invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status\tinvalidation_reason
                            price_1h\tbase_price\tinvalid\tinvalidation before the lock
                            """);
            assertJpyPrice("103.21");

            execute("REFRESH MATERIALIZED VIEW price_1h RESUME");
            drainWalAndMatViewQueues();
            assertPriceViewValid();
            assertJpyPrice("9.9");
        });
    }

    @Test
    public void testApplyWalBatchWithUpdatePublishesNoInvalidation() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            // Hold the latch, so that an INVALIDATE would publish its marker and lose the lock: the marker would
            // stay observable instead of being consumed by the invalid mint.
            Assert.assertTrue(state.tryLock());
            try {
                // Three commits form ONE apply batch. The UPDATE in the middle no longer replaces the batch's
                // incremental notification with an INVALIDATE: the batch publishes the notification and the
                // UPDATE's range task, and neither publishes an invalidation marker.
                execute("insert into base_price (sym, price, ts) values('gbpusd', 1.320, '2024-09-10T16:00')");
                execute("update base_price set price = 1.111 where sym = 'gbpusd'");
                execute("insert into base_price (sym, price, ts) values('gbpusd', 1.321, '2024-09-10T17:00')");
                drainWalQueue();
                drainMatViewQueue(engine);

                Assert.assertFalse("the UPDATE must not publish an invalidation", state.isPendingInvalidation());
                Assert.assertFalse(state.isInvalid());
            } finally {
                MatViewRefreshJob.finalizeAndUnlock(engine, engine.getMatViewStateStore(), viewToken, state, false);
            }

            // The deferred range task and the incremental notification then refresh the view with every row of the
            // batch, the UPDATE's included.
            drainWalAndMatViewQueues();
            assertPriceViewValid();
            assertQuery("price_1h order by ts, sym")
                    .timestamp("ts")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\tprice\tts
                            gbpusd\t1.111\t2024-09-10T12:00:00.000000Z
                            jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                            gbpusd\t1.111\t2024-09-10T16:00:00.000000Z
                            gbpusd\t1.321\t2024-09-10T17:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testClosedStateLeavesDeferredInvalidationUntouched() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            // Baseline: the view refreshed and is valid.
            assertPriceViewValid();

            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            // Pins the post-release handoff's isClosed early-return. Model a lock-holder completing while
            // the owner store tears down with
            // a deferral parked on the view: hold the latch as a refresh would, mark the view pending
            // (the marker a losing concurrent invalidateView left), close() the state mid-hold (close
            // cannot take the held latch, so it only flags closed and leaves the parked factory for
            // the holder), then route the unlock through finalizeAndUnlock -- the shared tail every
            // holder uses. finalize must skip: the marker dies with the discarded state and nothing
            // may be enqueued, while the unlock tail (tryCloseIfClosed) still frees the parked factory.
            Assert.assertTrue(state.tryLock());
            try {
                state.markAsPendingInvalidation("update operation");
                state.close();
                Assert.assertTrue(state.isClosed());
                MatViewRefreshJob.finalizeAndUnlock(engine, engine.getMatViewStateStore(), viewToken, state, false);
            } finally {
                if (state.isLocked()) {
                    state.unlock();
                }
            }

            // finalize never clears the marker on any branch -- it only enqueues and retains. Were the
            // isClosed clause absent, finalize would enqueue a force=true INVALIDATE against the
            // discarded state and still leave the marker in place, for the drain-time invalidateView to
            // consume when it mints invalid state. The assert below only pins marker-retention-until-
            // drain, which would hold either way; the post-drain view_status check further down is the
            // load-bearing oracle that proves the isClosed clause suppressed the enqueue.
            Assert.assertTrue("closed-state finalize must leave the deferral marker set", state.isPendingInvalidation());
            Assert.assertEquals("update operation", state.getPendingInvalidationReason());

            // Proof that finalize queued nothing: a full drain mints no invalidation and the view
            // stays valid on disk.
            drainMatViewQueue(engine);
            drainWalQueue();
            assertPriceViewValid();
        });
    }

    @Test
    public void testConcurrentFullPublicationRetriesAfterReasonWinsCas() throws Exception {
        assertConcurrentCasRetryScenario(true);
    }

    @Test
    public void testConcurrentReasonPublicationRetriesAfterFullWinsCas() throws Exception {
        assertConcurrentCasRetryScenario(false);
    }

    @Test
    public void testDeclinedInvalidationDoesNotCascadeToChainedView() throws Exception {
        assertMemoryLeak(() -> {
            createBasePriceTable();
            // A MANUAL DEFERRED parent never refreshes incrementally, so lastRefreshBaseTxn stays -1 and a
            // base-table invalidation (delivered force=false) declines to invalidate it.
            execute("create materialized view price_1h refresh manual deferred as (" +
                    "select sym, last(price) as price, ts from base_price sample by 1h" +
                    ") partition by DAY");
            // A chained child on the parent view: a parent cascade would be its only invalidation route.
            execute("create materialized view price_1d refresh manual deferred as (" +
                    "select sym, last(price) as price, ts from price_1h sample by 1d" +
                    ") partition by DAY");
            execute("insert into base_price (sym, price, ts) values" +
                    "('gbpusd', 1.320, '2024-09-10T12:01')" +
                    ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                    ",('jpyusd', 103.21, '2024-09-10T12:02')");
            drainWalQueue(); // apply the base rows; MANUAL DEFERRED views do not refresh on base writes

            // A base rename fires a base-table INVALIDATE task for the base table's dependents.
            execute("rename table base_price to base_price2");
            drainWalQueue();
            drainMatViewQueue(engine);
            drainWalQueue();

            // The parent declines the non-forced invalidation (never incrementally refreshed) and stays
            // valid, so nothing may cascade: the chained child must stay valid too.
            assertQuery("select view_name, base_table_name, view_status from materialized_views order by view_name")
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status
                            price_1d\tprice_1h\tvalid
                            price_1h\tbase_price\tvalid
                            """);

            // A real (force=true, view-scoped) invalidation of the parent mints it invalid, and no longer
            // cascades either: the child stays valid, consistent with the parent's rows.
            engine.getMatViewStateStore().enqueueInvalidate(engine.verifyTableName("price_1h"), "test invalidation");
            drainMatViewQueue(engine);
            drainWalQueue();
            drainMatViewQueue(engine);
            drainWalQueue();

            assertQuery("select view_name, base_table_name, view_status, invalidation_reason from materialized_views order by view_name")
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status\tinvalidation_reason
                            price_1d\tprice_1h\tvalid\t
                            price_1h\tbase_price\tinvalid\ttest invalidation
                            """);
        });
    }

    @Test
    public void testDependentViewReleaseDefectPropagates() throws Exception {
        // The dependent-view loop absorbs only a queue growth failure from a view's release. Any other
        // throwable is a defect, so it leaves the refresh job. The release frees the view lock before its
        // wake runs, and the failed wake records its facet for the retry scan, which then delivers the
        // invalidation.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();
            final MatViewState state = fixture.state();
            final FailOnceStateStore failOnceStore = new FailOnceStateStore(
                    engine.getMatViewStateStore(), FailOnceStateStore.FAIL_INVALIDATE_DEFECT, "test enqueue defect"
            );

            execute("INSERT INTO base_price (sym, price, ts) VALUES ('gbpusd', 1.5, '2024-09-10T13:01')");
            drainWalQueue();
            final AtomicBoolean hasPublished = new AtomicBoolean();
            try (MatViewRefreshJob job = new MatViewRefreshJob(engine, 1, failOnceStore)) {
                // Publishes an invalidation between the refresh's pre-lock check and its lock attempt, so the
                // refresh stops at its re-check and releases the view with an invalidation to wake.
                job.setOnBeforeRefreshLockForTesting(() -> {
                    if (hasPublished.compareAndSet(false, true)) {
                        state.markAsPendingInvalidation("invalidated by the lock holder");
                    }
                });
                try {
                    drainMatViewQueue(job);
                    Assert.fail("expected the defect to propagate");
                } catch (IllegalStateException expected) {
                    Assert.assertEquals("test enqueue defect", expected.getMessage());
                }
            }
            Assert.assertFalse("the release must free the view lock", state.isLocked());

            drainMatViewQueue(engine);
            Assert.assertTrue("the retry scan must deliver the invalidation", state.isInvalid());
        });
    }

    @Test
    public void testDependentViewReleaseFailureKeepsBaseTableRefreshing() throws Exception {
        // A base commit's refresh releases each dependent view inside its loop. When a release fails, here
        // because the invalidation it wakes cannot reach the queue, the loop logs the failure and carries on:
        // the failed wake has already recorded its facet for the retry scan. The loop then reaches
        // notifyBaseRefreshed, so the base table's later commits still enqueue refreshes.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();
            final MatViewState state = fixture.state();
            final MatViewStateStore store = engine.getMatViewStateStore();
            final FailOnceStateStore failOnceStore = new FailOnceStateStore(
                    store, FailOnceStateStore.FAIL_INVALIDATE, "test queue growth failure"
            );

            execute("INSERT INTO base_price (sym, price, ts) VALUES ('gbpusd', 1.5, '2024-09-10T13:01')");
            drainWalQueue();
            final AtomicBoolean hasPublished = new AtomicBoolean();
            try (MatViewRefreshJob job = new MatViewRefreshJob(engine, 1, failOnceStore)) {
                // Publishes an invalidation between the refresh's pre-lock check and its lock attempt, so the
                // refresh stops at its re-check and releases the view with an invalidation to wake.
                job.setOnBeforeRefreshLockForTesting(() -> {
                    if (hasPublished.compareAndSet(false, true)) {
                        state.markAsPendingInvalidation("invalidated by the lock holder");
                    }
                });
                drainMatViewQueue(job);
            }
            Assert.assertTrue("the test must exercise the injected queue failure", failOnceStore.hasFired.get());

            execute("INSERT INTO base_price (sym, price, ts) VALUES ('gbpusd', 1.6, '2024-09-10T14:01')");
            drainWalQueue();
            Assert.assertFalse("a later base commit must still enqueue a refresh", store.isRefreshQueueEmpty());
        });
    }

    @Test
    public void testDroppedViewFinalizeSkipsWakeWhenCloseRaces() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken viewToken = new TableToken("dropped_view", "dropped_view~1", null, 1, true, false, false);
            // Isolates the isDropped clause that testDroppedViewLeavesDeferredInvalidationUntouched
            // cannot: that job-driven test always has tryCloseIfDropped win the just-freed latch and flip
            // isClosed() true before the gate runs, so isDropped and isClosed agree there and removing
            // either one alone still leaves the other standing guard. Model instead the race where
            // tryCloseIfDropped loses the latch to a concurrent holder -- dropped stays true, but
            // isClosed() never flips -- by overriding isClosed() to stay false on a synthetic state. With
            // the view never invalidated either, the isDropped clause is now the ONLY thing stopping
            // finalize from waking a marker against a dropped view.
            final MatViewState viewState = new MatViewState(
                    new MatViewDefinition(),
                    (event, tableToken, baseTableTxn, errorMessage, latencyUs) -> {
                    }
            ) {
                @Override
                public boolean isClosed() {
                    return false;
                }
            };
            final CountingStateStore countingStore = new CountingStateStore(engine.getMatViewStateStore(), false, false, 0, 0);
            try {
                Assert.assertTrue(viewState.tryLock());
                viewState.markAsPendingInvalidation("update operation");
                viewState.markAsDropped();
                MatViewRefreshJob.finalizeAndUnlock(engine, countingStore, viewToken, viewState, false);

                Assert.assertEquals("finalize must not wake the marker for a dropped view", 0, countingStore.invalidateEnqueues.get());
                Assert.assertTrue("the marker dies with the dropped state, never consumed", viewState.isPendingInvalidation());
            } finally {
                if (viewState.isLocked()) {
                    viewState.unlock();
                }
                viewState.close();
            }
        });
    }

    @Test
    public void testDroppedViewLeavesDeferredInvalidationUntouched() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            final MatViewState state = fixture.state();

            // Pins the dropped-view finalize path as a GROUP: a deferral lands mid-hold AND the view is
            // dropped during the same hold. In this job-driven scenario dropped, closed, and invalid all
            // end up true by the time finalize reads the gate -- unlockAndTryClose's tryCloseIfDropped
            // wins the just-freed latch and flips isClosed() before the gate runs, and the refresh itself
            // independently fails into invalid once its view is gone. The store's removeViewState marks
            // the state dropped but cannot free the parked factory (the refresh holds the latch), so the
            // holder's finalize must skip the dead deferral -- the counting store must observe zero
            // invalidation wakes -- and its unlock tail must free the factory via tryCloseIfDropped --
            // assertMemoryLeak fails if it leaks. Because all three gate clauses agree here, this test
            // cannot isolate the isDropped clause on its own (removing it alone still passes, masked by
            // isClosed/isInvalid); {@link #testDroppedViewFinalizeSkipsWakeWhenCloseRaces()} pins that
            // clause in isolation with a synthetic state modeling the race where tryCloseIfDropped loses
            // the latch and isClosed() stays false.
            final CountingStateStore countingStore = new CountingStateStore(engine.getMatViewStateStore(), true, true, 0, 0);
            final AtomicBoolean hasFired = new AtomicBoolean();
            try (MatViewRefreshJob job = new MatViewRefreshJob(engine, 1, countingStore)) {
                job.setOnHoldingLockForTesting(() -> {
                    if (hasFired.compareAndSet(false, true)) {
                        state.markAsPendingInvalidation("update operation");
                        try {
                            execute("drop materialized view price_1h");
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                    }
                });

                execute("insert into base_price (sym, price, ts) values('gbpusd', 1.500, '2024-09-10T14:00')");
                drainWalQueue();
                drainMatViewQueue(job);
                drainWalQueue();
            }

            Assert.assertTrue("the seam must have fired during a refresh", hasFired.get());
            Assert.assertTrue("the drop must reach the state while the refresh holds the latch", state.isDropped());
            Assert.assertTrue("finalize must leave the marker of a dropped view untouched", state.isPendingInvalidation());
            Assert.assertEquals("update operation", state.getPendingInvalidationReason());
            Assert.assertEquals(
                    "finalize must not wake the marker for a dropped view (the isDropped gate)",
                    0, countingStore.invalidateEnqueues.get()
            );

            // The view is gone; the stranded marker died with the state and nothing re-enqueued for it.
            assertQuery("select count() from materialized_views")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            count
                            0
                            """);
        });
    }

    @Test
    public void testEnqueueOomAfterUnlockIsRedrivenByNextJobTick() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            final AtomicBoolean hasFailedEnqueue = new AtomicBoolean();
            final MatViewStateStore failOnceStore = new FailOnceStateStore(
                    engine.getMatViewStateStore(), FailOnceStateStore.FAIL_INVALIDATE, "test queue growth failure"
            );

            Assert.assertTrue(state.tryLock());
            try {
                state.markAsPendingInvalidation("update operation");
                try {
                    MatViewRefreshJob.finalizeAndUnlock(engine, failOnceStore, viewToken, state, false);
                    Assert.fail("expected the fail-once queue wrapper to throw");
                } catch (OutOfMemoryError expected) {
                    Assert.assertEquals("test queue growth failure", expected.getMessage());
                    hasFailedEnqueue.set(true);
                }
                Assert.assertFalse("the holder must release the view latch before publication", state.isLocked());
            } finally {
                if (state.isLocked()) {
                    state.unlock();
                }
            }

            Assert.assertTrue("the failed publication must retain the reason marker", state.isPendingInvalidation());
            Assert.assertFalse("queue failure must not mint an invalid state", state.isInvalid());

            // No task reached the queue. A normal empty refresh-job tick must discover the failed
            // publication and retry it; waiting for an unrelated holder/resume would leave this valid
            // stale view pending indefinitely.
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                drainMatViewQueue(job);
            }
            drainWalQueue();

            Assert.assertTrue("the test must exercise the injected queue failure", hasFailedEnqueue.get());
            Assert.assertFalse("the retry must consume the retained marker", state.isPendingInvalidation());
            Assert.assertTrue("the retry must durably invalidate the view", state.isInvalid());
        });
    }

    @Test
    public void testEnqueueOomWhileRedrivingRestoresSignal() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            final TableToken viewToken = fixture.viewToken();
            final MatViewStateStoreImpl stateStore = resolveStateStoreImpl();
            final MatViewState state = fixture.state();

            final AtomicBoolean hasFailedEnqueue = new AtomicBoolean();
            final MatViewStateStore failOnceStore = new FailOnceStateStore(
                    stateStore, FailOnceStateStore.FAIL_INVALIDATE, "test initial queue growth failure"
            );

            Assert.assertTrue(state.tryLock());
            try {
                state.markAsPendingInvalidation("update operation");
                try {
                    MatViewRefreshJob.finalizeAndUnlock(engine, failOnceStore, viewToken, state, false);
                    Assert.fail("expected the fail-once queue wrapper to throw");
                } catch (OutOfMemoryError expected) {
                    Assert.assertEquals("test initial queue growth failure", expected.getMessage());
                    hasFailedEnqueue.set(true);
                }
            } finally {
                if (state.isLocked()) {
                    state.unlock();
                }
            }

            final AtomicBoolean hasFailedScan = new AtomicBoolean();
            stateStore.setOnPendingTaskReenqueueScanForTesting(() -> {
                if (hasFailedScan.compareAndSet(false, true)) {
                    throw new OutOfMemoryError("test retry scan allocation failure");
                }
            });
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                try {
                    drainMatViewQueue(job);
                    Assert.fail("expected the fail-once retry scan seam to throw");
                } catch (OutOfMemoryError expected) {
                    Assert.assertEquals("test retry scan allocation failure", expected.getMessage());
                }
                Assert.assertTrue("the retry scan must fail before claiming the pending state", state.isPendingInvalidation());

                // The next ordinary tick must retry the scan. If the first scan cleared the sole
                // store-wide signal, this tick sees no queue work and leaves the marker stranded.
                drainMatViewQueue(job);
            }
            drainWalQueue();

            Assert.assertTrue("the test must exercise the initial queue failure", hasFailedEnqueue.get());
            Assert.assertTrue("the test must exercise the retry scan failure", hasFailedScan.get());
            Assert.assertFalse("the restored signal must redrive and consume the marker", state.isPendingInvalidation());
            Assert.assertTrue("the redriven task must durably invalidate the view", state.isInvalid());
        });
    }

    @Test
    public void testFailedRefreshLeavesDeferredInvalidationUntouched() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            final MatViewState state = fixture.state();

            // Pins the post-release handoff's isInvalid early-return: a deferral lands mid-hold AND the
            // holding refresh itself fails. The seam drops a base column the view SQL needs, so
            // insertAsSelect's recompile fails and refreshFailState marks the view invalid with the compile
            // error. The marker lands after that failure and before the release: a refresh that finds the
            // marker once it has fixed its base reader ends without writing, and would not fail. finalize
            // then sees the view already invalid and must return early: the counting store must observe zero
            // invalidation wakes, proving no re-enqueued INVALIDATE overwrote the fail reason, and the marker
            // must survive untouched.
            final CountingStateStore countingStore = new CountingStateStore(engine.getMatViewStateStore(), true, true, 0, 0);
            final AtomicBoolean hasFired = new AtomicBoolean();
            final AtomicBoolean hasMarked = new AtomicBoolean();
            final AtomicBoolean isInvalidAtMark = new AtomicBoolean();
            try (MatViewRefreshJob job = new MatViewRefreshJob(engine, 1, countingStore)) {
                job.setOnHoldingLockForTesting(() -> {
                    if (hasFired.compareAndSet(false, true)) {
                        try {
                            execute("alter table base_price drop column price");
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                        drainWalQueue();
                        // fires at the release of this refresh's hold, after the refresh failed
                        state.setOnBeforeUnlockForTesting(() -> {
                            isInvalidAtMark.set(state.isInvalid());
                            state.markAsPendingInvalidation("update operation");
                            hasMarked.set(true);
                        });
                    }
                });

                execute("insert into base_price (sym, price, ts) values('gbpusd', 1.500, '2024-09-10T14:00')");
                drainWalQueue();
                drainMatViewQueue(job);
                drainWalQueue();
            }

            Assert.assertTrue("the seam must have fired during a refresh", hasFired.get());
            Assert.assertTrue("the marker must land before the release", hasMarked.get());
            Assert.assertTrue("the marker must land after the refresh failed", isInvalidAtMark.get());
            Assert.assertTrue("the failed refresh must mark the view invalid", state.isInvalid());
            Assert.assertTrue("finalize must not clear the marker on an already-invalid view", state.isPendingInvalidation());
            Assert.assertEquals("update operation", state.getPendingInvalidationReason());
            Assert.assertEquals(
                    "finalize must not wake the marker while the view is invalid (the isInvalid gate)",
                    0, countingStore.invalidateEnqueues.get()
            );

            // The view carries the refresh-failure reason; the deferred "update operation" never minted.
            assertQuery("select view_name, view_status from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_status
                            price_1h\tinvalid
                            """);
            assertQuery("select count() from materialized_views where invalidation_reason = 'update operation'")
                    .noRandomAccess()
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            count
                            0
                            """);
        });
    }

    @Test
    public void testFinalizeBothFacetsInvalidationWakeFailureArmsBothRetryFlags() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            final MatViewStateStore failingStore = new FailOnceStateStore(
                    engine.getMatViewStateStore(),
                    FailOnceStateStore.FAIL_INVALIDATE,
                    "test invalidation wake enqueue failure"
            );

            // A synthetic holder defers both facets, then finalizes through a store whose
            // INVALIDATE wake throws first. The throw propagates before the FULL wake is ever
            // attempted, so the catch must arm BOTH per-facet retry flags: without the second arm,
            // the owner's redelivery would ride on the invalidation retry finding the view still
            // valid -- a view invalidated through another route in between would strand the owner.
            Assert.assertTrue(state.tryLock());
            try {
                state.markAsPendingInvalidation("both facets witness");
                state.markAsPendingFullRefreshForTesting();
                try {
                    MatViewRefreshJob.finalizeAndUnlock(engine, failingStore, viewToken, state, false);
                    Assert.fail("the invalidation wake enqueue failure must propagate");
                } catch (OutOfMemoryError expected) {
                    TestUtils.assertContains(expected.getMessage(), "test invalidation wake enqueue failure");
                }
                Assert.assertFalse("finalize must unlock before attempting the wakes", state.isLocked());
            } finally {
                if (state.isLocked()) {
                    state.unlock();
                }
            }

            // Drive the retry scan directly on the impl and inspect what one scan redelivers:
            // both facets must come back together, pinning that the FULL flag was armed
            // independently of the invalidation retry.
            final MatViewStateStoreImpl impl = resolveStateStoreImpl();
            impl.reenqueueFailedPendingTasks();
            final ObjList<MatViewRefreshTask> drained = new ObjList<>();
            MatViewRefreshTask task = new MatViewRefreshTask();
            while (impl.tryDequeueRefreshTask(task)) {
                drained.add(task);
                task = new MatViewRefreshTask();
            }
            boolean hasInvalidateTask = false;
            boolean hasFullTaskWithOwner = false;
            for (int i = 0, n = drained.size(); i < n; i++) {
                final MatViewRefreshTask t = drained.getQuick(i);
                if (t.operation == MatViewRefreshTask.INVALIDATE) {
                    hasInvalidateTask = true;
                } else if (t.operation == MatViewRefreshTask.FULL_REFRESH && t.fullRefreshOwner != null) {
                    hasFullTaskWithOwner = true;
                }
            }
            Assert.assertTrue("one scan must redeliver the armed invalidation facet", hasInvalidateTask);
            Assert.assertTrue("one scan must redeliver the armed FULL facet with its owner", hasFullTaskWithOwner);

            // Put the redelivered tasks back and let the drain recover end-to-end: the
            // invalidation mints invalid, the redelivered FULL performs invalid-view recovery.
            for (int i = 0, n = drained.size(); i < n; i++) {
                impl.reenqueueRefreshTask(drained.getQuick(i));
            }
            drainMatViewQueue(engine);
            drainWalQueue();
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertFalse("recovery must consume both facets", state.isPendingInvalidation());
            Assert.assertFalse("recovery must end valid", state.isInvalid());
            assertPriceViewValid();
        });
    }

    @Test
    public void testFinalizePartialFullWakeFailureRedrives() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            final AtomicInteger invalidationWakeCount = new AtomicInteger();
            final MatViewStateStore splittingStore = new ForwardingMatViewStateStore(engine.getMatViewStateStore()) {
                @Override
                public void enqueueFullRefresh(TableToken matViewToken, Object fullRefreshOwner) {
                    throw new OutOfMemoryError("test full wake enqueue failure");
                }

                @Override
                public void enqueueInvalidate(
                        TableToken matViewToken,
                        String invalidationReason,
                        TableToken invalidationBaseTableToken,
                        long invalidationBaseTxn,
                        boolean isInvalidationForced
                ) {
                    invalidationWakeCount.incrementAndGet();
                    super.enqueueInvalidate(
                            matViewToken,
                            invalidationReason,
                            invalidationBaseTableToken,
                            invalidationBaseTxn,
                            isInvalidationForced
                    );
                }
            };

            // A synthetic holder defers both facets, then finalizes through the splitting store:
            // the invalidation wake is delivered, the FULL wake throws. The finalize must have
            // released the latch before either wake, and the FULL failure must arm the canonical
            // store's allocation-free retry bit rather than losing the owner.
            Assert.assertTrue(state.tryLock());
            try {
                state.markAsPendingInvalidation("split finalize witness");
                state.markAsPendingFullRefreshForTesting();
                try {
                    MatViewRefreshJob.finalizeAndUnlock(engine, splittingStore, viewToken, state, false);
                    Assert.fail("the FULL wake enqueue failure must propagate");
                } catch (OutOfMemoryError expected) {
                    TestUtils.assertContains(expected.getMessage(), "test full wake enqueue failure");
                }
                Assert.assertFalse("finalize must unlock before attempting the wakes", state.isLocked());
            } finally {
                if (state.isLocked()) {
                    state.unlock();
                }
            }
            Assert.assertEquals("the invalidation wake must be delivered despite the FULL failure",
                    1, invalidationWakeCount.get());
            Assert.assertTrue(state.isPendingInvalidation());

            // Next ticks: the retry scan redelivers the FULL owner from the marker, the queued
            // invalidation mints invalid state, and the redelivered FULL performs invalid-view
            // recovery back to valid.
            drainMatViewQueue(engine);
            drainWalQueue();
            drainMatViewQueue(engine);
            drainWalQueue();

            Assert.assertFalse("recovery must consume both facets", state.isPendingInvalidation());
            Assert.assertFalse("recovery must end valid", state.isInvalid());
            assertPriceViewValid();
        });
    }

    @Test
    public void testFullRefreshConsumesInvalidationCoveredByFixedSnapshot() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createSumAmountViewFixture();

            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            Assert.assertTrue(state.tryLock());
            try {
                try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                    // Apply commit T and consume its apply-time invalidation while this synthetic holder owns the
                    // view latch. invalidateView publishes the reason marker, loses the latch, and consumes
                    // the original task without enqueueing a duplicate.
                    execute("INSERT INTO base_price (sym, amount, ts) VALUES ('gbpusd', 11, '2024-09-10T12:03')");
                    drainWalQueue();
                    enqueueBaseInvalidation(viewToken);
                    drainMatViewQueue(job);
                    Assert.assertTrue("the base invalidation must defer behind the holder", state.isPendingInvalidation());

                    // Put FULL ahead of the holder's handoff. Its fixed reader includes commit T, so the
                    // successful rebuild covers the deferred invalidation. The already-queued handoff task
                    // that follows FULL must also recognize that coverage instead of invalidating the view.
                    engine.getMatViewStateStore().enqueueFullRefresh(viewToken);
                    MatViewRefreshJob.finalizeAndUnlock(
                            engine,
                            engine.getMatViewStateStore(),
                            viewToken,
                            state,
                            false
                    );
                    drainMatViewQueue(job);
                }
            } finally {
                if (state.isLocked()) {
                    state.unlock();
                }
            }
            drainWalQueue();

            Assert.assertFalse("FULL must consume the invalidation covered by its fixed snapshot", state.isPendingInvalidation());
            assertQuery("select view_name, base_table_name, view_status, invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status\tinvalidation_reason
                            price_1h\tbase_price\tvalid\t
                            """);
            assertQuery("SELECT sym, amount FROM price_1h ORDER BY sym")
                    .expectSize()
                    .returns("""
                            sym\tamount
                            gbpusd\t14
                            jpyusd\t3
                            """);
        });
    }

    @Test
    public void testFullRefreshConsumesInvalidationCoveredByFixedSnapshotBeforePublisherLocks() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createSumAmountViewFixture();

            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            // Hold the invalidation of commit T outside the queue. FULL will fix a snapshot that includes T,
            // then its holding-latch seam delivers the invalidation through a second refresh job.
            execute("INSERT INTO base_price (sym, amount, ts) VALUES ('gbpusd', 11, '2024-09-10T12:03')");
            drainWalAndMatViewQueues();
            enqueueBaseInvalidation(viewToken);
            final MatViewRefreshTask delayedInvalidation = new MatViewRefreshTask();
            Assert.assertTrue(
                    "the base invalidation must enqueue an invalidation task",
                    engine.getMatViewStateStore().tryDequeueRefreshTask(delayedInvalidation)
            );
            Assert.assertEquals(MatViewRefreshTask.INVALIDATE, delayedInvalidation.operation);

            final CountDownLatch hasPublishedInvalidation = new CountDownLatch(1);
            final CountDownLatch resumeInvalidationPublisher = new CountDownLatch(1);
            final AtomicBoolean hasStartedInvalidationPublisher = new AtomicBoolean();
            final AtomicReference<Throwable> invalidationFailure = new AtomicReference<>();
            try (
                    MatViewRefreshJob fullJob = createMatViewRefreshJob(engine);
                    MatViewRefreshJob invalidationJob = createMatViewRefreshJob(engine)
            ) {
                invalidationJob.setOnInvalidationPublishedForTesting(() -> {
                    hasPublishedInvalidation.countDown();
                    try {
                        if (!resumeInvalidationPublisher.await(30, TimeUnit.SECONDS)) {
                            throw new AssertionError("timed out waiting to resume the invalidation publisher");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(e);
                    }
                });
                final Thread invalidationPublisher = new Thread(() -> {
                    try {
                        drainMatViewQueue(invalidationJob);
                    } catch (Throwable th) {
                        invalidationFailure.set(th);
                    }
                }, "covered-invalidation-publisher");
                final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
                fullJob.setOnHoldingLockForTesting(() -> {
                    if (hasStartedInvalidationPublisher.compareAndSet(false, true)) {
                        engine.getMatViewStateStore().reenqueueRefreshTask(delayedInvalidation);
                        invalidationPublisher.start();
                        try {
                            if (!hasPublishedInvalidation.await(30, TimeUnit.SECONDS)) {
                                seamFailure.set(new AssertionError("the invalidation must publish before FULL completes"));
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            seamFailure.set(e);
                        }
                    }
                });

                engine.getMatViewStateStore().enqueueFullRefresh(viewToken);
                try {
                    drainMatViewQueue(fullJob);
                } finally {
                    resumeInvalidationPublisher.countDown();
                    if (hasStartedInvalidationPublisher.get()) {
                        invalidationPublisher.join(30_000);
                    }
                }

                if (seamFailure.get() != null) {
                    throw new AssertionError("in-seam failure", seamFailure.get());
                }

                Assert.assertTrue("the invalidation publisher must run during FULL", hasStartedInvalidationPublisher.get());
                Assert.assertFalse("the invalidation publisher did not terminate", invalidationPublisher.isAlive());
                try {
                    Assert.assertNull("the covered invalidation publisher failed", invalidationFailure.get());
                    Assert.assertFalse("the covered invalidation publisher leaked the view latch", state.isLocked());
                } finally {
                    if (state.isLocked()) {
                        state.unlock();
                    }
                }
            }
            drainWalQueue();

            Assert.assertFalse("FULL must consume the covered invalidation", state.isPendingInvalidation());
            assertQuery("select view_name, base_table_name, view_status, invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status\tinvalidation_reason
                            price_1h\tbase_price\tvalid\t
                            """);
            assertQuery("SELECT sym, amount FROM price_1h ORDER BY sym")
                    .expectSize()
                    .returns("""
                            sym\tamount
                            gbpusd\t14
                            jpyusd\t3
                            """);
        });
    }

    @Test
    public void testFullRefreshConsumesInvalidationCoveredByFixedSnapshotWhenRecoveringInvalidView() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createSumAmountViewFixture();

            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            engine.getMatViewStateStore().enqueueInvalidate(viewToken, "test invalidation");
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertTrue("precondition: FULL must start from an invalid view", state.isInvalid());

            // Hold the invalidation of commit T outside the queue, then place it behind FULL. This pins
            // the delayed-delivery case: no reason marker exists during the pump, so invalidateView must
            // consult the last successful FULL coverage after recovery has already completed.
            execute("INSERT INTO base_price (sym, amount, ts) VALUES ('gbpusd', 11, '2024-09-10T12:03')");
            drainWalAndMatViewQueues();
            enqueueBaseInvalidation(viewToken);
            final MatViewRefreshTask delayedInvalidation = new MatViewRefreshTask();
            Assert.assertTrue(
                    "the base invalidation must enqueue an invalidation task",
                    engine.getMatViewStateStore().tryDequeueRefreshTask(delayedInvalidation)
            );
            Assert.assertEquals(MatViewRefreshTask.INVALIDATE, delayedInvalidation.operation);

            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                engine.getMatViewStateStore().enqueueFullRefresh(viewToken);
                engine.getMatViewStateStore().reenqueueRefreshTask(delayedInvalidation);
                drainMatViewQueue(job);
            }
            drainWalQueue();

            Assert.assertFalse("covered delayed invalidation must not remain pending", state.isPendingInvalidation());
            assertQuery("select view_name, base_table_name, view_status, invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status\tinvalidation_reason
                            price_1h\tbase_price\tvalid\t
                            """);
            assertQuery("SELECT sym, amount FROM price_1h ORDER BY sym")
                    .expectSize()
                    .returns("""
                            sym\tamount
                            gbpusd\t14
                            jpyusd\t3
                            """);
        });
    }

    @Test
    public void testFullRefreshConsumesProvenanceFreeMarkerCoveredByItsSnapshot() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            final MatViewState state = fixture.state();

            // Build the zombie: a provenance-free reason marker retained on an invalid view. The seam breaks
            // the view SQL so the holding refresh fails into invalid state, and the marker lands mid-hold
            // after that failure (as a losing apply-time INVALIDATE would), before the release: a refresh
            // that finds the marker once it has fixed its base reader ends without writing, and would not
            // fail. finalize's isInvalid gate skips the wake without clearing the facet, and invalidateView's
            // entry gate never consumes a marker on an invalid view -- only a successful REFRESH FULL can now
            // consume it.
            final AtomicBoolean hasFired = new AtomicBoolean();
            final AtomicBoolean hasMarked = new AtomicBoolean();
            final AtomicBoolean isInvalidAtMark = new AtomicBoolean();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnHoldingLockForTesting(() -> {
                    if (hasFired.compareAndSet(false, true)) {
                        try {
                            execute("alter table base_price drop column price");
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                        drainWalQueue();
                        // fires at the release of this refresh's hold, after the refresh failed
                        state.setOnBeforeUnlockForTesting(() -> {
                            isInvalidAtMark.set(state.isInvalid());
                            state.markAsPendingInvalidation("update operation");
                            hasMarked.set(true);
                        });
                    }
                });
                execute("insert into base_price (sym, price, ts) values('gbpusd', 1.500, '2024-09-10T14:00')");
                drainWalQueue();
                drainMatViewQueue(job);
                drainWalQueue();
            }
            Assert.assertTrue("the seam must have fired during a refresh", hasFired.get());
            Assert.assertTrue("the marker must land before the release", hasMarked.get());
            Assert.assertTrue("the marker must land after the refresh failed", isInvalidAtMark.get());
            Assert.assertTrue("the zombie setup needs an invalid view", state.isInvalid());
            Assert.assertTrue("the zombie setup needs a retained reason marker", state.isPendingInvalidation());

            // Repair the base so a FULL rebuild can succeed, then run the documented recovery.
            execute("alter table base_price add column price double");
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW price_1h FULL;");
            drainMatViewQueue(engine);
            drainWalQueue();
            // Without the fix, the FULL's finalize enqueued a stale INVALIDATE (the coverage check
            // bails on the marker's missing provenance); this drain would flip the freshly repaired
            // view back to invalid.
            drainMatViewQueue(engine);
            drainWalQueue();

            Assert.assertFalse(
                    "a successful FULL rebuild must consume the provenance-free marker its snapshot covers",
                    state.isPendingInvalidation()
            );
            Assert.assertFalse("the repaired view must stay valid", state.isInvalid());
            assertPriceViewValid();
        });
    }

    @Test
    public void testFullRefreshGenericFailureClearsOwnerAndFailsState() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();
            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            // A generic (non-suspend, non-auth, non-rename) writer-acquire failure is terminal for
            // this attempt: refreshFailState marks the view invalid and the finally must clear the
            // owner -- a stranded owner sentinel would wake into the same failure forever.
            walGenericFailureToken.set(viewToken);
            engine.getMatViewStateStore().enqueueFullRefresh(viewToken);
            drainMatViewQueue(engine);
            drainWalQueue();

            Assert.assertFalse("the terminal failure must clear the owner sentinel", state.hasPendingFullRefreshOwnerForTesting());
            Assert.assertTrue("the terminal failure must fail the view state", state.isInvalid());
        });
    }

    @Test
    public void testFullRefreshHoldingLockFinalizesDeferredInvalidation() throws Exception {
        assertHolderFinalizesDeferredInvalidation(
                "truncate operation",
                token -> engine.getMatViewStateStore().enqueueFullRefresh(token)
        );
    }

    @Test
    public void testFullRefreshKeepsInvalidationNewerThanFixedSnapshot() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            // FULL has already fixed reader snapshot S when this seam applies commit S+1. A second worker
            // delivers the apply-time invalidation of S+1 against FULL's held latch. resetInvalidState must not
            // consume the newer owner: after FULL commits only S, the handoff must mint the view invalid.
            final AtomicBoolean hasFired = new AtomicBoolean();
            try (
                    MatViewRefreshJob fullJob = createMatViewRefreshJob(engine);
                    MatViewRefreshJob invalidationJob = createMatViewRefreshJob(engine)
            ) {
                fullJob.setOnBaseReaderSnapshotForTesting(() -> {
                    if (hasFired.compareAndSet(false, true)) {
                        try {
                            execute("INSERT INTO base_price (sym, price, ts) VALUES ('gbpusd', 9.9, '2024-09-10T13:00')");
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                        drainWalQueue();
                        enqueueBaseInvalidation(viewToken);
                        drainMatViewQueue(invalidationJob);
                    }
                });

                engine.getMatViewStateStore().enqueueFullRefresh(viewToken);
                drainMatViewQueue(fullJob);
                drainWalQueue();
            }

            Assert.assertTrue("the base commit must land after FULL fixes its reader", hasFired.get());
            Assert.assertFalse("the newer invalidation must reach a durable terminal state", state.isPendingInvalidation());
            assertQuery("select view_name, base_table_name, view_status, invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status\tinvalidation_reason
                            price_1h\tbase_price\tinvalid\tbase invalidation
                            """);
        });
    }

    @Test
    public void testFullRefreshKeepsInvalidationNewerThanFixedSnapshotWhenRecoveringInvalidView() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            // FULL starts as recovery from a durable invalid state. Once it fixes reader snapshot S, the
            // invalidation of commit S+1 must still publish ownership even though the old invalid flag remains
            // set until FULL's reset. Otherwise FULL can turn the view valid at S while silently dropping S+1.
            engine.getMatViewStateStore().enqueueInvalidate(viewToken, "test invalidation");
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertTrue("precondition: FULL must start from an invalid view", state.isInvalid());

            final AtomicBoolean hasFired = new AtomicBoolean();
            try (
                    MatViewRefreshJob fullJob = createMatViewRefreshJob(engine);
                    MatViewRefreshJob invalidationJob = createMatViewRefreshJob(engine)
            ) {
                fullJob.setOnBaseReaderSnapshotForTesting(() -> {
                    if (hasFired.compareAndSet(false, true)) {
                        try {
                            execute("INSERT INTO base_price (sym, price, ts) VALUES ('gbpusd', 9.9, '2024-09-10T13:00')");
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                        drainWalQueue();
                        enqueueBaseInvalidation(viewToken);
                        drainMatViewQueue(invalidationJob);
                    }
                });

                engine.getMatViewStateStore().enqueueFullRefresh(viewToken);
                drainMatViewQueue(fullJob);
                drainWalQueue();
            }

            Assert.assertTrue("the base commit must land during invalid-view recovery", hasFired.get());
            Assert.assertFalse("the newer invalidation must reach a durable terminal state", state.isPendingInvalidation());
            assertQuery("select view_name, base_table_name, view_status, invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status\tinvalidation_reason
                            price_1h\tbase_price\tinvalid\tbase invalidation
                            """);
        });
    }

    @Test
    public void testFullRefreshLosingLockArmsSentinelAndRecovers() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();
            final AtomicBoolean isLatchRescued = new AtomicBoolean();

            // Drive fullRefresh's losing branch deterministically. The task publishes the sentinel before
            // tryLock, loses to this holder, and returns without publishing N retries.
            Assert.assertTrue(state.tryLock());
            try {
                try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                    final AtomicInteger dequeueCount = new AtomicInteger();
                    job.setOnRefreshTaskDequeuedForTesting(() -> Assert.assertEquals(
                            "the losing full refresh must not self-republish while the latch remains held",
                            1,
                            dequeueCount.incrementAndGet()
                    ));
                    try {
                        engine.getMatViewStateStore().enqueueFullRefresh(viewToken);
                        drainMatViewQueue(job);

                        Assert.assertTrue("the losing full refresh must retain its reschedule sentinel", state.isPendingInvalidation());
                        Assert.assertNull(state.getPendingInvalidationReason());
                        Assert.assertFalse(state.isInvalid());

                        job.setOnRefreshTaskDequeuedForTesting(null);
                        MatViewRefreshJob.finalizeAndUnlock(engine, engine.getMatViewStateStore(), viewToken, state, false);
                        drainMatViewQueue(job);
                    } finally {
                        if (state.isLocked()) {
                            isLatchRescued.set(true);
                            state.clearPendingInvalidationForTesting();
                            state.unlock();
                        }
                    }
                }
            } finally {
                if (state.isLocked()) {
                    state.unlock();
                }
            }
            drainWalAndMatViewQueues();

            // The republished full refresh won the freed latch, cleared the sentinel and rebuilt the view.
            Assert.assertFalse("the latch must not have needed a test-side rescue", isLatchRescued.get());
            Assert.assertFalse("the re-queued full refresh must clear its reschedule sentinel", state.isPendingInvalidation());
            Assert.assertNull(state.getPendingInvalidationReason());
            assertPriceViewValid();
        });
    }

    @Test
    public void testFullRefreshLosingLockBehindInvalidationHolderRecovers() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            // The outer INVALIDATE owns the latch. Its seam delivers a FULL task through a second worker;
            // the FULL publishes its independent intent, loses the latch and returns. The INVALIDATE then
            // mints a durable invalid state while preserving that FULL intent. Its post-release handoff must
            // still wake FULL even though the view is now invalid.
            final AtomicBoolean hasEnteredInvalidationHolder = new AtomicBoolean();
            final AtomicBoolean hasLostFullRefresh = new AtomicBoolean();
            try (
                    MatViewRefreshJob fullJob = createMatViewRefreshJob(engine);
                    MatViewRefreshJob invalidationJob = createMatViewRefreshJob(engine)
            ) {
                final AtomicInteger fullDequeueCount = new AtomicInteger();
                fullJob.setOnRefreshTaskDequeuedForTesting(() -> Assert.assertEquals(
                        "the losing full refresh must not self-republish while invalidateView holds the latch",
                        1,
                        fullDequeueCount.incrementAndGet()
                ));
                invalidationJob.setOnHoldingLockForTesting(() -> {
                    if (hasEnteredInvalidationHolder.compareAndSet(false, true)) {
                        engine.getMatViewStateStore().enqueueFullRefresh(viewToken);
                        drainMatViewQueue(fullJob);
                        hasLostFullRefresh.set(true);
                    }
                });

                engine.getMatViewStateStore().enqueueInvalidate(viewToken, "update operation");
                drainMatViewQueue(invalidationJob);
                // The woken FULL waits until the view's WAL applies the invalidation, and the WAL apply redelivers it.
                drainWalQueue();
                drainMatViewQueue(invalidationJob);
                drainWalQueue();
            }

            Assert.assertTrue("the full refresh must lose the latch inside invalidateView", hasLostFullRefresh.get());
            Assert.assertFalse("the re-delivered full refresh must consume its marker", state.isPendingInvalidation());
            assertQuery("select view_name, base_table_name, view_status, invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status\tinvalidation_reason
                            price_1h\tbase_price\tvalid\t
                            """);
        });
    }

    @Test
    public void testFullRefreshLosingLockCannotDemoteReasonDeferral() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();
            final AtomicBoolean isLatchRescued = new AtomicBoolean();

            // A losing full refresh and a reason-bearing invalidation must retain independent ownership in
            // one atomic marker. Neither publication may demote or erase the other.
            Assert.assertTrue(state.tryLock());
            try {
                try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                    final AtomicInteger dequeueCount = new AtomicInteger();
                    job.setOnRefreshTaskDequeuedForTesting(() -> Assert.assertTrue(
                            "a losing full refresh must not self-republish while the latch remains held",
                            dequeueCount.incrementAndGet() <= 2
                    ));
                    try {
                        engine.getMatViewStateStore().enqueueFullRefresh(viewToken);
                        drainMatViewQueue(job);
                        Assert.assertTrue(state.isPendingInvalidation());
                        Assert.assertNull(state.getPendingInvalidationReason());

                        state.markAsPendingInvalidation("update operation");
                        engine.getMatViewStateStore().enqueueFullRefresh(viewToken);
                        drainMatViewQueue(job);
                        Assert.assertEquals("the losing full refresh demoted a reason-bearing deferral",
                                "update operation", state.getPendingInvalidationReason());

                        job.setOnRefreshTaskDequeuedForTesting(null);
                        MatViewRefreshJob.finalizeAndUnlock(engine, engine.getMatViewStateStore(), viewToken, state, false);
                        drainMatViewQueue(job);
                    } finally {
                        if (state.isLocked()) {
                            isLatchRescued.set(true);
                            state.clearPendingInvalidationForTesting();
                            state.unlock();
                        }
                    }
                }
            } finally {
                if (state.isLocked()) {
                    state.unlock();
                }
            }
            // The retained FULL waits until the view's WAL applies the invalidation, and the WAL apply redelivers it.
            drainWalAndMatViewQueues();

            // The handoff delivers both operations. INVALIDATE mints first, then the retained FULL refresh
            // rebuilds the view and consumes only its own ownership flag.
            Assert.assertFalse("the latch must not have needed a test-side rescue", isLatchRescued.get());
            Assert.assertFalse(state.isPendingInvalidation());
            assertPriceViewValid();
        });
    }

    @Test
    public void testFullRefreshLosingLockClearsPendingFullWhenBlocked() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            Assert.assertTrue(state.tryLock());
            try {
                try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                    engine.getMatViewStateStore().enqueueFullRefresh(viewToken);
                    drainMatViewQueue(job);
                    Assert.assertTrue("the losing full refresh must publish ownership", state.isPendingInvalidation());

                    setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_BLOCK_LIST, "price_1h");
                    MatViewRefreshJob.finalizeAndUnlock(engine, engine.getMatViewStateStore(), viewToken, state, false);
                    drainMatViewQueue(job);
                }
            } finally {
                if (state.isLocked()) {
                    state.unlock();
                }
            }

            Assert.assertFalse("the blocked retry must consume its full-refresh ownership", state.isPendingInvalidation());
            setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_BLOCK_LIST, "");
            execute("INSERT INTO base_price (sym, price, ts) VALUES ('eurusd', 1.1, '2024-09-10T13:01')");
            drainWalAndMatViewQueues();
            Assert.assertFalse("ordinary refresh must resume after unblocking", state.isPendingInvalidation());
        });
    }

    @Test
    public void testFullRefreshLosingLockRedeliversAfterResume() throws Exception {
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            Assert.assertTrue(state.tryLock());
            try {
                try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                    engine.getMatViewStateStore().enqueueFullRefresh(viewToken);
                    drainMatViewQueue(job);
                    execute("ALTER MATERIALIZED VIEW price_1h SUSPEND WAL");
                    MatViewRefreshJob.finalizeAndUnlock(engine, engine.getMatViewStateStore(), viewToken, state, false);
                    drainMatViewQueue(job);
                    Assert.assertTrue("suspension must retain the losing full-refresh owner", state.isPendingInvalidation());

                    execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
                    drainMatViewQueue(job);
                }
            } finally {
                if (state.isLocked()) {
                    state.unlock();
                }
            }
            drainWalQueue();

            Assert.assertFalse("resume must re-drive and consume the full-refresh owner", state.isPendingInvalidation());
            Assert.assertFalse("the resumed full refresh must leave the view valid", state.isInvalid());
        });
    }

    @Test
    public void testFullRefreshOwnerClearFailureStillUnlocks() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            // A successful full refresh clears its owner facet in the finally. When a reason shares
            // the marker (published mid-hold, unknown provenance -- survives the coverage check), the
            // clear allocates a replacement marker and can throw under memory pressure. The unlock
            // must still run: a skipped finalize leaves the view latch held forever, wedging every
            // later refresh, close, and drop of this view.
            walRefusalToken.set(null);
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                final AtomicBoolean hasPublished = new AtomicBoolean();
                job.setOnHoldingLockForTesting(() -> {
                    if (hasPublished.compareAndSet(false, true)) {
                        state.markAsPendingInvalidation("mid-hold publication");
                    }
                });
                state.setOnClearPendingFullRefreshForTesting(() -> {
                    throw new OutOfMemoryError("test marker replacement allocation failure");
                });
                engine.getMatViewStateStore().enqueueFullRefresh(viewToken);
                try {
                    drainMatViewQueue(job);
                    Assert.fail("the owner clear failure must propagate");
                } catch (OutOfMemoryError expected) {
                    TestUtils.assertContains(expected.getMessage(), "test marker replacement allocation failure");
                }

                Assert.assertFalse("the finally must release the latch even when the owner clear throws",
                        state.isLocked());
                Assert.assertTrue("the marker must survive the failed clear", state.isPendingInvalidation());
                Assert.assertEquals("mid-hold publication", state.getPendingInvalidationReason());

                // The nested finally's handoff already woke the surviving facets; the next drain
                // mints the invalidation and the redelivered FULL performs invalid-view recovery.
                drainMatViewQueue(job);
                drainWalQueue();
                drainMatViewQueue(job);
            }
            drainWalQueue();

            Assert.assertFalse("recovery must consume the marker", state.isPendingInvalidation());
            Assert.assertFalse("recovery must end valid", state.isInvalid());
            assertPriceViewValid();
        });
    }

    @Test
    public void testFullRefreshOwnerWakeEnqueueOomRetainsOwner() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();
            final AtomicBoolean isLatchRescued = new AtomicBoolean();

            // The finalize owner wake is the sole handoff that redelivers a FULL request that lost the
            // latch (the auth-refusal deferral no longer re-enqueues). Queue growth inside that wake can
            // throw; finalizeAndUnlock0's catch must retain the owner and arm the allocation-free retry
            // signal so the next ordinary job tick redelivers it.
            final AtomicBoolean hasFailedEnqueue = new AtomicBoolean();
            final MatViewStateStore failOnceStore = new FailOnceStateStore(
                    engine.getMatViewStateStore(), FailOnceStateStore.FAIL_FULL_REFRESH, "test full retry queue growth failure"
            );

            Assert.assertTrue(state.tryLock());
            try {
                try (MatViewRefreshJob job = new MatViewRefreshJob(engine, 1, failOnceStore)) {
                    try {
                        engine.getMatViewStateStore().enqueueFullRefresh(viewToken);
                        drainMatViewQueue(job);
                        Assert.assertTrue("the losing full refresh must retain its owner", state.isPendingInvalidation());

                        try {
                            MatViewRefreshJob.finalizeAndUnlock(engine, failOnceStore, viewToken, state, false);
                            Assert.fail("expected the fail-once owner-wake queue wrapper to throw");
                        } catch (OutOfMemoryError expected) {
                            Assert.assertEquals("test full retry queue growth failure", expected.getMessage());
                            hasFailedEnqueue.set(true);
                        }

                        Assert.assertTrue("the test must exercise the injected queue failure", hasFailedEnqueue.get());
                        Assert.assertTrue("the failed owner wake must retain the full-refresh owner", state.isPendingInvalidation());
                        Assert.assertFalse("the holder must release the view latch after queue failure", state.isLocked());

                        // The wake's catch armed requestPendingFullRefreshReenqueue on the canonical store.
                        // The next ordinary job tick must rediscover the owner and complete the full refresh.
                        drainMatViewQueue(job);
                    } finally {
                        if (state.isLocked()) {
                            isLatchRescued.set(true);
                            state.clearPendingInvalidationForTesting();
                            state.unlock();
                        }
                    }
                }
            } finally {
                if (state.isLocked()) {
                    state.unlock();
                }
            }
            drainWalQueue();

            Assert.assertFalse("the latch must not have needed a test-side rescue", isLatchRescued.get());
            Assert.assertFalse("the successful retry must consume the retained full-refresh owner", state.isPendingInvalidation());
            Assert.assertFalse("the recovered full refresh must leave the view valid", state.isInvalid());
        });
    }

    @Test
    public void testFullRefreshSuspendedBetweenGateAndAcquireDefersAndRedelivers() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();
            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            // The suspension lands in the window between fullRefresh's isViewWriteSuspended gate
            // and its getWalWriter acquire (the engine is not actually suspended, so the top gate
            // passes). The outer catch must treat it as a deferral: retain the owner, no fail
            // state. The finalize wakes the retained owner once (the bounded one-extra-enqueue --
            // deliberately no self-suppression on this branch); the woken redelivery finds the
            // one-shot refusal consumed and rebuilds, consuming the owner.
            walSuspendedRefusalToken.set(viewToken);
            engineFullRefreshEnqueues.set(0);
            engine.getMatViewStateStore().enqueueFullRefresh(viewToken);
            drainMatViewQueue(engine);
            drainWalQueue();

            Assert.assertEquals(
                    "the deferral's finalize must wake the retained owner exactly once",
                    1,
                    engineFullRefreshEnqueues.get()
            );
            Assert.assertFalse("the redelivered FULL must consume the owner", state.hasPendingFullRefreshOwnerForTesting());
            assertPriceViewValid();
        });
    }

    @Test
    public void testFullRefreshTerminalFailureClearsPendingFull() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            execute("DROP TABLE base_price");
            drainWalAndMatViewQueues();

            try {
                try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                    // Stop the post-unlock handoff without consuming the marker. The read-only gate makes
                    // finalize return, so only terminal cleanup itself can satisfy the assertion below.
                    job.setOnFullRefreshTerminalFailureForTesting(() -> isReadOnly.set(true));
                    engine.getMatViewStateStore().enqueueFullRefresh(viewToken);
                    drainMatViewQueue(job);
                }
            } finally {
                isReadOnly.set(false);
            }

            Assert.assertTrue("missing base must leave the view invalid", state.isInvalid());
            Assert.assertFalse("terminal failure must consume its full-refresh ownership", state.isPendingInvalidation());
        });
    }

    @Test
    public void testFullRefreshTerminalFailurePreservesNewerFullRequest() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            execute("DROP TABLE base_price");
            drainWalAndMatViewQueues();

            final AtomicBoolean hasFired = new AtomicBoolean();
            try (
                    MatViewRefreshJob losingJob = createMatViewRefreshJob(engine);
                    MatViewRefreshJob terminalJob = createMatViewRefreshJob(engine)
            ) {
                terminalJob.setOnFullRefreshTerminalFailureForTesting(() -> {
                    if (hasFired.compareAndSet(false, true)) {
                        try {
                            createBasePriceTable();
                            execute("INSERT INTO base_price (sym, price, ts) VALUES " +
                                    "('eurusd', 1.1, '2024-09-10T13:01')");
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                        drainWalQueue();

                        // This newer request publishes a distinct owner and loses the latch to the
                        // terminal missing-base attempt. Cleanup of the older owner must not erase it.
                        engine.getMatViewStateStore().enqueueFullRefresh(viewToken);
                        drainMatViewQueue(losingJob);
                    }
                });
                engine.getMatViewStateStore().enqueueFullRefresh(viewToken);
                drainMatViewQueue(terminalJob);
            }
            drainWalQueue();

            Assert.assertTrue("the terminal-failure seam must publish a newer full request", hasFired.get());
            Assert.assertFalse("the newer full request must consume its own ownership", state.isPendingInvalidation());
            Assert.assertFalse("the newer full request must recover the view", state.isInvalid());
        });
    }

    @Test
    public void testIncrementalRefreshClaimsTheRequestsItCovers() throws Exception {
        // A refresh that holds the lock and passes its state check claims any pending request before it reads
        // the base table, because its refresh covers every such request. Its own release then has nothing to
        // wake. The holder here releases without its post-release read, which is the window in which another
        // refresh can take the lock before the holder's wake runs.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();
            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            Assert.assertTrue(state.tryLock());
            try {
                execute("INSERT INTO base_price (sym, price, ts) VALUES ('gbpusd', 1.5, '2024-09-10T13:01')");
                drainWalQueue();
                runRefreshThatLosesTheLock(state);
            } finally {
                state.unlock();
            }

            final AtomicInteger dequeuedTaskCount = new AtomicInteger();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnRefreshTaskDequeuedForTesting(dequeuedTaskCount::incrementAndGet);
                engine.getMatViewStateStore().enqueueIncrementalRefresh(viewToken);
                drainMatViewQueue(job);
            }
            Assert.assertEquals("the refresh must not wake another one for the request it covered", 1, dequeuedTaskCount.get());
            Assert.assertFalse("the refresh must claim the request", state.hasPendingIncrementalRefreshForTesting());
            drainWalQueue();
            assertQuery("price_1h order by sym, ts").expectSize().noLeakCheck().returns("""
                    sym\tprice\tts
                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                    gbpusd\t1.5\t2024-09-10T13:00:00.000000Z
                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testIncrementalRefreshOfBaseTableRechecksViewStateUnderLock() throws Exception {
        // A base commit's refresh reads each dependent view's state before it takes the view lock. A lock
        // holder can invalidate the view and release the lock in between, so the refresh reads the state
        // again once it holds the lock and leaves the invalid view alone. That second read keeps its
        // refreshSuccess from marking the view valid again over rows the invalidation declared stale.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();
            final MatViewState state = fixture.state();

            execute("INSERT INTO base_price (sym, price, ts) VALUES ('gbpusd', 1.5, '2024-09-10T13:01')");
            drainWalQueue();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnBeforeRefreshLockForTesting(() -> state.markAsInvalid("invalidated by the lock holder"));
                drainMatViewQueue(job);
            }
            Assert.assertTrue("the refresh must leave the invalidated view invalid", state.isInvalid());
        });
    }

    @Test
    public void testIncrementalRefreshOfBaseTableSkippedForCoveredInvalidationRunsAfterIt() throws Exception {
        // A base commit's refresh skips a view whose invalidation is pending, and the invalidation can leave the view
        // valid: here the view's last FULL refresh covers it, as a FULL that read the base after the column change
        // the bare-name guard published it for. The skipped refresh leaves its request on the view, and the release of
        // the INVALIDATE handler that consumes the invalidation wakes it, so the base row reaches the view without
        // another base commit.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createFullRefreshedAutoPriceViewFixture();
            final MatViewState state = fixture.state();

            execute("INSERT INTO base_price (sym, price, ts) VALUES ('gbpusd', 1.5, '2024-09-10T13:01')");
            drainWalQueue();
            publishCoveredInvalidation(fixture.viewToken(), state);
            final AtomicInteger dequeuedTaskCount = new AtomicInteger();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnRefreshTaskDequeuedForTesting(dequeuedTaskCount::incrementAndGet);
                drainMatViewQueue(job);
            }
            Assert.assertEquals("the base commit's refresh, the INVALIDATE and the woken refresh", 3, dequeuedTaskCount.get());
            assertRefreshedAfterSettledInvalidation(state, GBPUSD_13H_ROWS);
        });
    }

    @Test
    public void testIncrementalRefreshOfBaseTableSkippedForInvalidationLeavesManualViewAlone() throws Exception {
        // Only an immediate view refreshes on a base commit, so the base commit's pass leaves no request on a manual
        // view whose invalidation is pending: the woken refresh would refresh the view without a REFRESH statement.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createManualPriceViewAndDrainFixture();
            final MatViewState state = fixture.state();
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();

            execute("INSERT INTO base_price (sym, price, ts) VALUES ('gbpusd', 1.5, '2024-09-10T13:01')");
            drainWalQueue();
            publishCoveredInvalidation(fixture.viewToken(), state);
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                drainMatViewQueue(job);
            }
            assertRefreshedAfterSettledInvalidation(state, FIXTURE_ROWS);
        });
    }

    @Test
    public void testIncrementalRefreshOfViewRechecksViewStateUnderLock() throws Exception {
        // The same second read on the view-scoped path, which REFRESH ... INCREMENTAL, a timer or a lock
        // holder's wake enqueues: the refresh reads the view's state before it takes the lock and again
        // once it holds it, and leaves a view invalidated in between alone.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createManualPriceViewAndDrainFixture();
            final MatViewState state = fixture.state();

            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnBeforeRefreshLockForTesting(() -> state.markAsInvalid("invalidated by the lock holder"));
                engine.getMatViewStateStore().enqueueIncrementalRefresh(fixture.viewToken());
                drainMatViewQueue(job);
            }
            Assert.assertTrue("the refresh must leave the invalidated view invalid", state.isInvalid());
        });
    }

    @Test
    public void testIncrementalRefreshOfViewSkippedForDeclinedInvalidationRunsAfterIt() throws Exception {
        // REFRESH ... INCREMENTAL of a view that never completed a refresh meets a pending invalidation, which the
        // INVALIDATE handler then declines, as for the bare-name guard's invalidation of a view built later. The
        // handler's release wakes the request the skipped refresh left, and the refresh builds the view.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createManualPriceViewAndDrainFixture();
            final MatViewState state = fixture.state();

            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            publishDeclinedInvalidation(fixture.viewToken(), state);
            final AtomicInteger dequeuedTaskCount = new AtomicInteger();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnRefreshTaskDequeuedForTesting(dequeuedTaskCount::incrementAndGet);
                drainMatViewQueue(job);
            }
            Assert.assertEquals("the skipped refresh, the INVALIDATE and the woken refresh", 3, dequeuedTaskCount.get());
            Assert.assertEquals(1, state.getLastRefreshBaseTxn());
            assertRefreshedAfterSettledInvalidation(state, FIXTURE_ROWS);
        });
    }

    @Test
    public void testIncrementalRefreshRequestDuringTheHolderReleaseIsWoken() throws Exception {
        // The lock holder checks for requests only after it unlocks. A refresh that loses both of its lock
        // attempts while the holder is unlocking leaves its request on the view, and the holder's post-release
        // check wakes it.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();
            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            execute("INSERT INTO base_price (sym, price, ts) VALUES ('gbpusd', 1.5, '2024-09-10T13:01')");
            drainWalQueue();

            final AtomicBoolean hookRan = new AtomicBoolean();
            final AtomicInteger dequeuedAfterHook = new AtomicInteger();
            final AtomicReference<Throwable> loserFailure = new AtomicReference<>();
            state.setOnBeforeUnlockForTesting(() -> {
                hookRan.set(true);
                engine.getMatViewStateStore().enqueueIncrementalRefresh(viewToken);
                // The losing refresh runs on a thread of its own while this holder still has the lock.
                final Thread loser = new Thread(() -> {
                    try {
                        runRefreshThatLosesTheLock(state);
                    } catch (Throwable th) {
                        loserFailure.set(th);
                    }
                }, "losing-refresh");
                loser.start();
                try {
                    loser.join();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
            });
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnRefreshTaskDequeuedForTesting(() -> {
                    if (hookRan.get()) {
                        dequeuedAfterHook.incrementAndGet();
                    }
                });
                drainMatViewQueue(job);
            } finally {
                state.setOnBeforeUnlockForTesting(null);
            }

            final Throwable failure = loserFailure.get();
            if (failure != null) {
                throw new AssertionError("the losing refresh failed", failure);
            }
            Assert.assertTrue("the holder must release through the hook", hookRan.get());
            Assert.assertEquals("the release must wake the request left while it unlocked", 1, dequeuedAfterHook.get());
            Assert.assertFalse("the woken refresh must claim the request", state.hasPendingIncrementalRefreshForTesting());
        });
    }

    @Test
    public void testIncrementalRefreshRunsWhenTheHolderReleasesBeforeTheRequest() throws Exception {
        // A refresh that loses the lock publishes its request and then tries the lock once more. Here the holder
        // releases between the loser's first attempt and its request, so a holder's post-release check would find
        // nothing to wake. The second attempt takes the lock and the refresh runs.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();
            final MatViewState state = fixture.state();

            execute("INSERT INTO base_price (sym, price, ts) VALUES ('gbpusd', 1.5, '2024-09-10T13:01')");
            drainWalQueue();

            final AtomicBoolean released = new AtomicBoolean();
            Assert.assertTrue(state.tryLock());
            try {
                state.setOnPendingIncrementalRefreshRequestForTesting(() -> {
                    released.set(true);
                    state.unlock();
                });
                try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                    drainMatViewQueue(job);
                }
            } finally {
                state.setOnPendingIncrementalRefreshRequestForTesting(null);
                if (!released.get()) {
                    state.unlock();
                }
            }

            Assert.assertTrue("the refresh must lose its first lock attempt", released.get());
            Assert.assertFalse("the refresh must claim its own request", state.hasPendingIncrementalRefreshForTesting());
            Assert.assertFalse("the refresh must release the lock", state.isLocked());
            drainWalQueue();
            assertQuery("price_1h order by sym, ts").expectSize().noLeakCheck().returns("""
                    sym\tprice\tts
                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                    gbpusd\t1.5\t2024-09-10T13:00:00.000000Z
                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testIncrementalRefreshSkippedForInvalidationSettledBeforeItsRequestRunsAtOnce() throws Exception {
        // The invalidation is settled, and the settler's release has read no request, between the skipped refresh's
        // read of the marker and its request. The refresh reads the marker again after the request, finds it
        // settled and wakes the request itself: no INVALIDATE is left to do it.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createManualPriceViewAndDrainFixture();
            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();
            final MatViewStateStore store = engine.getMatViewStateStore();

            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            state.markAsPendingInvalidationForTesting("declined invalidation", null, Numbers.LONG_NULL, false);
            final AtomicBoolean isSettled = new AtomicBoolean();
            state.setOnPendingIncrementalRefreshRequestForTesting(() -> {
                Assert.assertTrue(state.tryLock());
                state.clearPendingInvalidationForTesting();
                MatViewRefreshJob.finalizeAndUnlock(engine, store, viewToken, state, false);
                isSettled.set(true);
            });
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                drainMatViewQueue(job);
            } finally {
                state.setOnPendingIncrementalRefreshRequestForTesting(null);
            }
            Assert.assertTrue("the skipped refresh must request its run", isSettled.get());
            Assert.assertEquals(1, state.getLastRefreshBaseTxn());
            assertRefreshedAfterSettledInvalidation(state, FIXTURE_ROWS);
        });
    }

    @Test
    public void testIncrementalRefreshSkippedForInvalidationThatInvalidatesRunsNothing() throws Exception {
        // An invalidation that marks the view invalid wakes the request of the refresh it skipped, and the woken
        // refresh finishes without refreshing, as for any refresh of an invalid view: it adds no rows and leaves no
        // request behind.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();
            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            execute("INSERT INTO base_price (sym, price, ts) VALUES ('gbpusd', 1.5, '2024-09-10T13:01')");
            drainWalQueue();
            final TableToken baseToken = engine.verifyTableName("base_price");
            // no FULL refresh covers the base txn of the insert, and the view has completed a refresh
            state.markAsPendingInvalidationForTesting("base invalidation", baseToken, 2, false);
            enqueueBaseInvalidation(viewToken);
            final long refreshSeqBefore = state.getRefreshSeq();
            final AtomicInteger dequeuedTaskCount = new AtomicInteger();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnRefreshTaskDequeuedForTesting(dequeuedTaskCount::incrementAndGet);
                drainMatViewQueue(job);
            }
            Assert.assertEquals("the base commit's refresh, the INVALIDATE and the woken refresh", 3, dequeuedTaskCount.get());
            Assert.assertTrue("the view must go invalid", state.isInvalid());
            Assert.assertFalse(state.hasPendingInvalidationReason());
            Assert.assertFalse("the woken refresh must claim the request", state.hasPendingIncrementalRefreshForTesting());
            Assert.assertEquals("the woken refresh finishes as a view-scoped task", refreshSeqBefore + 1, state.getRefreshSeq());
            drainWalQueue();
            assertQuery("price_1h order by sym, ts").expectSize().noLeakCheck().returns(FIXTURE_ROWS);
        });
    }

    @Test
    public void testIncrementalRefreshStoppedAtCompileForCoveredInvalidationRunsAfterIt() throws Exception {
        // The invalidation is published after the base commit's refresh fixed its base reader, as the bare-name guard
        // does before the base column change applies, and the refresh stops before it compiles the view's SQL: the
        // base's column change made the cached plan stale. The view's last FULL refresh covers the invalidation, and
        // the request the stopped refresh left brings the base row to the view.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createFullRefreshedAutoPriceViewFixture();
            final MatViewState state = fixture.state();

            execute("ALTER TABLE base_price ADD COLUMN extra INT");
            execute("INSERT INTO base_price (sym, price, ts) VALUES ('gbpusd', 1.5, '2024-09-10T13:01')");
            drainWalQueue();
            final AtomicBoolean isPublished = new AtomicBoolean();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnBeforeCompileForTesting(() -> {
                    if (isPublished.compareAndSet(false, true)) {
                        publishCoveredInvalidation(fixture.viewToken(), state);
                    }
                });
                drainMatViewQueue(job);
            }
            Assert.assertTrue("the refresh must reach the compile", isPublished.get());
            Assert.assertEquals("the insert's base txn, after the column change's", 3, state.getLastRefreshBaseTxn());
            assertRefreshedAfterSettledInvalidation(state, GBPUSD_13H_ROWS);
        });
    }

    @Test
    public void testIncrementalRefreshStoppedAtReaderForCoveredInvalidationRunsAfterIt() throws Exception {
        // The invalidation is published while the base commit's refresh holds the view lock, before it opens its base
        // reader, which then stops the refresh. The view's last FULL refresh covers the invalidation, and the request
        // the stopped refresh left brings the base row to the view.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createFullRefreshedAutoPriceViewFixture();
            final MatViewState state = fixture.state();

            execute("INSERT INTO base_price (sym, price, ts) VALUES ('gbpusd', 1.5, '2024-09-10T13:01')");
            drainWalQueue();
            final AtomicBoolean isPublished = new AtomicBoolean();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnHoldingLockForTesting(() -> {
                    if (isPublished.compareAndSet(false, true)) {
                        publishCoveredInvalidation(fixture.viewToken(), state);
                    }
                });
                drainMatViewQueue(job);
            }
            Assert.assertTrue("the refresh must take the lock", isPublished.get());
            assertRefreshedAfterSettledInvalidation(state, GBPUSD_13H_ROWS);
        });
    }

    @Test
    public void testIncrementalRefreshStoppedAtRecheckForCoveredInvalidationRunsAfterIt() throws Exception {
        // The invalidation is published between the base commit's refresh's first read of the view's state and the
        // lock, so the re-check under the lock stops the refresh. The view's last FULL refresh covers the
        // invalidation, and the request the stopped refresh left brings the base row to the view.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createFullRefreshedAutoPriceViewFixture();
            final MatViewState state = fixture.state();

            execute("INSERT INTO base_price (sym, price, ts) VALUES ('gbpusd', 1.5, '2024-09-10T13:01')");
            drainWalQueue();
            final AtomicBoolean isPublished = new AtomicBoolean();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnBeforeRefreshLockForTesting(() -> {
                    if (isPublished.compareAndSet(false, true)) {
                        publishCoveredInvalidation(fixture.viewToken(), state);
                    }
                });
                drainMatViewQueue(job);
            }
            Assert.assertTrue("the refresh must reach the lock", isPublished.get());
            assertRefreshedAfterSettledInvalidation(state, GBPUSD_13H_ROWS);
        });
    }

    @Test
    public void testIncrementalRefreshTaskSkippedBeforeTheLockIncrementsRefreshSeq() throws Exception {
        // MatViewTimerJob enqueues a view's next incremental refresh only once the view's refresh sequence has
        // moved past the value it saw when it enqueued the last one. A view-scoped task that one of the early
        // exits stops before the lock increments the sequence too: the refresh block list, writes denied on a
        // suspended view, and an invalid view.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();
            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_BLOCK_LIST, "price_1h");
            try {
                assertSkippedTaskIncrementsRefreshSeq(viewToken, state, "a task skipped for the refresh block list");
            } finally {
                setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_BLOCK_LIST, "");
            }

            setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
            execute("ALTER MATERIALIZED VIEW price_1h SUSPEND WAL");
            try {
                assertSkippedTaskIncrementsRefreshSeq(viewToken, state, "a task skipped for a write-suspended view");
            } finally {
                execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
                setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "false");
                drainWalAndMatViewQueues();
            }

            state.markAsInvalid("invalidated by the test");
            assertSkippedTaskIncrementsRefreshSeq(viewToken, state, "a task skipped for an invalid view");
        });
    }

    @Test
    public void testIncrementalRefreshTaskThatFinishesWithoutRefreshingIncrementsRefreshSeq() throws Exception {
        // MatViewTimerJob enqueues a view's next incremental refresh only once the view's refresh sequence has
        // moved past the value it saw when it enqueued the last one. So a view-scoped incremental refresh
        // task increments the sequence when it finishes, whether or not it refreshed anything: here once when
        // a retry backoff stops it before the lock, and once when a backoff armed while it takes the lock stops
        // it at its re-check.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();
            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();
            final MatViewStateStore store = engine.getMatViewStateStore();

            try {
                state.scheduleRefreshRetry(Long.MAX_VALUE);
                final long seqBeforeSkip = state.getRefreshSeq();
                store.enqueueIncrementalRefresh(viewToken);
                try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                    drainMatViewQueue(job);
                }
                Assert.assertTrue("a task skipped before the lock must increment the sequence", state.getRefreshSeq() > seqBeforeSkip);
            } finally {
                state.resetRefreshRetry();
            }

            try {
                final long seqBeforeRecheck = state.getRefreshSeq();
                store.enqueueIncrementalRefresh(viewToken);
                try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                    job.setOnBeforeRefreshLockForTesting(() -> state.scheduleRefreshRetry(Long.MAX_VALUE));
                    drainMatViewQueue(job);
                }
                Assert.assertTrue("a task stopped at the re-check must increment the sequence", state.getRefreshSeq() > seqBeforeRecheck);
            } finally {
                state.resetRefreshRetry();
            }
        });
    }

    @Test
    public void testIncrementalRefreshThatStopsAtTheRecheckDropsTheRequests() throws Exception {
        // A refresh that takes the lock claims the requests pending on the view before its re-check. When the
        // view no longer qualifies, here because a retry backoff was armed in between, those requests have
        // nothing left to run, so the release wakes nothing: the backoff's own timer re-drives the view.
        // The holder releases without its post-release read, the window in which another refresh can take
        // the lock first.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();
            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            Assert.assertTrue(state.tryLock());
            try {
                execute("INSERT INTO base_price (sym, price, ts) VALUES ('gbpusd', 1.5, '2024-09-10T13:01')");
                drainWalQueue();
                runRefreshThatLosesTheLock(state);
            } finally {
                state.unlock();
            }

            final AtomicInteger dequeuedTaskCount = new AtomicInteger();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnRefreshTaskDequeuedForTesting(dequeuedTaskCount::incrementAndGet);
                job.setOnBeforeRefreshLockForTesting(() -> state.scheduleRefreshRetry(Long.MAX_VALUE));
                engine.getMatViewStateStore().enqueueIncrementalRefresh(viewToken);
                drainMatViewQueue(job);
            } finally {
                state.resetRefreshRetry();
            }
            Assert.assertEquals("the release must not wake the requests the refresh dropped", 1, dequeuedTaskCount.get());
            Assert.assertFalse("the refresh must claim the requests", state.hasPendingIncrementalRefreshForTesting());
            Assert.assertFalse("the view must stay valid", state.isInvalid());
        });
    }

    @Test
    public void testIncrementalRefreshWakeDefectCarriesTheMarkerWakeFailure() throws Exception {
        // When both wakes of a release throw, the release throws the incremental wake's failure with the
        // marker wake's attached as a suppressed exception. Each failed wake records its request for the
        // retry scan, which then delivers both the full refresh and the incremental refresh.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();
            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();
            final FailOnceStateStore failBothStore = new FailOnceStateStore(
                    new FailOnceStateStore(
                            engine.getMatViewStateStore(), FailOnceStateStore.FAIL_FULL_REFRESH, "test queue growth failure"
                    ),
                    FailOnceStateStore.FAIL_INCREMENTAL_REFRESH_DEFECT,
                    "test enqueue defect"
            );

            Assert.assertTrue(state.tryLock());
            try {
                execute("INSERT INTO base_price (sym, price, ts) VALUES ('gbpusd', 1.5, '2024-09-10T13:01')");
                drainWalQueue();
                runRefreshThatLosesTheLock(state);
                state.markAsPendingFullRefreshForTesting();
                try {
                    MatViewRefreshJob.finalizeAndUnlock(engine, failBothStore, viewToken, state, false);
                    Assert.fail("expected the defect to propagate");
                } catch (IllegalStateException expected) {
                    Assert.assertEquals("test enqueue defect", expected.getMessage());
                    final Throwable[] suppressed = expected.getSuppressed();
                    Assert.assertEquals("the defect must carry the marker wake's failure", 1, suppressed.length);
                    Assert.assertSame(OutOfMemoryError.class, suppressed[0].getClass());
                    Assert.assertEquals("test queue growth failure", suppressed[0].getMessage());
                }
            } finally {
                if (state.isLocked()) {
                    state.unlock();
                }
            }
            Assert.assertTrue("the failed wakes must not reach the queue", engine.getMatViewStateStore().isRefreshQueueEmpty());

            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                drainMatViewQueue(job);
            }
            drainWalQueue();
            Assert.assertFalse("the retry must deliver the full refresh", state.hasPendingFullRefreshOwnerForTesting());
            assertQuery("price_1h order by sym, ts").expectSize().noLeakCheck().returns("""
                    sym\tprice\tts
                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                    gbpusd\t1.5\t2024-09-10T13:00:00.000000Z
                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testIncrementalRefreshWakeDefectPropagatesAfterArmingRetry() throws Exception {
        // The incremental wake absorbs only a queue growth failure. Any other throwable is a defect, so the
        // release propagates it, after it records the request for the retry scan, which then delivers the
        // refresh.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();
            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();
            final FailOnceStateStore failOnceStore = new FailOnceStateStore(
                    engine.getMatViewStateStore(), FailOnceStateStore.FAIL_INCREMENTAL_REFRESH_DEFECT, "test enqueue defect"
            );

            Assert.assertTrue(state.tryLock());
            try {
                execute("INSERT INTO base_price (sym, price, ts) VALUES ('gbpusd', 1.5, '2024-09-10T13:01')");
                drainWalQueue();
                runRefreshThatLosesTheLock(state);
                try {
                    MatViewRefreshJob.finalizeAndUnlock(engine, failOnceStore, viewToken, state, false);
                    Assert.fail("expected the defect to propagate");
                } catch (IllegalStateException expected) {
                    Assert.assertEquals("test enqueue defect", expected.getMessage());
                }
            } finally {
                if (state.isLocked()) {
                    state.unlock();
                }
            }
            Assert.assertFalse("the release must claim the request", state.hasPendingIncrementalRefreshForTesting());
            Assert.assertTrue("the failed wake must not reach the queue", engine.getMatViewStateStore().isRefreshQueueEmpty());

            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                drainMatViewQueue(job);
            }
            drainWalQueue();
            assertQuery("price_1h order by sym, ts").expectSize().noLeakCheck().returns("""
                    sym\tprice\tts
                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                    gbpusd\t1.5\t2024-09-10T13:00:00.000000Z
                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testIncrementalRefreshWakeOomIsRedrivenByNextJobTick() throws Exception {
        // An incremental refresh that loses the lock drops its task and leaves the wake to the holder's
        // release. When that wake cannot reach the queue, the release records it for the store's retry
        // scan and returns normally, because a throw would stop a holder that is still working through
        // other views. The next refresh-job tick delivers the refresh, and the row committed during the
        // hold lands without another base commit.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();
            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();
            final FailOnceStateStore failOnceStore = new FailOnceStateStore(
                    engine.getMatViewStateStore(), FailOnceStateStore.FAIL_INCREMENTAL_REFRESH, "test queue growth failure"
            );

            Assert.assertTrue(state.tryLock());
            try {
                execute("INSERT INTO base_price (sym, price, ts) VALUES ('gbpusd', 1.5, '2024-09-10T13:01')");
                drainWalQueue();
                runRefreshThatLosesTheLock(state);
            } finally {
                MatViewRefreshJob.finalizeAndUnlock(engine, failOnceStore, viewToken, state, false);
            }
            Assert.assertTrue("the test must exercise the injected queue failure", failOnceStore.hasFired.get());
            Assert.assertFalse("the holder must release the view lock", state.isLocked());
            Assert.assertFalse("the release must claim the request", state.hasPendingIncrementalRefreshForTesting());
            Assert.assertTrue("the failed wake must not reach the queue", engine.getMatViewStateStore().isRefreshQueueEmpty());

            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                drainMatViewQueue(job);
            }
            drainWalQueue();
            assertQuery("price_1h order by sym, ts").expectSize().noLeakCheck().returns("""
                    sym\tprice\tts
                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                    gbpusd\t1.5\t2024-09-10T13:00:00.000000Z
                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testIncrementalWakeSurvivesADeclinedInvalidation() throws Exception {
        // The holder's release queues the incremental refresh that lost the lock even when an invalidation is
        // pending too, because the invalidation can end without invalidating anything. Here it is non-forced
        // and the view was never built, so invalidateView declines it, and the incremental refresh then
        // builds the view.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createManualPriceViewAndDrainFixture();
            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();
            final MatViewStateStore store = engine.getMatViewStateStore();

            Assert.assertTrue(state.tryLock());
            try {
                store.enqueueIncrementalRefresh(viewToken);
                runRefreshThatLosesTheLock(state);
                state.markAsPendingInvalidationForTesting("declined invalidation", null, Numbers.LONG_NULL, false);
            } finally {
                MatViewRefreshJob.finalizeAndUnlock(engine, store, viewToken, state, false);
            }

            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                drainMatViewQueue(job);
            }
            drainWalQueue();
            Assert.assertFalse("the declined invalidation must leave the view valid", state.isInvalid());
            assertQuery("price_1h order by sym, ts").expectSize().noLeakCheck().returns("""
                    sym\tprice\tts
                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testInvalidateSuspendedBetweenGateAndAcquireRetainsMarker() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();
            final TableToken viewToken = fixture.viewToken();

            // The suspension lands between invalidateView's isViewWriteSuspended gate and the
            // mint loop's getWalWriter acquire. The catch must return (marker retained) instead of
            // letting the throw escape run(); the finally's finalize wakes the retained reason
            // once, and the woken redelivery finds the one-shot refusal consumed and mints.
            walSuspendedRefusalToken.set(viewToken);
            engine.getMatViewStateStore().enqueueInvalidate(viewToken, "suspend between gate and acquire");
            drainMatViewQueue(engine);
            drainWalQueue();

            assertQuery("select view_name, base_table_name, view_status, invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status\tinvalidation_reason
                            price_1h\tbase_price\tinvalid\tsuspend between gate and acquire
                            """);
        });
    }

    @Test
    public void testInvalidateViewHoldingLockFinalizesDeferredInvalidation() throws Exception {
        assertMemoryLeak(() -> {
            // MANUAL DEFERRED never refreshes incrementally, so a force=false base-cascade INVALIDATE on it
            // hits invalidateView's gate-false decline (lastRefreshBaseTxn == -1): invalidateView holds the
            // lock without minting -- the sixth lock-holder that, pre-fix, never finalized a deferral landing
            // in that window.
            final MatViewFixture fixture = createManualPriceViewFixture();

            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            // Populate via RANGE (no seam armed) so the view is valid with rows, lastRefreshBaseTxn still -1.
            engine.getMatViewStateStore().enqueueRangeRefresh(viewToken, 1L, Long.MAX_VALUE - 1);
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertEquals("precondition: the view has never been incrementally refreshed", -1, state.getLastRefreshBaseTxn());
            Assert.assertFalse("precondition: the view is valid before the cascade", state.isInvalid());

            // The seam replaces the outer force=false task's marker with a distinct marker carrying the same
            // String reason. The decline must CAS-clear only its own marker; clearing by reason equality would
            // erase the forceful owner and leave the view stale.
            final AtomicBoolean hasFired = new AtomicBoolean();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnHoldingLockForTesting(() -> {
                    if (hasFired.compareAndSet(false, true)) {
                        state.markAsPendingInvalidation("update operation");
                    }
                });

                // A rows-affected base UPDATE enqueues a force=false base-cascade INVALIDATE for the view.
                execute("update base_price set amount = 7;");
                drainWalQueue();
                drainMatViewQueue(job);
                drainWalQueue();
            }

            Assert.assertTrue("the seam must have fired inside invalidateView", hasFired.get());

            assertQuery("select view_name, base_table_name, view_status, invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status\tinvalidation_reason
                            price_1h\tbase_price\tinvalid\tupdate operation
                            """);
        });
    }

    @Test
    public void testLateInvalidationBetweenFinalizeAndUnlockIsReenqueued() throws Exception {
        assertMemoryLeak(() -> {
            final String invalidationReason = "update operation";
            final AtomicReference<String> enqueuedReason = new AtomicReference<>();
            final TableToken viewToken = new TableToken("late_view", "late_view~1", null, 1, true, false, false);
            final MatViewState viewState = new MatViewState(new MatViewDefinition(), null) {
                private boolean hasInjectedInvalidation;

                @Override
                public void unlock() {
                    if (!hasInjectedInvalidation) {
                        hasInjectedInvalidation = true;
                        markAsPendingInvalidation(invalidationReason);
                    }
                    super.unlock();
                }
            };

            try (MatViewStateStoreImpl stateStore = new MatViewStateStoreImpl(engine) {
                @Override
                public void enqueueInvalidate(TableToken matViewToken, String reason) {
                    Assert.assertEquals(viewToken, matViewToken);
                    Assert.assertNull("finalize must enqueue the late invalidation exactly once", enqueuedReason.get());
                    enqueuedReason.set(reason);
                }
            }) {
                Assert.assertTrue(viewState.tryLock());

                // unlock() injects the marker after the holder's work but immediately before releasing the
                // latch. This is the old inspection-to-release window: the losing invalidator has already
                // failed tryLock and published its intent, so the post-release handoff must observe it and
                // publish an authoritative retry while retaining ownership in the state.
                MatViewRefreshJob.finalizeAndUnlock(engine, stateStore, viewToken, viewState, false);

                Assert.assertEquals("finalize must re-enqueue the late invalidation", invalidationReason, enqueuedReason.get());
                Assert.assertTrue("finalize must retain invalidation intent until delivery succeeds", viewState.isPendingInvalidation());
                Assert.assertEquals(invalidationReason, viewState.getPendingInvalidationReason());
                Assert.assertFalse(viewState.isLocked());
            } finally {
                viewState.close();
            }
        });
    }

    @Test
    public void testLockContendedInvalidationDefersWithReason() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            // Hold the view lock from the test thread to simulate a concurrent refresh worker. The latch
            // is a non-reentrant AtomicBoolean, so the refresh job's invalidateView tryLock() fails exactly
            // as it would against a real second worker.
            Assert.assertTrue(state.tryLock());
            try {
                execute("rename table base_price to base_price2"); // base rename -> base-table INVALIDATE
                drainWalQueue();
                // The drain processes the INVALIDATE: it publishes intent, loses this latch, and returns
                // without adding a contender retry to the shared queue.
                drainMatViewQueue(engine);

                // The real defer site must record the cause so a later finalize can mint with it.
                Assert.assertTrue("invalidation should have deferred", state.isPendingInvalidation());
                Assert.assertEquals("base table is dropped or renamed", state.getPendingInvalidationReason());
                // The deferral alone must not mint: the view is still valid on disk while pending in memory.
                Assert.assertFalse("deferral alone must not mark the view invalid", state.isInvalid());
            } finally {
                MatViewRefreshJob.finalizeAndUnlock(engine, engine.getMatViewStateStore(), viewToken, state, false);
            }

            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertFalse(state.isPendingInvalidation());
            assertQuery("select view_name, base_table_name, view_status, invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status\tinvalidation_reason
                            price_1h\tbase_price\tinvalid\tbase table is dropped or renamed
                            """);
        });
    }

    @Test
    public void testManyLockContendersPublishOneWakePerFacet() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createManualPriceViewAndDrainFixture();

            final int contenderCount = 32;
            final TableToken viewToken = fixture.viewToken();
            final MatViewStateStore stateStore = engine.getMatViewStateStore();
            final MatViewState state = fixture.state();

            final AtomicInteger dequeueCount = new AtomicInteger();
            final AtomicInteger dequeueLimit = new AtomicInteger(contenderCount);
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnRefreshTaskDequeuedForTesting(() -> {
                    final int count = dequeueCount.incrementAndGet();
                    if (count > dequeueLimit.get()) {
                        throw new AssertionError("lock losers amplified the refresh queue [count=" + count + ']');
                    }
                });

                // FULL phase: all N initial tasks lose one held latch. A loser may replace the shared
                // owner marker, but must not publish a replacement task. The holder publishes one wake.
                Assert.assertTrue(state.tryLock());
                try {
                    for (int i = 0; i < contenderCount; i++) {
                        stateStore.enqueueFullRefresh(viewToken);
                    }
                    drainMatViewQueue(job);
                    Assert.assertEquals("FULL losers must consume exactly the original tasks", contenderCount, dequeueCount.get());
                    Assert.assertTrue("FULL losers must retain one shared owner", state.isPendingInvalidation());

                    dequeueLimit.incrementAndGet();
                    MatViewRefreshJob.finalizeAndUnlock(engine, stateStore, viewToken, state, false);
                    drainMatViewQueue(job);
                    Assert.assertEquals("the holder must publish one FULL wake", contenderCount + 1, dequeueCount.get());
                    Assert.assertFalse("the FULL wake must consume the shared owner", state.isPendingInvalidation());
                } finally {
                    if (state.isLocked()) {
                        state.clearPendingInvalidationForTesting();
                        state.unlock();
                    }
                }

                // INVALIDATE phase: repeat the same bound for reason-bearing contenders. They coalesce
                // into one marker, and the holder publishes one authoritative invalidation task.
                dequeueCount.set(0);
                dequeueLimit.set(contenderCount);
                Assert.assertTrue(state.tryLock());
                try {
                    for (int i = 0; i < contenderCount; i++) {
                        stateStore.enqueueInvalidate(viewToken, "update operation");
                    }
                    drainMatViewQueue(job);
                    Assert.assertEquals("INVALIDATE losers must consume exactly the original tasks", contenderCount, dequeueCount.get());
                    Assert.assertEquals("update operation", state.getPendingInvalidationReason());

                    dequeueLimit.incrementAndGet();
                    MatViewRefreshJob.finalizeAndUnlock(engine, stateStore, viewToken, state, false);
                    drainMatViewQueue(job);
                    Assert.assertEquals("the holder must publish one INVALIDATE wake", contenderCount + 1, dequeueCount.get());
                    Assert.assertFalse("the INVALIDATE wake must consume the shared marker", state.isPendingInvalidation());
                    Assert.assertTrue("the authoritative wake must durably invalidate the view", state.isInvalid());
                } finally {
                    if (state.isLocked()) {
                        state.clearPendingInvalidationForTesting();
                        state.unlock();
                    }
                }
            }
            drainWalQueue();
        });
    }

    @Test
    public void testMarkerWakeOomStillRunsTheIncrementalWake() throws Exception {
        // The holder's release runs the incremental wake even when the marker wake before it throws, and the
        // failed marker wake has already recorded its facet for the retry scan. So the incremental refresh is
        // queued, and the retry scan then delivers the full refresh.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();
            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();
            final MatViewStateStore store = engine.getMatViewStateStore();
            final FailOnceStateStore failOnceStore = new FailOnceStateStore(
                    store, FailOnceStateStore.FAIL_FULL_REFRESH, "test queue growth failure"
            );

            Assert.assertTrue(state.tryLock());
            try {
                execute("INSERT INTO base_price (sym, price, ts) VALUES ('gbpusd', 1.5, '2024-09-10T13:01')");
                drainWalQueue();
                runRefreshThatLosesTheLock(state);
                state.markAsPendingFullRefreshForTesting();
                try {
                    MatViewRefreshJob.finalizeAndUnlock(engine, failOnceStore, viewToken, state, false);
                    Assert.fail("expected the fail-once queue wrapper to throw");
                } catch (OutOfMemoryError expected) {
                    Assert.assertEquals("test queue growth failure", expected.getMessage());
                }
            } finally {
                if (state.isLocked()) {
                    state.unlock();
                }
            }
            Assert.assertTrue("the test must exercise the injected queue failure", failOnceStore.hasFired.get());
            Assert.assertFalse("the incremental wake must run after the failed marker wake", state.hasPendingIncrementalRefreshForTesting());
            final MatViewRefreshTask task = new MatViewRefreshTask();
            Assert.assertTrue("the incremental wake must queue the refresh", store.tryDequeueRefreshTask(task));
            Assert.assertEquals(MatViewRefreshTask.INCREMENTAL_REFRESH, task.operation);
            Assert.assertEquals(viewToken, task.matViewToken);
            Assert.assertTrue("only the incremental refresh may be queued", store.isRefreshQueueEmpty());
            store.reenqueueRefreshTask(task);

            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                drainMatViewQueue(job);
            }
            drainWalQueue();
            Assert.assertFalse("the retry must deliver the full refresh", state.hasPendingFullRefreshOwnerForTesting());
            assertQuery("price_1h order by sym, ts").expectSize().noLeakCheck().returns("""
                    sym\tprice\tts
                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                    gbpusd\t1.5\t2024-09-10T13:00:00.000000Z
                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testMultipleDependentViewsEachFinalizeDeferredInvalidation() throws Exception {
        assertMemoryLeak(() -> {
            createBasePriceTable();
            execute("create materialized view price_1h as (" +
                    "select sym, last(price) as price, ts from base_price sample by 1h" +
                    ") partition by DAY");
            execute("create materialized view price_30m as (" +
                    "select sym, last(price) as price, ts from base_price sample by 30m" +
                    ") partition by DAY");
            execute("insert into base_price (sym, price, ts) values" +
                    "('gbpusd', 1.320, '2024-09-10T12:01')" +
                    ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                    ",('jpyusd', 103.21, '2024-09-10T12:02')");
            drainWalAndMatViewQueues();

            final MatViewState state1h = engine.getMatViewStateStore().getViewState(engine.verifyTableName("price_1h"));
            final MatViewState state30m = engine.getMatViewStateStore().getViewState(engine.verifyTableName("price_30m"));
            Assert.assertNotNull(state1h);
            Assert.assertNotNull(state30m);

            // Two dependents on one base drive refreshDependentViewsIncremental's loop with N > 1. The seam
            // runs inside refreshIncremental0, once per locked view, and marks whichever view currently holds
            // its lock pending (one-shot per view), modelling an INVALIDATE deferring against each in turn.
            // Each loop iteration's finally must finalize its own deferral independently.
            final AtomicBoolean hasFired1h = new AtomicBoolean();
            final AtomicBoolean hasFired30m = new AtomicBoolean();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnHoldingLockForTesting(() -> {
                    if (state1h.isLocked() && hasFired1h.compareAndSet(false, true)) {
                        state1h.markAsPendingInvalidation("update operation");
                    } else if (state30m.isLocked() && hasFired30m.compareAndSet(false, true)) {
                        state30m.markAsPendingInvalidation("update operation");
                    }
                });

                execute("insert into base_price (sym, price, ts) values('gbpusd', 1.500, '2024-09-10T14:00')");
                drainWalQueue();
                drainMatViewQueue(job);
                drainWalQueue();
            }

            Assert.assertTrue("the seam must have fired for price_1h", hasFired1h.get());
            Assert.assertTrue("the seam must have fired for price_30m", hasFired30m.get());

            // Both dependents finalize independently: each ends invalid, not frozen.
            assertQuery("select view_name, base_table_name, view_status, invalidation_reason from materialized_views order by view_name")
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status\tinvalidation_reason
                            price_1h\tbase_price\tinvalid\tupdate operation
                            price_30m\tbase_price\tinvalid\tupdate operation
                            """);
        });
    }

    @Test
    public void testNullReasonMarkerIsRedeliveredAsFullRefresh() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            final MatViewState state = fixture.state();

            // A null-reason marker is the full-refresh reschedule (markAsPendingFullRefreshForTesting() with no reason,
            // see fullRefresh), not a deferred invalidation. The post-release handoff must route it back to
            // FULL_REFRESH rather than INVALIDATE.
            final AtomicBoolean hasFired = new AtomicBoolean();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnHoldingLockForTesting(() -> {
                    if (hasFired.compareAndSet(false, true)) {
                        state.markAsPendingFullRefreshForTesting(); // no reason -> full-refresh reschedule marker
                    }
                });

                execute("insert into base_price (sym, price, ts) values('gbpusd', 1.500, '2024-09-10T14:00')");
                drainWalQueue();
                drainMatViewQueue(job);
                drainWalQueue();
            }

            Assert.assertTrue("the seam must have fired during a refresh", hasFired.get());

            Assert.assertFalse("the redelivered full refresh must consume its marker", state.isPendingInvalidation());
            Assert.assertNull(state.getPendingInvalidationReason());
            assertPriceViewValid();
        });
    }

    @Test
    public void testPendingInvalidationMarkerMergeSemantics() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createUnseededAutoPriceViewFixture();
            final MatViewState state = fixture.state();
            final TableToken baseToken = engine.getTableTokenIfExists("base_price");
            Assert.assertNotNull(baseToken);
            final TableToken foreignBaseToken = new TableToken("other_base", "other_base~1", null, 7, true, false, false);

            // Same-token merge: the newer reason wins, the txn frontier keeps the maximum, and the
            // force flag ORs -- a forced publication can never be demoted by a later unforced one.
            state.markAsPendingInvalidationForTesting("first reason", baseToken, 5, false);
            Assert.assertFalse(state.isPendingInvalidationForcedForTesting());
            state.markAsPendingInvalidationForTesting("second reason", baseToken, 3, true);
            Assert.assertEquals("second reason", state.getPendingInvalidationReason());
            Assert.assertEquals("same-token merge must keep the maximum txn frontier",
                    5, state.getPendingInvalidationBaseTxnForTesting());
            Assert.assertTrue("force must merge with OR semantics",
                    state.isPendingInvalidationForcedForTesting());
            Assert.assertEquals(baseToken, state.getPendingInvalidationBaseTableTokenForTesting());
            state.markAsPendingInvalidationForTesting("third reason", baseToken, 9, false);
            Assert.assertEquals(9, state.getPendingInvalidationBaseTxnForTesting());
            Assert.assertTrue("force must stay sticky through later unforced merges",
                    state.isPendingInvalidationForcedForTesting());

            // Cross-token merge collapses provenance conservatively: without a comparable frontier
            // the marker must survive any full-refresh coverage check.
            state.markAsPendingInvalidationForTesting("fourth reason", foreignBaseToken, 11, false);
            Assert.assertNull("differing tokens must collapse provenance",
                    state.getPendingInvalidationBaseTableTokenForTesting());
            Assert.assertEquals(Numbers.LONG_NULL, state.getPendingInvalidationBaseTxnForTesting());

            // Unknown provenance merging with known collapses too. The one-arg publication carries
            // no provenance and defaults to forced.
            clearPendingInvalidation(state);
            state.markAsPendingInvalidationForTesting("known provenance", baseToken, 5, false);
            state.markAsPendingInvalidation("unknown provenance");
            Assert.assertNull(state.getPendingInvalidationBaseTableTokenForTesting());
            Assert.assertEquals(Numbers.LONG_NULL, state.getPendingInvalidationBaseTxnForTesting());
            Assert.assertTrue(state.isPendingInvalidationForcedForTesting());

            // Facets combine on one marker: the no-arg overload ADDS the owner facet (it is not a
            // no-op) while preserving the reason, and a later reason publication preserves the owner.
            Assert.assertFalse(state.hasPendingFullRefreshOwnerForTesting());
            state.markAsPendingFullRefreshForTesting();
            Assert.assertTrue("the no-arg overload must add the owner facet",
                    state.hasPendingFullRefreshOwnerForTesting());
            Assert.assertEquals("unknown provenance", state.getPendingInvalidationReason());
            state.markAsPendingInvalidationForTesting("fifth reason", baseToken, 2, false);
            Assert.assertTrue("a reason publication must preserve the owner facet",
                    state.hasPendingFullRefreshOwnerForTesting());
            Assert.assertEquals("fifth reason", state.getPendingInvalidationReason());

            clearPendingInvalidation(state);
        });
    }

    // Locks in the pending-invalidation marker state machine after the (pendingInvalidation,
    // pendingInvalidationReason) two-volatile composite was collapsed into a single atomic reference
    // (MatViewState#pendingInvalidationMarker). Every transition must be observable as exactly one of:
    // not-pending, pending-with-reason, owner-only, or reason-plus-owner combined -- never a torn mix.
    // Merge and facet-combination semantics are pinned by testPendingInvalidationMarkerMergeSemantics.
    @Test
    public void testPendingInvalidationMarkerStateMachineIsAtomic() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createUnseededAutoPriceViewFixture();

            final MatViewState state = fixture.state();

            // Fresh state: not pending, no reason.
            Assert.assertFalse(state.isPendingInvalidation());
            Assert.assertNull(state.getPendingInvalidationReason());

            // A reason-bearing deferral is observed atomically as pending AND carrying exactly that reason --
            // never the old torn (pending=true, reason=null).
            state.markAsPendingInvalidation("truncate operation");
            Assert.assertTrue(state.isPendingInvalidation());
            Assert.assertEquals("truncate operation", state.getPendingInvalidationReason());

            // The no-arg overload is the full-refresh reschedule sentinel, and it is keep-strongest: on a
            // reason-bearing marker it adds the owner facet while preserving the reason, so a losing full
            // refresh cannot demote a deferral that a lock-holder's finalize would recover into one only
            // the queued full refresh clears.
            state.markAsPendingFullRefreshForTesting();
            Assert.assertTrue(state.isPendingInvalidation());
            Assert.assertEquals("the sentinel must not demote a reason-bearing deferral",
                    "truncate operation", state.getPendingInvalidationReason());

            // From an empty marker the sentinel arms: pending, but with no reason, still distinct from the
            // cleared state.
            clearPendingInvalidation(state);
            state.markAsPendingFullRefreshForTesting();
            Assert.assertTrue(state.isPendingInvalidation());
            Assert.assertNull(state.getPendingInvalidationReason());

            // The String overload rejects null; callers must use the no-arg overload for the sentinel.
            clearPendingInvalidation(state);
            try {
                state.markAsPendingInvalidation((String) null);
                Assert.fail("the reason-bearing overload must reject null");
            } catch (IllegalArgumentException expected) {
                Assert.assertEquals("invalidation reason must not be null", expected.getMessage());
            }
            Assert.assertFalse(state.isPendingInvalidation());

            // A reason-bearing mark upgrades the sentinel: a reason always wins the marker.
            state.markAsPendingInvalidation("truncate operation");
            Assert.assertTrue(state.isPendingInvalidation());
            Assert.assertEquals("truncate operation", state.getPendingInvalidationReason());

            // Clearing drops the whole marker in a single write.
            clearPendingInvalidation(state);
            Assert.assertFalse(state.isPendingInvalidation());
            Assert.assertNull(state.getPendingInvalidationReason());

            // markAsValid changes only durable validity state; a concurrent pending owner survives.
            state.markAsPendingInvalidation("update operation");
            Assert.assertTrue(state.isPendingInvalidation());
            state.markAsValid();
            Assert.assertTrue(state.isPendingInvalidation());
            Assert.assertEquals("update operation", state.getPendingInvalidationReason());
            clearPendingInvalidation(state);
        });
    }

    @Test
    public void testPendingTaskReenqueueScanIsSingleRunner() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            final MatViewState state = fixture.state();

            final MatViewStateStoreImpl store = resolveStateStoreImpl();
            // Arm a claimable retry exactly as a failed finalize wake leaves it: a reason marker plus
            // the invalidation retry bit.
            Assert.assertTrue(state.tryLock());
            try {
                state.markAsPendingInvalidation("update operation");
            } finally {
                state.unlock();
            }
            store.requestPendingInvalidationReenqueue(state);

            // A scan entering while another runs must be a no-op. The seam fires inside the first
            // scan (after the running CAS), so the reentrant call exercises the guard: it must
            // neither throw nor deliver a duplicate wake.
            final AtomicInteger seamCalls = new AtomicInteger();
            try {
                store.setOnPendingTaskReenqueueScanForTesting(() -> {
                    seamCalls.incrementAndGet();
                    // Re-arm the store-wide signal: the outer scan cleared the requested flag before
                    // this seam fired, and without the re-arm the reentrant call would short-circuit
                    // on that flag instead of reaching the running-CAS guard under test.
                    store.requestPendingInvalidationReenqueue(state);
                    store.reenqueueFailedPendingTasks();
                });
                store.reenqueueFailedPendingTasks();
            } finally {
                store.setOnPendingTaskReenqueueScanForTesting(null);
            }

            Assert.assertEquals("the seam must fire once, in the outer scan only", 1, seamCalls.get());
            final MatViewRefreshTask task = new MatViewRefreshTask();
            Assert.assertTrue("the armed retry must deliver exactly one wake", store.tryDequeueRefreshTask(task));
            Assert.assertEquals(MatViewRefreshTask.INVALIDATE, task.operation);
            Assert.assertFalse("the concurrent scan attempt must not deliver a duplicate", store.tryDequeueRefreshTask(task));
        });
    }

    @Test
    public void testPeriodRefreshStoppedByInvalidationParksNothing() throws Exception {
        // A pending invalidation stops a period refresh before the view lock and at its base reader, as it stops a
        // user's range refresh. Unlike the latter, a period refresh parks nothing: it leaves the period the view reached
        // as it was, so the view's next refresh re-includes the period.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createFullRefreshedAutoPriceViewFixture();
            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();
            final MatViewStateStore store = engine.getMatViewStateStore();
            final TableToken baseToken = engine.verifyTableName("base_price");
            final AtomicInteger dequeuedTaskCount = new AtomicInteger();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnRefreshTaskDequeuedForTesting(dequeuedTaskCount::incrementAndGet);

                // before the lock
                state.markAsPendingInvalidationForTesting("covered invalidation", baseToken, 1, false);
                store.enqueueRangeRefresh(viewToken, Numbers.LONG_NULL, Micros.DAY_MICROS);
                drainMatViewQueue(job);
                Assert.assertEquals("the stopped period refresh", 1, dequeuedTaskCount.get());
                Assert.assertEquals("a period refresh parks nothing", 0, state.getParkedRangeRefreshCountForTesting());
                clearPendingInvalidation(state);

                // at the base reader, under the lock: the release wakes the INVALIDATE, which consumes the invalidation
                final AtomicBoolean isPublished = new AtomicBoolean();
                job.setOnHoldingLockForTesting(() -> {
                    if (isPublished.compareAndSet(false, true)) {
                        state.markAsPendingInvalidationForTesting("covered invalidation", baseToken, 1, false);
                    }
                });
                store.enqueueRangeRefresh(viewToken, Numbers.LONG_NULL, Micros.DAY_MICROS);
                drainMatViewQueue(job);
                Assert.assertTrue("the period refresh must take the lock", isPublished.get());
            }
            Assert.assertEquals("then the stopped period refresh and the INVALIDATE", 3, dequeuedTaskCount.get());
            assertNoRangeRefreshLeft(state);
            Assert.assertFalse(state.hasPendingInvalidationReason());
            Assert.assertFalse(state.isInvalid());
        });
    }

    @Test
    public void testPeriodRefreshThatLosesTheLockIsDeferred() throws Exception {
        // The period timer enqueues a range refresh with no lower bound. When it loses the lock it goes back on
        // the queue as a deferral, like a user's range refresh, rather than leaving its run to the lock holder:
        // the incremental refresh the holder's release would enqueue does more than a period refresh, and on a
        // view that was never built it would build the view outside its schedule.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();
            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();
            final MatViewStateStore store = engine.getMatViewStateStore();

            Assert.assertTrue(state.tryLock());
            try {
                store.enqueueRangeRefresh(viewToken, Numbers.LONG_NULL, Micros.DAY_MICROS);
                try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                    Assert.assertFalse("a period refresh that lost the lock must report no work", job.run());
                }
                Assert.assertFalse("a period refresh must not leave its run to the lock holder", state.hasPendingIncrementalRefreshForTesting());
                final MatViewRefreshTask task = new MatViewRefreshTask();
                Assert.assertTrue("the deferred period refresh must stay queued", store.tryDequeueRefreshTask(task));
                Assert.assertEquals(MatViewRefreshTask.RANGE_REFRESH, task.operation);
                Assert.assertEquals(viewToken, task.matViewToken);
                Assert.assertEquals(Numbers.LONG_NULL, task.rangeFrom);
                Assert.assertTrue("only the deferred period refresh may be queued", store.isRefreshQueueEmpty());
            } finally {
                MatViewRefreshJob.finalizeAndUnlock(engine, store, viewToken, state, false);
            }
        });
    }

    @Test
    public void testPutBackFailureUnderPromoteGateRecoversViaRetryFlags() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();
            final MatViewState state = fixture.state();
            final TableToken viewToken = fixture.viewToken();

            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                // Phase 1: an INVALIDATE task is lost by a failing promote-window put-back.
                state.markAsPendingInvalidation("update operation");
                engine.getMatViewStateStore().enqueueInvalidate(viewToken, "update operation");
                job.setOnRefreshTaskDequeuedForTesting(() -> {
                    // The promote gate flips AFTER processNotifications' top-of-method check and
                    // BEFORE the post-dequeue re-check: the exact TOCTOU the put-back handles.
                    // engine.isMatViewRefreshSuspended() is constant false in OSS (CairoEngine:1600);
                    // the injected engine override makes the promote-window branch reachable, and
                    // InstrumentedStateStore's armed reenqueueRefreshTask models the impl-level
                    // flag-on-throw contract that a genuine queue-growth failure would hit.
                    isRefreshSuspended.set(true);
                    isPutBackFailureArmed.set(true);
                });
                try {
                    drainMatViewQueue(job);
                    Assert.fail("the modeled put-back failure must propagate");
                } catch (OutOfMemoryError e) {
                    TestUtils.assertContains(e.getMessage(), "test put-back enqueue failure");
                }
                job.setOnRefreshTaskDequeuedForTesting(null);
                isRefreshSuspended.set(false);

                // The lost task's facet survives via the retry flag; the next tick redelivers.
                drainMatViewQueue(job);
                drainWalQueue();
                Assert.assertTrue("the redelivered INVALIDATE must mint invalid state", state.isInvalid());
                Assert.assertFalse(state.isPendingInvalidation());

                // Phase 2: a FULL task carrying its owner; the owner-facet flag redelivers and
                // the rebuild recovers the invalid view.
                state.markAsPendingFullRefreshForTesting();
                final Object owner = state.getPendingFullRefreshOwnerForTesting();
                Assert.assertNotNull(owner);
                engine.getMatViewStateStore().enqueueFullRefresh(viewToken, owner);
                job.setOnRefreshTaskDequeuedForTesting(() -> {
                    isRefreshSuspended.set(true);
                    isPutBackFailureArmed.set(true);
                });
                try {
                    drainMatViewQueue(job);
                    Assert.fail("the modeled put-back failure must propagate");
                } catch (OutOfMemoryError e) {
                    TestUtils.assertContains(e.getMessage(), "test put-back enqueue failure");
                }
                job.setOnRefreshTaskDequeuedForTesting(null);
                isRefreshSuspended.set(false);

                drainMatViewQueue(job);
                drainWalQueue();
            }
            Assert.assertFalse(state.hasPendingFullRefreshOwnerForTesting());
            assertQuery("select view_name, view_status from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_status
                            price_1h\tvalid
                            """);
        });
    }

    @Test
    public void testRangeOnlyPopulatedViewFinalizesDeferredInvalidationToInvalid() throws Exception {
        assertMemoryLeak(() -> {
            // A MANUAL view never auto-refreshes incrementally, so lastRefreshBaseTxn stays -1 even after a
            // user RANGE refresh populates rows (rangeRefreshSuccess does not advance lastRefreshBaseTxn).
            // This is the frozen-branch class: finalize used to early-return on lastRefreshBaseTxn == -1 and
            // leave the view pending forever (silently stale while reporting valid).
            final MatViewFixture fixture = createManualPriceViewFixture();

            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();
            Assert.assertEquals("precondition: the view has never been incrementally refreshed", -1, state.getLastRefreshBaseTxn());

            // Simulate a base-cascade INVALIDATE deferring while a user RANGE refresh holds the lock on this
            // range-only view. The range refresh completes (lastRefreshBaseTxn stays -1) and its finally must
            // wake the deferral. The INVALIDATE re-delivers force=true and mints, so the view
            // ends cleanly invalid, not frozen-pending-and-valid.
            final AtomicBoolean hasFired = new AtomicBoolean();
            final AtomicLong baseTxnAtSeam = new AtomicLong(Long.MIN_VALUE);
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnHoldingLockForTesting(() -> {
                    if (hasFired.compareAndSet(false, true)) {
                        baseTxnAtSeam.set(state.getLastRefreshBaseTxn());
                        state.markAsPendingInvalidation("truncate operation");
                    }
                });

                engine.getMatViewStateStore().enqueueRangeRefresh(viewToken, 1L, Long.MAX_VALUE - 1);
                drainMatViewQueue(job);
                drainWalQueue();
            }

            Assert.assertTrue("the seam must have fired during a range refresh", hasFired.get());
            // The seam fired inside rangeRefresh while the view had never been incrementally refreshed, so
            // finalize ran on the lastRefreshBaseTxn == -1 branch (rangeRefreshSuccess never advances it).
            Assert.assertEquals("seam must fire while lastRefreshBaseTxn is still -1", -1, baseTxnAtSeam.get());

            // The deferred invalidation is finalized even on the lastRefreshBaseTxn == -1 branch: the view
            // ends invalid (not frozen-pending), carrying the deferral's reason.
            assertQuery("select view_name, base_table_name, view_status, invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status\tinvalidation_reason
                            price_1h\tbase_price\tinvalid\ttruncate operation
                            """);
        });
    }

    @Test
    public void testRangeRefreshHoldingLockFinalizesDeferredInvalidation() throws Exception {
        assertHolderFinalizesDeferredInvalidation(
                "update operation",
                token -> engine.getMatViewStateStore().enqueueRangeRefresh(token, 1L, Long.MAX_VALUE - 1)
        );
    }

    @Test
    public void testRangeRefreshMeetingCoveredInvalidationRunsAfterIt() throws Exception {
        // REFRESH ... RANGE is the way to rebuild a view partition that ALTER MATERIALIZED VIEW ... DROP PARTITION
        // removed. The bare-name guard's invalidation, which the view's last FULL refresh covers, is pending when the
        // range refresh runs, which parks its range before the view lock without writing. The INVALIDATE consumes the
        // invalidation, and the release of the view lock enqueues the range refresh, which rebuilds the day.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createFullRefreshedAutoPriceViewFixture();
            final MatViewState state = fixture.state();

            dropViewDayAndQueueRangeRefresh();
            publishCoveredInvalidation(fixture.viewToken(), state);
            final AtomicInteger dequeuedTaskCount = new AtomicInteger();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnRefreshTaskDequeuedForTesting(dequeuedTaskCount::incrementAndGet);
                drainMatViewQueue(job);
            }
            Assert.assertEquals("the stopped range refresh, the INVALIDATE and the range refresh again", 3, dequeuedTaskCount.get());
            Assert.assertEquals("a range refresh does not move the refresh position", 1, state.getLastRefreshBaseTxn());
            assertRangeRefreshedAfterSettledInvalidation(state);
        });
    }

    @Test
    public void testRangeRefreshMeetingDeclinedInvalidationRunsAfterIt() throws Exception {
        // REFRESH ... RANGE of a view that never completed a refresh meets a pending invalidation, which the
        // INVALIDATE handler then declines. The range refresh runs once the handler has declined it.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createManualPriceViewAndDrainFixture();
            final MatViewState state = fixture.state();

            execute("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-09-10' TO '2024-09-11'");
            publishDeclinedInvalidation(fixture.viewToken(), state);
            final AtomicInteger dequeuedTaskCount = new AtomicInteger();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnRefreshTaskDequeuedForTesting(dequeuedTaskCount::incrementAndGet);
                drainMatViewQueue(job);
            }
            Assert.assertEquals("the stopped range refresh, the INVALIDATE and the range refresh again", 3, dequeuedTaskCount.get());
            Assert.assertEquals("a range refresh does not move the refresh position", -1, state.getLastRefreshBaseTxn());
            assertRangeRefreshedAfterSettledInvalidation(state);
        });
    }

    @Test
    public void testRangeRefreshMeetingInvalidationSettledBeforeItsParkRunsAtOnce() throws Exception {
        // The invalidation is settled, and the settler's release has found no parked range, between the range refresh's
        // read of the invalidation before the view lock and its park. The range refresh reads the invalidation again
        // after the park, finds it settled and enqueues its range itself: no INVALIDATE is left to do it.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createFullRefreshedAutoPriceViewFixture();
            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();
            final MatViewStateStore store = engine.getMatViewStateStore();

            dropViewDayAndQueueRangeRefresh();
            state.markAsPendingInvalidationForTesting("covered invalidation", engine.verifyTableName("base_price"), 1, false);
            final AtomicBoolean isSettled = new AtomicBoolean();
            state.setOnRangeRefreshParkForTesting(() -> {
                Assert.assertTrue(state.tryLock());
                state.clearPendingInvalidationForTesting();
                MatViewRefreshJob.finalizeAndUnlock(engine, store, viewToken, state, false);
                isSettled.set(true);
            });
            final AtomicInteger dequeuedTaskCount = new AtomicInteger();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnRefreshTaskDequeuedForTesting(dequeuedTaskCount::incrementAndGet);
                drainMatViewQueue(job);
            } finally {
                state.setOnRangeRefreshParkForTesting(null);
            }
            Assert.assertTrue("the stopped range refresh must park its range", isSettled.get());
            Assert.assertEquals("the stopped range refresh and the range refresh it enqueued", 2, dequeuedTaskCount.get());
            assertRangeRefreshedAfterSettledInvalidation(state);
        });
    }

    @Test
    public void testRangeRefreshMeetingInvalidationThatInvalidatesRunsNothing() throws Exception {
        // An invalidation that marks the view invalid leaves the range refresh it stopped nothing to do: the release of
        // the view lock enqueues the range refresh, which finds the view invalid and finishes without writing or
        // parking its range again, as a range refresh of any invalid view does.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createFullRefreshedAutoPriceViewFixture();
            final MatViewState state = fixture.state();

            dropViewDayAndQueueRangeRefresh();
            state.markAsPendingInvalidationForTesting("forced invalidation", null, Numbers.LONG_NULL, true);
            engine.getMatViewStateStore().enqueueInvalidate(fixture.viewToken(), "forced invalidation", null, Numbers.LONG_NULL, true);
            final AtomicInteger dequeuedTaskCount = new AtomicInteger();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnRefreshTaskDequeuedForTesting(dequeuedTaskCount::incrementAndGet);
                drainMatViewQueue(job);
            }
            Assert.assertEquals("the stopped range refresh, the INVALIDATE and the range refresh again", 3, dequeuedTaskCount.get());
            assertNoRangeRefreshLeft(state);
            Assert.assertTrue("the view must go invalid", state.isInvalid());
            Assert.assertFalse(state.hasPendingInvalidationReason());
            drainWalQueue();
            assertQuery("select view_status, invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_status\tinvalidation_reason
                            invalid\tforced invalidation
                            """);
            assertQuery("select count() from price_1h").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
        });
    }

    @Test
    public void testRangeRefreshOfDroppedViewParksNothing() throws Exception {
        // A range refresh of a view that DROP MATERIALIZED VIEW removed from the state store meanwhile finds no view
        // state and finishes, whatever invalidation was pending on the view.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createFullRefreshedAutoPriceViewFixture();
            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            state.markAsPendingInvalidationForTesting("covered invalidation", engine.verifyTableName("base_price"), 1, false);
            execute("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-09-10' TO '2024-09-11'");
            execute("DROP MATERIALIZED VIEW price_1h");
            Assert.assertNull(engine.getMatViewStateStore().getViewState(viewToken));
            final AtomicInteger dequeuedTaskCount = new AtomicInteger();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnRefreshTaskDequeuedForTesting(dequeuedTaskCount::incrementAndGet);
                drainMatViewQueue(job);
            }
            Assert.assertEquals(
                    "the range refresh of the dropped view and the invalidation of the views that read it",
                    2,
                    dequeuedTaskCount.get()
            );
            assertNoRangeRefreshLeft(state);
        });
    }

    @Test
    public void testRangeRefreshParkedWhileInvalidationStaysPendingRunsOnceSettled() throws Exception {
        // A read-only node keeps a pending invalidation and wakes nothing for it, as a suspended view does until RESUME
        // WAL. A range refresh that meets the invalidation parks its range without taking the view lock, so it does not
        // cycle with the INVALIDATE, and the queue drains. Once the INVALIDATE runs again on a writable node, the
        // release of the view lock that settles the invalidation enqueues the range refresh.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createFullRefreshedAutoPriceViewFixture();
            final MatViewState state = fixture.state();

            dropViewDayAndQueueRangeRefresh();
            publishCoveredInvalidation(fixture.viewToken(), state);
            final AtomicInteger dequeuedTaskCount = new AtomicInteger();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnRefreshTaskDequeuedForTesting(dequeuedTaskCount::incrementAndGet);
                isReadOnly.set(true);
                try {
                    drainMatViewQueue(job);
                } finally {
                    isReadOnly.set(false);
                }
                Assert.assertEquals("the stopped range refresh and the INVALIDATE", 2, dequeuedTaskCount.get());
                Assert.assertTrue("the read-only node keeps the invalidation", state.hasPendingInvalidationReason());
                Assert.assertTrue("the refresh queue must be empty", engine.getMatViewStateStore().isRefreshQueueEmpty());
                Assert.assertEquals("the range refresh waits parked", 1, state.getParkedRangeRefreshCountForTesting());

                // the INVALIDATE again, as a promote delivers a kept invalidation
                publishCoveredInvalidation(fixture.viewToken(), state);
                drainMatViewQueue(job);
            }
            Assert.assertEquals("then the INVALIDATE and the range refresh", 4, dequeuedTaskCount.get());
            assertRangeRefreshedAfterSettledInvalidation(state);
        });
    }

    @Test
    public void testRangeRefreshRechecksViewStateUnderLock() throws Exception {
        // A range refresh reads the view's state before it takes the lock and again once it holds it, like an
        // incremental refresh, so it writes nothing into a view invalidated in between.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createManualPriceViewAndDrainFixture();
            final MatViewState state = fixture.state();

            execute("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-09-10' TO '2024-09-11'");
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnBeforeRefreshLockForTesting(() -> state.markAsInvalid("invalidated by the lock holder"));
                drainMatViewQueue(job);
            }
            drainWalQueue();
            Assert.assertTrue("the refresh must leave the invalidated view invalid", state.isInvalid());
            assertQuery("select count() from price_1h").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
        });
    }

    @Test
    public void testRangeRefreshStoppedAtCompileForCoveredInvalidationRunsAfterIt() throws Exception {
        // The invalidation is published when the range refresh is about to compile the view's SQL, which the base's
        // column change made stale in the view's cached plan, and the range refresh stops before the compile. The
        // release of the view lock wakes the INVALIDATE, which consumes the invalidation the view's last FULL refresh
        // covers, and enqueues the range refresh after it, which rebuilds the day.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createFullRefreshedAutoPriceViewFixture();
            final MatViewState state = fixture.state();

            execute("ALTER TABLE base_price ADD COLUMN extra INT");
            drainWalAndMatViewQueues();
            dropViewDayAndQueueRangeRefresh();
            final AtomicBoolean isPublished = new AtomicBoolean();
            final AtomicInteger dequeuedTaskCount = new AtomicInteger();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnRefreshTaskDequeuedForTesting(dequeuedTaskCount::incrementAndGet);
                job.setOnBeforeCompileForTesting(() -> {
                    if (isPublished.compareAndSet(false, true)) {
                        publishCoveredInvalidation(fixture.viewToken(), state);
                    }
                });
                drainMatViewQueue(job);
            }
            Assert.assertTrue("the range refresh must reach the compile", isPublished.get());
            Assert.assertEquals(
                    "the stopped range refresh, the INVALIDATE, the one its release woke and the range refresh again",
                    4,
                    dequeuedTaskCount.get()
            );
            assertRangeRefreshedAfterSettledInvalidation(state);
        });
    }

    @Test
    public void testRangeRefreshStoppedAtReaderForCoveredInvalidationRunsAfterIt() throws Exception {
        // The invalidation is published while the range refresh holds the view lock, before it opens its base reader,
        // which then stops the range refresh. The release of the view lock wakes the INVALIDATE, which consumes the
        // invalidation the view's last FULL refresh covers, and enqueues the range refresh after it, which rebuilds the
        // day.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createFullRefreshedAutoPriceViewFixture();
            final MatViewState state = fixture.state();

            dropViewDayAndQueueRangeRefresh();
            final AtomicBoolean isPublished = new AtomicBoolean();
            final AtomicInteger dequeuedTaskCount = new AtomicInteger();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnRefreshTaskDequeuedForTesting(dequeuedTaskCount::incrementAndGet);
                job.setOnHoldingLockForTesting(() -> {
                    if (isPublished.compareAndSet(false, true)) {
                        publishCoveredInvalidation(fixture.viewToken(), state);
                    }
                });
                drainMatViewQueue(job);
            }
            Assert.assertTrue("the range refresh must take the lock", isPublished.get());
            Assert.assertEquals(
                    "the stopped range refresh, the INVALIDATE, the one its release woke and the range refresh again",
                    4,
                    dequeuedTaskCount.get()
            );
            assertRangeRefreshedAfterSettledInvalidation(state);
        });
    }

    @Test
    public void testRangeRefreshStoppedAtRecheckForCoveredInvalidationRunsAfterIt() throws Exception {
        // The invalidation is published between the range refresh's first read of the view's state and the lock, so the
        // re-check under the lock stops the range refresh. The release of the view lock wakes the INVALIDATE, which
        // consumes the invalidation the view's last FULL refresh covers, and enqueues the range refresh after it, which
        // rebuilds the day.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createFullRefreshedAutoPriceViewFixture();
            final MatViewState state = fixture.state();

            dropViewDayAndQueueRangeRefresh();
            final AtomicBoolean isPublished = new AtomicBoolean();
            final AtomicInteger dequeuedTaskCount = new AtomicInteger();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnRefreshTaskDequeuedForTesting(dequeuedTaskCount::incrementAndGet);
                job.setOnBeforeRefreshLockForTesting(() -> {
                    if (isPublished.compareAndSet(false, true)) {
                        publishCoveredInvalidation(fixture.viewToken(), state);
                    }
                });
                drainMatViewQueue(job);
            }
            Assert.assertTrue("the range refresh must reach the lock", isPublished.get());
            Assert.assertEquals(
                    "the stopped range refresh, the INVALIDATE, the one its release woke and the range refresh again",
                    4,
                    dequeuedTaskCount.get()
            );
            assertRangeRefreshedAfterSettledInvalidation(state);
        });
    }

    @Test
    public void testRangeRefreshThatFailsParksNothing() throws Exception {
        // A user's range refresh whose compile of the view's SQL fails, after the base table dropped a column the SQL
        // reads, ends with its error, which tells the user to rerun it. It parks no range, since no invalidation
        // stopped it.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();
            final MatViewState state = fixture.state();

            execute("ALTER TABLE base_price DROP COLUMN price");
            drainWalAndMatViewQueues();
            execute("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-09-10' TO '2024-09-11'");
            final AtomicInteger dequeuedTaskCount = new AtomicInteger();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnRefreshTaskDequeuedForTesting(dequeuedTaskCount::incrementAndGet);
                drainMatViewQueue(job);
            }
            Assert.assertEquals("the failed range refresh", 1, dequeuedTaskCount.get());
            assertNoRangeRefreshLeft(state);
            Assert.assertFalse(state.isInvalid());
            // the error of the compile of the view's SQL, at its first reference to price
            final int pricePosition = "SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h".indexOf("price");
            Assert.assertEquals("[" + pricePosition + "]: Invalid column: price", state.getLastRefreshError());
        });
    }

    @Test
    public void testRangeRefreshWakeQueueGrowthFailureKeepsUndeliveredRangeParked() throws Exception {
        // A release of the view lock whose enqueue of a parked range refresh fails, as when the queue cannot grow, keeps
        // the ranges it did not deliver parked, logs the failure and does not throw. The release of the range refresh
        // that it delivered delivers the rest.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createFullRefreshedAutoPriceViewFixture();
            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();
            final MatViewStateStore store = engine.getMatViewStateStore();

            dropViewDayAndQueueRangeRefresh();
            execute("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-09-10T12:00' TO '2024-09-10T13:00'");
            state.markAsPendingInvalidationForTesting("covered invalidation", engine.verifyTableName("base_price"), 1, false);
            final AtomicInteger dequeuedTaskCount = new AtomicInteger();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnRefreshTaskDequeuedForTesting(dequeuedTaskCount::incrementAndGet);
                drainMatViewQueue(job);
                Assert.assertEquals("both range refreshes stop", 2, dequeuedTaskCount.get());
                Assert.assertEquals("both range refreshes park", 2, state.getParkedRangeRefreshCountForTesting());

                // settles the invalidation and releases the lock through a store that fails the second enqueue
                Assert.assertTrue(state.tryLock());
                state.clearPendingInvalidationForTesting();
                MatViewRefreshJob.finalizeAndUnlock(engine, new FailSecondRangeRefreshStateStore(store), viewToken, state, false);
                Assert.assertEquals("the failed enqueue keeps its range parked", 1, state.getParkedRangeRefreshCountForTesting());
                Assert.assertFalse("the release delivers the first range", store.isRefreshQueueEmpty());

                drainMatViewQueue(job);
            }
            Assert.assertEquals("then both range refreshes run", 4, dequeuedTaskCount.get());
            assertRangeRefreshedAfterSettledInvalidation(state);
        });
    }

    @Test
    public void testReadOnlyDeferralAtInvalidateViewRecordsReason() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            // Deliver an INVALIDATE on a read-only engine: invalidateView's top read-only branch must defer
            // carrying the reason, not the no-reason reschedule sentinel. The difference decides whether a
            // post-promote finalize can ever mint this deferral: finalize treats a null reason as a
            // full-refresh reschedule and never mints from it, so a sentinel here would strand the view
            // valid-but-stale after the promote instead of retrying the invalidation.
            isReadOnly.set(true);
            try {
                engine.getMatViewStateStore().enqueueInvalidate(viewToken, "update operation");
                drainMatViewQueue(engine);
            } finally {
                isReadOnly.set(false);
            }

            Assert.assertTrue("the read-only delivery must defer", state.isPendingInvalidation());
            Assert.assertEquals("the read-only deferral must record the invalidation reason",
                    "update operation", state.getPendingInvalidationReason());
            Assert.assertFalse("the deferral alone must not mint", state.isInvalid());

            // The deferral is in-memory only: the view is still valid on disk.
            assertPriceViewValid();
        });
    }

    @Test
    public void testReadOnlyEngineLeavesDeferredInvalidationUntouched() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            // Baseline: the view refreshed and is valid.
            assertPriceViewValid();

            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            // Pins the post-release handoff's read-only skip of the marker wake. Model a lock-holder completing
            // while the node is read-only with a deferral parked on the view: hold the latch as a refresh
            // would, mark the view pending (the marker a losing concurrent invalidateView left), flip the
            // engine read-only (a demote landing mid-hold), then route the unlock through finalizeAndUnlock --
            // the shared tail every holder uses. finalize must skip the marker wake: leave the marker for the
            // promote-time rebuild from disk and re-enqueue no INVALIDATE (a re-enqueue would self-feed the
            // demote quiesce drain). The incremental wake still runs, but no refresh left a request here.
            //
            // The read-only branch is read in isolation on purpose. Draining a real refresh under read-only
            // would let invalidateView's own read-only defer re-set the marker and swallow the re-enqueued
            // task, so the frozen-pending end state is identical whether or not finalize skips -- it cannot
            // witness the branch. Reading finalizeAndUnlock directly, before any re-enqueue is processed,
            // does: with the clause present nothing is queued; without it finalize would enqueue a
            // force=true INVALIDATE and still retain the marker for the drain-time invalidateView to
            // consume when it mints invalid state -- finalize itself never clears the marker on any branch.
            Assert.assertTrue(state.tryLock());
            try {
                state.markAsPendingInvalidation("update operation");
                isReadOnly.set(true);
                try {
                    MatViewRefreshJob.finalizeAndUnlock(engine, engine.getMatViewStateStore(), viewToken, state, false);
                } finally {
                    isReadOnly.set(false);
                }
            } finally {
                if (state.isLocked()) {
                    state.unlock();
                }
            }

            // finalize never clears the marker on any branch; this assert only pins marker-retention-
            // until-drain, which would hold whether or not the isReadOnlyMode clause fired. The
            // post-drain view_status check below is the load-bearing oracle: it is what actually proves
            // the clause suppressed the enqueue.
            Assert.assertTrue("read-only finalize must leave the deferral marker set", state.isPendingInvalidation());
            Assert.assertEquals("update operation", state.getPendingInvalidationReason());

            // Proof that finalize queued nothing: back in read-write mode, a full drain mints no invalidation
            // and the view stays valid on disk. Were the branch absent, finalize's re-enqueued force=true
            // INVALIDATE would mint here and flip the view to invalid.
            drainMatViewQueue(engine);
            drainWalQueue();
            assertPriceViewValid();

            // Leave the view clean for teardown.
            state.markAsValid();
        });
    }

    @Test
    public void testReadOnlyRefusalOfPeriodOnlyCommitKeepsStateAndCache() throws Exception {
        assertMemoryLeak(() -> {
            // A TIMER period view whose cache holds the range of a base UPDATE of 2024-01-01. The node turns read-only
            // while the period timer's refresh of 2024-01-02, a day the base holds no partition of, holds the view
            // lock, so the commit fence refuses the view state event that would commit the period. The refusal is a
            // deferral: the view stays valid, with its period, its cache and its WAL as they were. Once the node is
            // writable again, the period refresh commits its period and keeps the cache, which the next incremental
            // refresh recomputes.
            currentMicros = parseFloorPartialTimestamp("2024-01-01T00:00:00.000000Z");
            execute("CREATE TABLE base (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH EVERY 1h PERIOD (LENGTH 1d) AS (" +
                    "SELECT ts, sym, last(price) AS price FROM base SAMPLE BY 1h" +
                    ") PARTITION BY DAY");
            execute("INSERT INTO base VALUES ('a', 1.0, '2024-01-01T00:10:00.000000Z'), ('b', 2.0, '2024-01-01T05:10:00.000000Z')");
            drainWalQueue();
            final MatViewFixture fixture = resolvePriceViewFixture();
            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();
            final MatViewStateStore store = engine.getMatViewStateStore();
            currentMicros = parseFloorPartialTimestamp("2024-01-02T12:00:00.000000Z");
            store.enqueueIncrementalRefresh(viewToken);
            drainWalAndMatViewQueues();
            currentMicros = parseFloorPartialTimestamp("2024-01-02T23:45:00.000000Z");
            execute("UPDATE base SET price = price * 10 WHERE ts IN '2024-01-01'");
            drainWalAndMatViewQueues();
            final LongList updatedDay = new LongList();
            updatedDay.add(parseFloorPartialTimestamp("2024-01-01T00:00:00.000000Z"));
            updatedDay.add(parseFloorPartialTimestamp("2024-01-01T23:59:59.999999Z"));
            assertPeriodAndCache(viewToken, state, "2024-01-02T00:00:00.000000Z", updatedDay);

            final long viewSeqTxn = engine.getTableSequencerAPI().lastTxn(viewToken);
            currentMicros = parseFloorPartialTimestamp("2024-01-03T00:00:00.000000Z");
            final long periodHi = currentMicros - 1;
            final AtomicBoolean hasFired = new AtomicBoolean();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnHoldingLockForTesting(() -> {
                    if (hasFired.compareAndSet(false, true)) {
                        isReadOnly.set(true);
                    }
                });
                store.enqueueRangeRefresh(viewToken, Numbers.LONG_NULL, periodHi);
                drainMatViewQueue(job);
            } finally {
                isReadOnly.set(false);
            }
            drainWalQueue();
            Assert.assertTrue("the seam must have fired during the hold", hasFired.get());
            Assert.assertFalse("a read-only refusal must not invalidate the view", state.isInvalid());
            Assert.assertFalse(state.isLocked());
            Assert.assertEquals("the refused refresh must write nothing", viewSeqTxn, engine.getTableSequencerAPI().lastTxn(viewToken));
            assertPeriodAndCache(viewToken, state, "2024-01-02T00:00:00.000000Z", updatedDay);
            Assert.assertTrue("a read-only node must not re-queue the refused refresh", store.isRefreshQueueEmpty());

            store.enqueueRangeRefresh(viewToken, Numbers.LONG_NULL, periodHi);
            drainWalAndMatViewQueues();
            Assert.assertEquals(viewSeqTxn + 1, engine.getTableSequencerAPI().lastTxn(viewToken));
            assertPeriodAndCache(viewToken, state, "2024-01-03T00:00:00.000000Z", updatedDay);

            currentMicros = parseFloorPartialTimestamp("2024-01-03T00:30:00.000000Z");
            store.enqueueIncrementalRefresh(viewToken);
            drainWalAndMatViewQueues();
            assertQuery("price_1h ORDER BY ts, sym").timestamp("ts").noLeakCheck().expectSize().returns("""
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t10.0
                    2024-01-01T05:00:00.000000Z\tb\t20.0
                    """);
            assertQuery("SELECT view_name, view_status FROM materialized_views()")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("view_name\tview_status\nprice_1h\tvalid\n");
        });
    }

    @Test
    public void testReenqueuePendingOnResumeIgnoresBaseTableToken() throws Exception {
        assertMemoryLeak(() -> {
            createAutoPriceViewFixture();

            // Every base-table RESUME WAL routes through reenqueuePendingOnResume with the BASE
            // token, which has no view state. The call must be a silent no-op.
            final TableToken baseToken = engine.getTableTokenIfExists("base_price");
            Assert.assertNotNull(baseToken);
            engine.getMatViewStateStore().reenqueuePendingOnResume(baseToken);

            final MatViewRefreshTask task = new MatViewRefreshTask();
            Assert.assertFalse(
                    "a base-table resume must not enqueue view work",
                    engine.getMatViewStateStore().tryDequeueRefreshTask(task)
            );
        });
    }

    @Test
    public void testReenqueuePendingOnResumeSkipsStillSuspendedView() throws Exception {
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            // Park a reason marker, hard-suspend the view, then call the redelivery entry point
            // directly. While writes stay denied the redelivery must keep the marker parked:
            // enqueueing would bounce the task off the write-denied gate and consume it.
            Assert.assertTrue(state.tryLock());
            try {
                state.markAsPendingInvalidation("update operation");
            } finally {
                state.unlock();
            }
            execute("ALTER MATERIALIZED VIEW price_1h SUSPEND WAL");
            engine.getMatViewStateStore().reenqueuePendingOnResume(viewToken);

            Assert.assertTrue("a still-suspended view must keep its marker parked", state.isPendingInvalidation());
            final MatViewRefreshTask task = new MatViewRefreshTask();
            Assert.assertFalse(engine.getMatViewStateStore().tryDequeueRefreshTask(task));

            // Leave the fixture consistent for teardown.
            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
            drainMatViewQueue(engine);
            drainWalQueue();
        });
    }

    @Test
    public void testRefreshHoldingLockFinalizesDeferredInvalidation() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            // Baseline: the view refreshed and is valid.
            assertPriceViewValid();

            final MatViewState state = fixture.state();
            final long refreshSeqBefore = state.getRefreshSeq();

            // A concurrent apply-time INVALIDATE deferring mid-refresh: the seam fires once, while the
            // refresh holds the view lock, and marks the view pending (the marker half of a losing
            // invalidateView's defer; the paired re-enqueued task is exercised in
            // testRefreshHoldingLockFinalizesDeferredInvalidationWithQueuedTask).
            final AtomicBoolean hasFired = new AtomicBoolean();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnHoldingLockForTesting(() -> {
                    if (hasFired.compareAndSet(false, true)) {
                        state.markAsPendingInvalidation("update operation");
                    }
                });

                // A base write triggers an incremental refresh of the view; the seam marks it pending
                // mid-refresh, and the refresh completion must finalize that deferred invalidation.
                execute("insert into base_price (sym, price, ts) values('gbpusd', 1.500, '2024-09-10T14:00')");
                drainWalQueue();
                drainMatViewQueue(job);
                drainWalQueue();
            }

            Assert.assertTrue("the seam must have fired during a refresh", hasFired.get());
            // finalizeAndUnlock passes shouldIncrementRefreshSeq=true on data-refresh paths; MatViewTimerJob
            // reads the seq to skip refreshes made redundant by the one that just ran.
            Assert.assertTrue("a data refresh must bump the refresh seq through finalizeAndUnlock",
                    state.getRefreshSeq() > refreshSeqBefore);

            // The deferred invalidation must be finalized: the view ends invalid (not valid-with-stale),
            // carrying the deferral's reason.
            assertQuery("select view_name, base_table_name, view_status, invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status\tinvalidation_reason
                            price_1h\tbase_price\tinvalid\tupdate operation
                            """);
        });
    }

    @Test
    public void testRefreshHoldingLockFinalizesDeferredInvalidationWithQueuedTask() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            // Model a pending owner plus an already-queued duplicate. The holder's handoff retains the marker,
            // and whichever delivery acquires the latch first persists the invalid state and clears ownership.
            final AtomicBoolean hasFired = new AtomicBoolean();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnHoldingLockForTesting(() -> {
                    if (hasFired.compareAndSet(false, true)) {
                        state.markAsPendingInvalidation("update operation");
                        engine.getMatViewStateStore().enqueueInvalidate(viewToken, "update operation");
                    }
                });

                execute("insert into base_price (sym, price, ts) values('gbpusd', 1.500, '2024-09-10T14:00')");
                drainWalQueue();
                drainMatViewQueue(job);
                drainWalQueue();
            }

            Assert.assertTrue("the seam must have fired during a refresh", hasFired.get());

            assertQuery("select view_name, base_table_name, view_status, invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status\tinvalidation_reason
                            price_1h\tbase_price\tinvalid\tupdate operation
                            """);
        });
    }

    @Test
    public void testRefreshIntervalsUpdateRechecksViewStateUnderLock() throws Exception {
        // A refresh-intervals update reads the view's state before it takes the lock and again once it holds
        // it, so it persists nothing for a view invalidated in between.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createManualPriceViewAndDrainFixture();
            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();

            execute("INSERT INTO base_price (sym, price, ts) VALUES ('gbpusd', 1.5, '2024-09-10T13:01')");
            drainWalAndMatViewQueues();
            final long refreshIntervalsBaseTxn = state.getRefreshIntervalsBaseTxn();

            engine.getMatViewStateStore().enqueueUpdateRefreshIntervals(viewToken);
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnBeforeRefreshLockForTesting(() -> state.markAsInvalid("invalidated by the lock holder"));
                drainMatViewQueue(job);
            }
            Assert.assertTrue("the update must leave the invalidated view invalid", state.isInvalid());
            Assert.assertEquals("the update must not run for the invalidated view", refreshIntervalsBaseTxn, state.getRefreshIntervalsBaseTxn());
        });
    }

    @Test
    public void testRenameDuringFullRefreshRedeliversOwnerExactlyOnce() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();
            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            engineFullRefreshEnqueues.set(0);
            engine.getMatViewStateStore().enqueueFullRefresh(viewToken, null);
            Assert.assertEquals(1, engineFullRefreshEnqueues.get());

            // Rename the view before the job dequeues: the dequeued task carries a stale token,
            // the refresh path throws table-does-not-exist, and handleErrorRetryRefresh's rename
            // branch re-enqueues the task's owner for the updated token. That re-enqueue is the
            // single authoritative redelivery; the finalize owner wake must be suppressed.
            // RENAME TABLE is rejected for materialized views via SQL (checkMatViewModification),
            // so this uses the storage-level rename mechanism instead, same as
            // MatViewTest#testMatViewTableRename.
            final TableToken renamedToken = viewToken.renamed("price_1h_renamed");
            engine.applyTableRename(viewToken, renamedToken);

            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                drainMatViewQueue(job);
                drainWalQueue();
                drainMatViewQueue(job);
                drainWalQueue();
            }

            Assert.assertEquals(
                    "the rename redelivery must be the only extra FULL enqueue; 3 means the finalize owner wake duplicated it",
                    2,
                    engineFullRefreshEnqueues.get()
            );
            Assert.assertFalse(
                    "the redelivered FULL must consume its owner",
                    state.hasPendingFullRefreshOwnerForTesting()
            );
            assertQuery("select view_name, view_status from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_status
                            price_1h_renamed\tvalid
                            """);
        });
    }

    @Test
    public void testResumeWalRedeliversSuspendedInvalidation() throws Exception {
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            final MatViewState state = fixture.state();

            // The real base-table INVALIDATE of a base rename publishes ownership, then the suspended-view gate
            // consumes its only task. RESUME WAL must redeliver that retained owner without relying on another
            // base write.
            execute("ALTER MATERIALIZED VIEW price_1h SUSPEND WAL");
            execute("rename table base_price to base_price2");
            drainWalAndMatViewQueues();

            Assert.assertTrue("the suspended invalidation must retain ownership", state.isPendingInvalidation());
            Assert.assertFalse("the suspended view cannot mint invalid state yet", state.isInvalid());
            Assert.assertEquals("base table is dropped or renamed", state.getPendingInvalidationReason());

            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
            drainWalAndMatViewQueues();

            Assert.assertFalse("resume must drive the retained invalidation to completion", state.isPendingInvalidation());
            assertQuery("select view_name, base_table_name, view_status, invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status\tinvalidation_reason
                            price_1h\tbase_price\tinvalid\tbase table is dropped or renamed
                            """);
        });
    }

    @Test
    public void testResumeWalSwallowsRedeliveryFailureAndRecoversViaRetryFlags() throws Exception {
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();
            final MatViewState state = fixture.state();

            // Suspend, then let a base-table INVALIDATE park its marker (same choreography as
            // testResumeWalRedeliversSuspendedInvalidation).
            execute("ALTER MATERIALIZED VIEW price_1h SUSPEND WAL");
            execute("rename table base_price to base_price2");
            drainWalAndMatViewQueues();
            Assert.assertTrue(state.isPendingInvalidation());
            Assert.assertFalse(state.isInvalid());

            // Arm the one-shot redelivery failure: the store records the facet retry flags and
            // throws, exactly what the impl-level enqueue catch does on queue-growth failure.
            isResumeRedeliveryFailureArmed.set(true);

            // Half 1 of the documented contract: the statement must succeed even though the
            // redelivery enqueue threw after the resume durably committed.
            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");

            Assert.assertFalse("the armed failure must have fired", isResumeRedeliveryFailureArmed.get());
            Assert.assertTrue("the marker must survive the failed redelivery", state.isPendingInvalidation());
            Assert.assertFalse(state.isInvalid());

            // Half 2: the next refresh-job tick claims the retry flags and redelivers.
            drainWalAndMatViewQueues();

            Assert.assertFalse(state.isPendingInvalidation());
            assertQuery("select view_name, base_table_name, view_status, invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status\tinvalidation_reason
                            price_1h\tbase_price\tinvalid\tbase table is dropped or renamed
                            """);
        });
    }

    @Test
    public void testRetryHeapRedrivesRefreshDespiteOwnerOnlyMarker() throws Exception {
        assertMemoryLeak(() -> {
            currentMicros = parseFloorPartialTimestamp("2024-09-10T00:00:00.000000Z");
            final MatViewFixture fixture = createAutoPriceViewFixture();
            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);

            // Model the state a transient busy failure leaves behind: a backoff deadline armed on
            // the state plus a RETRY entry fed to the timer job's heap. The retry heap is the only
            // path that wakes up immediate views, which have no timer of their own.
            final long retryAfterMicros = currentMicros + Micros.MINUTE_MICROS;
            state.scheduleRefreshRetry(retryAfterMicros);
            engine.getMatViewStateStore().notifyRefreshRetry(viewToken, retryAfterMicros);

            // Park an owner-only marker (a deferred REFRESH FULL request; reason facet null).
            // processRefreshRetries keys on hasPendingInvalidationReason(): an owner-only marker
            // must not drop the due retry entry, or an immediate view in busy-backoff stays stale
            // until the next base commit -- the silent-freeze class this PR eliminates.
            state.markAsPendingFullRefreshForTesting();

            engineIncrementalRefreshEnqueues.set(0);
            currentMicros += 2 * Micros.MINUTE_MICROS;
            drainMatViewTimerQueue(timerJob);

            Assert.assertEquals(
                    "the due retry entry must re-drive the incremental refresh exactly once",
                    1,
                    engineIncrementalRefreshEnqueues.get()
            );
            Assert.assertEquals(
                    "the consumed retry must clear the backoff deadline",
                    Numbers.LONG_NULL,
                    state.getRefreshRetryAfterMicros()
            );

            // The re-driven incremental holder's finalize wakes the parked owner; the same drain
            // executes it, consuming the owner. The view ends valid.
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertFalse("the woken FULL must consume the owner", state.hasPendingFullRefreshOwnerForTesting());
            assertPriceViewValid();
        });
    }

    @Test
    public void testSingleViewIncrementalRefreshHoldingLockFinalizesDeferredInvalidation() throws Exception {
        assertHolderFinalizesDeferredInvalidation(
                "update operation",
                token -> engine.getMatViewStateStore().enqueueIncrementalRefresh(token)
        );
    }

    @Test
    public void testStaleFullRefreshHandoffOwnerIsNoOp() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();
            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            // A handoff task carries an owner that terminal cleanup already consumed by the time
            // the task is delivered. The early !isPendingFullRefreshOwner return must make the
            // delivery a no-op: no lock, no truncate, no rebuild.
            state.markAsPendingFullRefreshForTesting();
            final Object owner = state.getPendingFullRefreshOwnerForTesting();
            Assert.assertNotNull(owner);
            final MatViewRefreshTask handoff = new MatViewRefreshTask();
            handoff.matViewToken = viewToken;
            handoff.operation = MatViewRefreshTask.FULL_REFRESH;
            handoff.fullRefreshOwner = owner;
            engine.getMatViewStateStore().reenqueueRefreshTask(handoff);

            // Consume the owner before the delivery (the file helper clears the whole marker).
            clearPendingInvalidation(state);
            Assert.assertFalse(state.hasPendingFullRefreshOwnerForTesting());

            final AtomicBoolean hasPumped = new AtomicBoolean();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnHoldingLockForTesting(() -> hasPumped.set(true));
                drainMatViewQueue(job);
                drainWalQueue();
            }

            Assert.assertFalse("a stale handoff owner must be a no-op (no pump)", hasPumped.get());
            assertPriceViewValid();
        });
    }

    @Test
    public void testStatsResetFinalizesDeferredInvalidation() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            final MatViewState state = fixture.state();

            // A deferral already landed while another holder was active. STATS is the holder that performs
            // the post-release handoff in this test.
            state.markAsPendingInvalidation("update operation");
            Assert.assertTrue(state.isPendingInvalidation());
            Assert.assertFalse(state.isInvalid());

            // REFRESH ... STATS takes the same per-view latch, synchronously on the SQL thread. It is a
            // lock-holder like any refresh: its unlock must finalize the deferral, or the view stays frozen.
            final long refreshSeqBefore = state.getRefreshSeq();
            execute("refresh materialized view price_1h stats");
            // Not a data refresh: the STATS holder passes shouldIncrementRefreshSeq=false, so the seq that
            // MatViewTimerJob reads for refresh dedup must not move.
            Assert.assertEquals("the STATS holder must not bump the refresh seq", refreshSeqBefore, state.getRefreshSeq());
            drainMatViewQueue(engine);
            drainWalQueue();

            assertQuery("select view_name, base_table_name, view_status, invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status\tinvalidation_reason
                            price_1h\tbase_price\tinvalid\tupdate operation
                            """);
        });
    }

    @Test
    public void testStatsResetSwallowsWakeFailureAndRecoversViaRetryFlags() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();
            final MatViewState state = fixture.state();

            // A deferral parked while another holder was active; the STATS holder's finalize will
            // attempt the wake and the armed wrapper will refuse it.
            state.markAsPendingInvalidation("update operation");
            isInvalidateWakeFailureArmed.set(true);

            // The statement must succeed: the stats reset durably completed before the finalize,
            // and the finalize's own catch armed the invalidation retry flag before rethrowing.
            execute("refresh materialized view price_1h stats");
            Assert.assertFalse("the failed wake must not leave the latch held", state.isLocked());

            // The armed flag redelivers the invalidation on the next tick; the drain mints invalid.
            drainMatViewQueue(engine);
            drainWalQueue();
            assertQuery("select view_name, base_table_name, view_status, invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status\tinvalidation_reason
                            price_1h\tbase_price\tinvalid\tupdate operation
                            """);
        });
    }

    @Test
    public void testStickyWriterRefusalBothFacetsRotateBoundedAndRecover() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            // The residual worst case with BOTH facets pending under a sticky refusal: each holder's
            // deferral suppresses only its OWN facet's wake, so the refused INVALIDATE wakes the FULL
            // owner and the refused FULL wakes the INVALIDATE -- a one-task rotation that cannot drain
            // to empty while the refusal holds. This test pins the two properties the rotation does
            // keep: no growth (each dequeue enqueues at most one task; the per-facet counters stay at
            // their expected exact values) and full recovery (once the refusal clears, whichever facet
            // runs next succeeds and the drain converges with both facets delivered).
            final CountingStateStore countingStore = new CountingStateStore(engine.getMatViewStateStore(), true, true, 10, 10);

            walRefusalToken.set(viewToken);
            try (MatViewRefreshJob job = new MatViewRefreshJob(engine, 1, countingStore)) {
                final AtomicInteger dequeueCount = new AtomicInteger();
                job.setOnRefreshTaskDequeuedForTesting(() -> {
                    final int dequeue = dequeueCount.incrementAndGet();
                    // Rotation ledger under the refusal: d1 INV defers (no wake: no owner facet yet),
                    // d2 FULL defers (wakes INV), d3 INV defers (wakes FULL), d4 FULL defers (wakes
                    // INV). The 5th dequeue is the INVALIDATE again; clear the refusal before it
                    // executes so the rotation self-terminates by delivering both facets.
                    if (dequeue == 5) {
                        walRefusalToken.set(null);
                    }
                    Assert.assertTrue("the both-facet rotation must not grow the queue", dequeue <= 8);
                });

                engine.getMatViewStateStore().enqueueInvalidate(viewToken, "both facets witness");
                engine.getMatViewStateStore().enqueueFullRefresh(viewToken);
                drainMatViewQueue(job);

                Assert.assertEquals("each refused FULL pass must wake the invalidation exactly once",
                        2, countingStore.invalidateEnqueues.get());
                Assert.assertEquals("each refused INVALIDATE pass and the final mint must wake the owner exactly once",
                        2, countingStore.fullRefreshEnqueues.get());
            } finally {
                walRefusalToken.set(null);
            }
            // The final FULL waits until the view's WAL applies the invalidation, and the WAL apply redelivers it.
            drainWalAndMatViewQueues();

            Assert.assertFalse("the recovery must consume both facets", state.isPendingInvalidation());
            Assert.assertFalse("the final full refresh must leave the view valid", state.isInvalid());
            assertPriceViewValid();
        });
    }

    @Test
    public void testStickyWriterRefusalDefersFullRefreshWithoutRequeue() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            // The enterprise TOCTOU on the FULL facet: fullRefresh's writer acquire refuses with a
            // read-only authorization error while isReadOnlyMode() still reads false, and the refusal
            // is sticky until a re-promote. The deferral must not redeliver through EITHER channel --
            // the handleErrorRetryRefresh re-enqueue and the finalize owner wake each hand the same
            // drain loop the owner-carrying task it just refused, and together they mint two tasks per
            // refused pass (unbounded queue growth; the drain never converges). The counting store and
            // the dequeue seam bound a regression deterministically instead of hanging the test.
            final CountingStateStore countingStore = new CountingStateStore(engine.getMatViewStateStore(), true, true, 0, 10);

            walRefusalToken.set(viewToken);
            try (MatViewRefreshJob job = new MatViewRefreshJob(engine, 1, countingStore)) {
                final AtomicInteger dequeueCount = new AtomicInteger();
                job.setOnRefreshTaskDequeuedForTesting(() -> Assert.assertEquals(
                        "the refused full refresh must not redeliver its own owner",
                        1,
                        dequeueCount.incrementAndGet()
                ));
                engine.getMatViewStateStore().enqueueFullRefresh(viewToken);
                drainMatViewQueue(job);

                Assert.assertEquals("the refused holder must not wake its own owner", 0, countingStore.fullRefreshEnqueues.get());
                Assert.assertTrue("the refused full refresh must be deferred (owner pending)", state.isPendingInvalidation());
                Assert.assertNull("the deferral must be owner-only (no invalidation reason)", state.getPendingInvalidationReason());
                Assert.assertFalse("a writer refusal must not mark the view invalid", state.isInvalid());
                Assert.assertFalse("the refused holder must release the view latch", state.isLocked());

                // The re-promote: the refusal clears and the retained owner must still be deliverable
                // through the out-of-band redelivery entry point -- the deferral must not have
                // stranded the requested rebuild.
                walRefusalToken.set(null);
                job.setOnRefreshTaskDequeuedForTesting(null);
                engine.getMatViewStateStore().reenqueuePendingOnResume(viewToken);
                drainMatViewQueue(job);
            } finally {
                walRefusalToken.set(null);
            }
            drainWalQueue();

            Assert.assertFalse("the redelivered full refresh must consume the pending owner", state.isPendingInvalidation());
            Assert.assertFalse("the recovered full refresh must leave the view valid", state.isInvalid());
            assertPriceViewValid();
        });
    }

    @Test
    public void testStickyWriterRefusalDefersMidPumpFullRefreshWithoutRequeue() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            // The commit-fence face of the same refusal: the writer acquire succeeds, the refusal lands
            // inside the pump (rethrowReadOnlyRefusal re-throws it to the outer catch), and the deferral
            // must take the same no-requeue path as the acquire face.
            final CountingStateStore countingStore = new CountingStateStore(engine.getMatViewStateStore(), true, true, 0, 10);

            try (MatViewRefreshJob job = new MatViewRefreshJob(engine, 1, countingStore)) {
                final AtomicInteger dequeueCount = new AtomicInteger();
                job.setOnRefreshTaskDequeuedForTesting(() -> Assert.assertEquals(
                        "the refused full refresh must not redeliver its own owner",
                        1,
                        dequeueCount.incrementAndGet()
                ));
                // Sticky: every pass refuses until the seam clears, exactly like the writer chokepoint.
                job.setOnBaseReaderSnapshotForTesting(() -> {
                    throw CairoException.readOnlyAccess();
                });
                engine.getMatViewStateStore().enqueueFullRefresh(viewToken);
                drainMatViewQueue(job);

                Assert.assertEquals("the refused holder must not wake its own owner", 0, countingStore.fullRefreshEnqueues.get());
                Assert.assertTrue("the refused full refresh must be deferred (owner pending)", state.isPendingInvalidation());
                Assert.assertNull("the deferral must be owner-only (no invalidation reason)", state.getPendingInvalidationReason());
                Assert.assertFalse("a mid-pump refusal must not mark the view invalid", state.isInvalid());
                Assert.assertFalse("the refused holder must release the view latch", state.isLocked());

                // The re-promote: redelivery must complete the deferred rebuild.
                job.setOnBaseReaderSnapshotForTesting(null);
                job.setOnRefreshTaskDequeuedForTesting(null);
                engine.getMatViewStateStore().reenqueuePendingOnResume(viewToken);
                drainMatViewQueue(job);
            }
            drainWalQueue();

            Assert.assertFalse("the redelivered full refresh must consume the pending owner", state.isPendingInvalidation());
            Assert.assertFalse("the recovered full refresh must leave the view valid", state.isInvalid());
        });
    }

    @Test
    public void testStickyWriterRefusalDefersWithoutSelfFeeding() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            // The enterprise TOCTOU (MatViewSwitchInvariantsTest#invalidateInnerLoopDefersOnReadOnlyRefusalAndDoesNotSpin):
            // invalidateView's top guard sees a writable node, but the getWalWriter acquire refuses with a
            // read-only authorization error, and the refusal is sticky until a re-promote. The auth-rollback
            // catch must defer once -- retain the marker and return -- not hand finalizeAndUnlock a wake-up
            // that the very next drain pass feeds back into the same refused acquire forever. The counting
            // store bounds that spin: with the self-feed present, every pass re-enqueues the INVALIDATE it
            // just dequeued and the counter trips within the first few iterations instead of hanging the test.
            final CountingStateStore countingStore = new CountingStateStore(engine.getMatViewStateStore(), true, true, 10, 0);

            walRefusalToken.set(viewToken);
            try (MatViewRefreshJob job = new MatViewRefreshJob(engine, 1, countingStore)) {
                engine.getMatViewStateStore().enqueueInvalidate(viewToken, "sticky refusal witness");
                drainMatViewQueue(job);

                Assert.assertEquals("the refused holder must not wake its own marker", 0, countingStore.invalidateEnqueues.get());
                Assert.assertTrue("the refused invalidation must be deferred (pending)", state.isPendingInvalidation());
                Assert.assertFalse("a writer refusal must not mark the view invalid", state.isInvalid());

                // The re-promote: the refusal clears and a redelivery must still mint from the retained
                // marker -- the deferral above must not have stranded the invalidation.
                walRefusalToken.set(null);
                engine.getMatViewStateStore().enqueueInvalidate(viewToken, "post-promote redelivery");
                drainMatViewQueue(job);
            } finally {
                walRefusalToken.set(null);
            }
            drainWalQueue();

            Assert.assertTrue("the redelivered invalidation must mint invalid state", state.isInvalid());
            Assert.assertFalse("the mint must consume the pending marker", state.isPendingInvalidation());
        });
    }

    @Test
    public void testStickyWriterRefusalRecoversViaNextRefreshHoldersFinalize() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            // The enterprise aborted-demote window: the writer chokepoint refuses while the engine
            // still reports writable, the refused FULL defers (owner retained, wake suppressed,
            // nothing re-enqueued), and the store stays alive -- no promote-time rebuild will run.
            walRefusalToken.set(viewToken);
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                engine.getMatViewStateStore().enqueueFullRefresh(viewToken);
                drainMatViewQueue(job);

                Assert.assertTrue("the refused full refresh must be deferred (owner pending)", state.isPendingInvalidation());
                Assert.assertNull("the deferral must be owner-only (no invalidation reason)", state.getPendingInvalidationReason());
                Assert.assertFalse(state.isInvalid());
                Assert.assertFalse(state.isLocked());

                // The refusal clears (the heal path of the aborted role switch). NO explicit
                // redelivery call: recovery must come from ordinary refresh traffic alone. The
                // owner-only marker must not gate the incremental holder off the latch; that
                // holder's post-release finalize is the redelivery channel for the retained owner.
                walRefusalToken.set(null);
                execute("insert into base_price (sym, price, ts) values('gbpusd', 1.423, '2024-09-10T15:00')");
                drainWalQueue();
                drainMatViewQueue(job);
            }
            drainWalQueue();
            drainMatViewQueue(engine);
            drainWalQueue();

            Assert.assertFalse(
                    "ordinary refresh traffic must redeliver and consume the deferred owner",
                    state.isPendingInvalidation()
            );
            Assert.assertFalse(state.isInvalid());
            assertPriceViewValid();
        });
    }

    @Test
    public void testStickyWriterRefusalStillWakesConcurrentPublication() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            // Guards the other half of the identity-keyed suppression: an invalidation that publishes while
            // the refused holder still owns the latch replaces the marker object, so the holder's finalize
            // must wake it (identity mismatch) -- suppression is strictly for the holder's own refused
            // marker. The wake re-delivers, the retry publishes its own marker, refuses, matches identity,
            // and stops: exactly one wake, no self-feed.
            final CountingStateStore countingStore = new CountingStateStore(engine.getMatViewStateStore(), true, true, 10, 0);

            walRefusalToken.set(viewToken);
            try (MatViewRefreshJob job = new MatViewRefreshJob(engine, 1, countingStore)) {
                final AtomicBoolean hasPublishedConcurrently = new AtomicBoolean();
                job.setOnHoldingLockForTesting(() -> {
                    // One-shot: only the first (refused) hold sees a concurrent publication; the woken
                    // retry must run without one so it can suppress its own refused marker and stop.
                    if (hasPublishedConcurrently.compareAndSet(false, true)) {
                        state.markAsPendingInvalidation("concurrent publication");
                    }
                });
                engine.getMatViewStateStore().enqueueInvalidate(viewToken, "sticky refusal witness");
                drainMatViewQueue(job);

                Assert.assertEquals("the concurrent publication must be woken exactly once",
                        1, countingStore.invalidateEnqueues.get());
                Assert.assertTrue("the refused invalidation must be deferred (pending)", state.isPendingInvalidation());
                Assert.assertEquals("the retained marker must carry the concurrent publication's reason",
                        "concurrent publication", state.getPendingInvalidationReason());
                Assert.assertFalse("a writer refusal must not mark the view invalid", state.isInvalid());
            } finally {
                walRefusalToken.set(null);
            }
        });
    }

    @Test
    public void testStickyWriterRefusalStillWakesFullRefreshFacet() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            // A full-refresh owner that publishes onto the marker while the refused holder owns the latch
            // must never be stranded by the suppression: finalizeAndUnlock0 skips only the invalidation
            // facet of the holder's own refused marker. The owner publication replaces the marker object,
            // so the first finalize sees an identity mismatch and wakes the invalidation once (bounded);
            // the woken retry then suppresses its own refused marker. The FULL facet wakes on both passes
            // (each woken task would defer against the refusal without re-enqueueing); the counting store
            // does not delegate them, so no full refresh runs against the armed refusal.
            final CountingStateStore countingStore = new CountingStateStore(engine.getMatViewStateStore(), true, false, 10, 0);

            walRefusalToken.set(viewToken);
            try (MatViewRefreshJob job = new MatViewRefreshJob(engine, 1, countingStore)) {
                final AtomicBoolean hasPublishedFullOwner = new AtomicBoolean();
                job.setOnHoldingLockForTesting(() -> {
                    // One-shot: the FULL owner lands during the first (refused) hold only.
                    if (hasPublishedFullOwner.compareAndSet(false, true)) {
                        state.markAsPendingFullRefreshForTesting();
                    }
                });
                engine.getMatViewStateStore().enqueueInvalidate(viewToken, "sticky refusal witness");
                drainMatViewQueue(job);

                Assert.assertEquals("the owner publication must wake the invalidation exactly once",
                        1, countingStore.invalidateEnqueues.get());
                Assert.assertEquals("both passes must wake the never-suppressed full-refresh facet",
                        2, countingStore.fullRefreshEnqueues.get());
                Assert.assertTrue("the refused invalidation must be deferred (pending)", state.isPendingInvalidation());
                Assert.assertEquals("the retained marker must keep the refused reason",
                        "sticky refusal witness", state.getPendingInvalidationReason());
                Assert.assertFalse("a writer refusal must not mark the view invalid", state.isInvalid());
            } finally {
                walRefusalToken.set(null);
            }
        });
    }

    @Test
    public void testStickyWriterRefusalStillWakesNewerFullOwner() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            // The other half of the owner-identity suppression: a FULL request that publishes while the
            // refused holder owns the latch mints a fresh owner object, so the holder's finalize sees an
            // identity mismatch and must wake it -- suppression is strictly for the holder's own refused
            // owner. The woken retry publishes nothing new, refuses, matches identity, and stops:
            // exactly one wake, no self-feed.
            final CountingStateStore countingStore = new CountingStateStore(engine.getMatViewStateStore(), true, true, 0, 10);

            try (MatViewRefreshJob job = new MatViewRefreshJob(engine, 1, countingStore)) {
                final AtomicBoolean hasPublishedNewerOwner = new AtomicBoolean();
                // The refusal must land AFTER the concurrent publication, so the holder's own refused
                // owner is already stale when its finalize runs. The seam publishes once (mid-hold, the
                // losing-contender shape) and refuses on every pass -- sticky, like the writer chokepoint.
                job.setOnHoldingLockForTesting(() -> {
                    if (hasPublishedNewerOwner.compareAndSet(false, true)) {
                        state.markAsPendingFullRefreshForTesting();
                    }
                    throw CairoException.readOnlyAccess();
                });
                engine.getMatViewStateStore().enqueueFullRefresh(viewToken);
                drainMatViewQueue(job);

                Assert.assertTrue("the test must publish a newer owner mid-hold", hasPublishedNewerOwner.get());
                Assert.assertEquals("the newer owner must be woken exactly once", 1, countingStore.fullRefreshEnqueues.get());
                Assert.assertTrue("the refused full refresh must stay deferred (owner pending)", state.isPendingInvalidation());
                Assert.assertNull("the deferral must be owner-only (no invalidation reason)", state.getPendingInvalidationReason());
                Assert.assertFalse("a writer refusal must not mark the view invalid", state.isInvalid());

                // The re-promote: the retained owner must still complete through redelivery.
                job.setOnHoldingLockForTesting(null);
                engine.getMatViewStateStore().reenqueuePendingOnResume(viewToken);
                drainMatViewQueue(job);
            }
            drainWalQueue();

            Assert.assertFalse("the redelivered full refresh must consume the pending owner", state.isPendingInvalidation());
            Assert.assertFalse("the recovered full refresh must leave the view valid", state.isInvalid());
        });
    }

    @Test
    public void testStoreFullRefreshAppendFailureArmsRetryFlag() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();
            final MatViewState state = fixture.state();
            final MatViewStateStoreImpl impl = resolveStateStoreImpl();

            // A parked owner whose redelivery enqueue fails at the real queue append: the impl's
            // own catch must arm the FULL retry flag so the next tick's scan redelivers it.
            state.markAsPendingFullRefreshForTesting();
            final Object owner = state.getPendingFullRefreshOwnerForTesting();
            Assert.assertNotNull(owner);

            impl.setOnTaskQueueAppendForTesting(oneShotOom("test task queue append failure"));
            try {
                try {
                    impl.enqueueFullRefresh(fixture.viewToken(), owner);
                    Assert.fail("the queue append failure must propagate");
                } catch (OutOfMemoryError expected) {
                    TestUtils.assertContains(expected.getMessage(), "test task queue append failure");
                }
            } finally {
                impl.setOnTaskQueueAppendForTesting(null);
            }

            // The armed flag redelivers the owner on the next job tick; the drain executes it.
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertFalse("the redelivered FULL must consume the owner", state.hasPendingFullRefreshOwnerForTesting());
            assertPriceViewValid();
        });
    }

    @Test
    public void testStoreIncrementalRefreshReenqueueFailureArmsRetryFlag() throws Exception {
        // A lock holder's release enqueues one incremental refresh for every refresh that lost the lock
        // during its hold. When that task has to go back on the queue and the append fails, the store's own
        // catch arms the incremental retry flag, so the next tick's scan delivers the refresh.
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createManualPriceViewAndDrainFixture();
            final MatViewStateStoreImpl impl = resolveStateStoreImpl();

            final MatViewRefreshTask task = new MatViewRefreshTask();
            impl.enqueueIncrementalRefresh(fixture.viewToken());
            Assert.assertTrue(impl.tryDequeueRefreshTask(task));
            Assert.assertEquals(MatViewRefreshTask.INCREMENTAL_REFRESH, task.operation);

            impl.setOnTaskQueueAppendForTesting(oneShotOom("test incremental reenqueue failure"));
            try {
                try {
                    impl.reenqueueRefreshTask(task);
                    Assert.fail("the queue append failure must propagate");
                } catch (OutOfMemoryError expected) {
                    TestUtils.assertContains(expected.getMessage(), "test incremental reenqueue failure");
                }
            } finally {
                impl.setOnTaskQueueAppendForTesting(null);
            }
            Assert.assertTrue("the failed re-enqueue must not reach the queue", impl.isRefreshQueueEmpty());

            // The armed flag redelivers the refresh on the next job tick; the drain builds the deferred view.
            drainMatViewQueue(engine);
            drainWalQueue();
            assertQuery("price_1h order by sym, ts").expectSize().noLeakCheck().returns("""
                    sym\tprice\tts
                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testStoreInvalidateAppendFailureArmsRetryFlag() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();
            final MatViewState state = fixture.state();
            final MatViewStateStoreImpl impl = resolveStateStoreImpl();

            // The reason marker parks first (publish-before-enqueue, as invalidateView orders it),
            // so the armed retry flag has a facet to redeliver.
            state.markAsPendingInvalidation("store invalidate append failure witness");

            impl.setOnTaskQueueAppendForTesting(oneShotOom("test invalidate append failure"));
            try {
                try {
                    impl.enqueueInvalidate(fixture.viewToken(), "store invalidate append failure witness");
                    Assert.fail("the queue append failure must propagate");
                } catch (OutOfMemoryError expected) {
                    TestUtils.assertContains(expected.getMessage(), "test invalidate append failure");
                }
            } finally {
                impl.setOnTaskQueueAppendForTesting(null);
            }

            // The armed flag redelivers the invalidation on the next tick; the drain mints invalid.
            drainMatViewQueue(engine);
            drainWalQueue();
            assertQuery("select view_name, base_table_name, view_status, invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status\tinvalidation_reason
                            price_1h\tbase_price\tinvalid\tstore invalidate append failure witness
                            """);
        });
    }

    @Test
    public void testStoreMidScanAppendFailureRestoresUnclaimedFlags() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();
            final MatViewState state = fixture.state();
            final MatViewStateStoreImpl impl = resolveStateStoreImpl();

            // Arm BOTH facets, then make the scan's own INVALIDATION enqueue -- the first facet
            // the loop attempts -- fail at the queue append before FULL_REFRESH is ever reached.
            // A single-facet setup cannot isolate this catch: enqueueInvalidate0 and the owner
            // overload of enqueueFullRefresh each carry their own catch that re-arms the one
            // facet whose enqueue they call, so with only one facet armed the per-state catch's
            // restore is redundant and its removal is unobservable. Arming both, with the
            // failure landing on the first, leaves the second facet's flag genuinely unclaimed:
            // no facet-specific catch ever touches it, so only the per-state catch here can
            // restore it and re-arm the store-wide signal for a later scan to redeliver it.
            state.markAsPendingInvalidation("mid-scan append failure witness");
            state.markAsPendingFullRefreshForTesting();
            final Object owner = state.getPendingFullRefreshOwnerForTesting();
            Assert.assertNotNull(owner);
            impl.requestPendingInvalidationReenqueue(state);
            impl.requestPendingFullRefreshReenqueue(state);
            impl.setOnTaskQueueAppendForTesting(oneShotOom("test mid-scan append failure"));
            try {
                try {
                    impl.reenqueueFailedPendingTasks();
                    Assert.fail("the mid-scan append failure must propagate");
                } catch (OutOfMemoryError expected) {
                    TestUtils.assertContains(expected.getMessage(), "test mid-scan append failure");
                }
            } finally {
                impl.setOnTaskQueueAppendForTesting(null);
            }

            // Drive the retry scan directly, seam disarmed, and inspect the raw queue it fills --
            // NOT a job drain. A job drain would lock/unlock the view to apply the invalidation
            // task, and that unlock's finalizeAndUnlock handoff independently re-reads the marker
            // and wakes whatever it still holds, including the FULL_REFRESH owner, regardless of
            // whether this scan's own retry flag survived. That would mask the mutation this test
            // exists to catch. Only a raw dequeue, before any task is applied, isolates the scan's
            // own per-state catch.
            impl.reenqueueFailedPendingTasks();
            final ObjList<MatViewRefreshTask> drained = new ObjList<>();
            MatViewRefreshTask task = new MatViewRefreshTask();
            while (impl.tryDequeueRefreshTask(task)) {
                drained.add(task);
                task = new MatViewRefreshTask();
            }
            boolean hasInvalidateTask = false;
            boolean hasFullTaskWithOwner = false;
            for (int i = 0, n = drained.size(); i < n; i++) {
                final MatViewRefreshTask t = drained.getQuick(i);
                if (t.operation == MatViewRefreshTask.INVALIDATE) {
                    hasInvalidateTask = true;
                } else if (t.operation == MatViewRefreshTask.FULL_REFRESH && t.fullRefreshOwner == owner) {
                    hasFullTaskWithOwner = true;
                }
            }
            Assert.assertTrue("the redelivered scan must include the invalidation facet", hasInvalidateTask);
            Assert.assertTrue("the per-state catch must have restored the unclaimed FULL facet", hasFullTaskWithOwner);

            // Put the redelivered tasks back and let a real drain recover end-to-end: the
            // invalidation mints invalid first, then the redelivered FULL performs invalid-view
            // recovery, so the view ends up valid, mirroring how
            // testFinalizeBothFacetsInvalidationWakeFailureArmsBothRetryFlags's two-facet
            // recovery resolves.
            for (int i = 0, n = drained.size(); i < n; i++) {
                impl.reenqueueRefreshTask(drained.getQuick(i));
            }
            drainMatViewQueue(engine);
            drainWalQueue();
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertFalse("recovery must consume both facets", state.isPendingInvalidation());
            Assert.assertFalse("recovery must end valid", state.isInvalid());
            assertPriceViewValid();
        });
    }

    @Test
    public void testStorePutBackAppendFailureArmsRetryFlags() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();
            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();
            final MatViewStateStoreImpl impl = resolveStateStoreImpl();

            // Phase 1: FULL put-back fails at the real append. The impl's catch keys on the task
            // operation and owner to arm the FULL retry flag.
            state.markAsPendingFullRefreshForTesting();
            final Object owner = state.getPendingFullRefreshOwnerForTesting();
            final MatViewRefreshTask fullPutBack = new MatViewRefreshTask();
            fullPutBack.matViewToken = viewToken;
            fullPutBack.operation = MatViewRefreshTask.FULL_REFRESH;
            fullPutBack.fullRefreshOwner = owner;
            impl.setOnTaskQueueAppendForTesting(oneShotOom("test full put-back append failure"));
            try {
                try {
                    impl.reenqueueRefreshTask(fullPutBack);
                    Assert.fail("the queue append failure must propagate");
                } catch (OutOfMemoryError expected) {
                    TestUtils.assertContains(expected.getMessage(), "test full put-back append failure");
                }
            } finally {
                impl.setOnTaskQueueAppendForTesting(null);
            }
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertFalse("the redelivered FULL must consume the owner", state.hasPendingFullRefreshOwnerForTesting());
            Assert.assertFalse(state.isInvalid());

            // Phase 2: INVALIDATE put-back fails at the real append. The catch arms the
            // invalidation retry flag; the parked reason marker is what the scan redelivers.
            state.markAsPendingInvalidation("put-back append failure witness");
            final MatViewRefreshTask invalidatePutBack = new MatViewRefreshTask();
            invalidatePutBack.matViewToken = viewToken;
            invalidatePutBack.operation = MatViewRefreshTask.INVALIDATE;
            invalidatePutBack.invalidationReason = "put-back append failure witness";
            impl.setOnTaskQueueAppendForTesting(oneShotOom("test invalidate put-back append failure"));
            try {
                try {
                    impl.reenqueueRefreshTask(invalidatePutBack);
                    Assert.fail("the queue append failure must propagate");
                } catch (OutOfMemoryError expected) {
                    TestUtils.assertContains(expected.getMessage(), "test invalidate put-back append failure");
                }
            } finally {
                impl.setOnTaskQueueAppendForTesting(null);
            }
            drainMatViewQueue(engine);
            drainWalQueue();
            assertQuery("select view_name, base_table_name, view_status, invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tbase_table_name\tview_status\tinvalidation_reason
                            price_1h\tbase_price\tinvalid\tput-back append failure witness
                            """);
        });
    }

    @Test
    public void testSuspendedFullRefreshRetainsOwnerAndRedeliversOnResume() throws Exception {
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            execute("ALTER MATERIALIZED VIEW price_1h SUSPEND WAL");
            engine.getMatViewStateStore().enqueueFullRefresh(viewToken);
            drainMatViewQueue(engine);

            // The suspended exit must park the request as a pending owner facet. The pre-fix code
            // consumed the ownerless task before the owner mint, so RESUME WAL had nothing to
            // redeliver and the user's REFRESH FULL vanished silently.
            Assert.assertTrue("a suspended REFRESH FULL must park its owner on the marker", state.isPendingInvalidation());
            Assert.assertNull("the parked facet must be owner-only", state.getPendingInvalidationReason());
            Assert.assertFalse(state.isInvalid());
            Assert.assertFalse(state.isLocked());

            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
            drainMatViewQueue(engine);
            drainWalQueue();

            Assert.assertFalse("RESUME WAL must redeliver and consume the parked owner", state.isPendingInvalidation());
            Assert.assertFalse(state.isInvalid());
            assertPriceViewValid();
        });
    }

    @Test
    public void testTimerSchedulesRefreshDespiteOwnerOnlyMarker() throws Exception {
        assertMemoryLeak(() -> {
            // A non-immediate view also carries an UPDATE_REFRESH_INTERVALS_TYPE timer (default period
            // 15s), which would otherwise come due on the same 1-minute tick as the incremental-refresh
            // timer and independently wake the parked owner from its own holder, muddying the
            // exactly-once oracle below. Push it out past this test's timeline so only the intended
            // incremental-refresh timer fires.
            setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_INTERVALS_UPDATE_PERIOD, "1h");
            currentMicros = parseFloorPartialTimestamp("2024-09-10T00:00:00.000000Z");
            createBasePriceTable();
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH EVERY 1m START '2024-09-10T00:00:00.000000Z' AS (" +
                    "SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h" +
                    ") PARTITION BY DAY");
            drainWalQueue();
            final MatViewFixture fixture = resolvePriceViewFixture();
            final MatViewState state = fixture.state();

            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);

            // Baseline: the timer is the only refresh driver for an EVERY view.
            insertBasePriceRows();
            drainWalQueue();
            currentMicros += Micros.MINUTE_MICROS;
            drainMatViewTimerQueue(timerJob);
            drainMatViewQueue(engine);
            drainWalQueue();
            assertQuery("select count() from price_1h").noLeakCheck().expectSize().noRandomAccess().returns("count\n2\n");

            // An owner-only marker (a parked REFRESH FULL request, reason facet null) must not
            // gate timer scheduling: MatViewTimerJob keys on hasPendingInvalidationReason().
            // The retry-redelivery gate in processRefreshRetries rides the same predicate.
            state.markAsPendingFullRefreshForTesting();

            execute("insert into base_price (sym, price, ts) values('gbpusd', 1.999, '2024-09-10T15:00')");
            drainWalQueue();
            // Reset the engine-wide FULL-enqueue counter right before the drain under test: the
            // baseline phase above enqueued none, but resetting keeps this delta isolated to what
            // follows regardless.
            engineFullRefreshEnqueues.set(0);
            currentMicros += Micros.MINUTE_MICROS;
            drainMatViewTimerQueue(timerJob);
            drainMatViewQueue(engine);
            drainWalQueue();

            // The insert becomes visible only through the timer-scheduled incremental refresh -- the
            // owner-only marker did not block scheduling. That incremental holder's own finalize then
            // wakes the parked FULL owner (any latch release re-reads the current marker, regardless of
            // when it was set) and the same drain executes the woken FULL_REFRESH task, consuming the
            // owner. The count oracle pins that the wake fired exactly once, distinguishing "the owner
            // executed" from "the owner was silently dropped" -- the property a plain marker-survives
            // check cannot observe, since a single drain call always runs the wake-enqueued task too.
            assertQuery("select count() from price_1h").noLeakCheck().expectSize().noRandomAccess().returns("count\n3\n");
            Assert.assertEquals(
                    "the incremental holder's finalize must wake the parked owner exactly once",
                    1,
                    engineFullRefreshEnqueues.get()
            );
            Assert.assertFalse("the woken FULL must consume the owner", state.hasPendingFullRefreshOwnerForTesting());
            assertQuery("select view_name, view_status from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_status
                            price_1h\tvalid
                            """);
        });
    }

    @Test
    public void testTimerViewKeepsRefreshingAfterReadOnlyRelease() throws Exception {
        // A demote that the node refuses after it has turned read-only keeps the refresh queue and the view
        // states. A timer-driven incremental refresh that loses the lock to a holder releasing in that window
        // must still move the refresh sequence, or MatViewTimerJob never schedules the view again.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_INTERVALS_UPDATE_PERIOD, "1h");
            currentMicros = parseFloorPartialTimestamp("2024-09-10T00:00:00.000000Z");
            createBasePriceTable();
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH EVERY 1m START '2024-09-10T00:00:00.000000Z' AS (" +
                    "SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h" +
                    ") PARTITION BY DAY");
            drainWalQueue();
            final MatViewFixture fixture = resolvePriceViewFixture();
            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);

            insertBasePriceRows();
            drainWalQueue();
            currentMicros += Micros.MINUTE_MICROS;
            drainMatViewTimerQueue(timerJob);
            drainMatViewQueue(engine);
            drainWalQueue();
            assertQuery("select count() from price_1h").noLeakCheck().expectSize().noRandomAccess().returns("count\n2\n");

            execute("insert into base_price (sym, price, ts) values('gbpusd', 1.999, '2024-09-10T15:00')");
            drainWalQueue();

            // A holder takes the lock, and the timer's refresh loses it and leaves its request on the view.
            Assert.assertTrue(state.tryLock());
            final long seqBeforeWindow = state.getRefreshSeq();
            currentMicros += Micros.MINUTE_MICROS;
            drainMatViewTimerQueue(timerJob);
            drainMatViewQueue(engine);
            Assert.assertTrue("the losing refresh must leave its request on the view", state.hasPendingIncrementalRefreshForTesting());
            Assert.assertEquals("the losing refresh must not move the sequence", seqBeforeWindow, state.getRefreshSeq());

            // The holder releases while the node is read-only, and the woken refresh is refused there.
            isReadOnly.set(true);
            walRefusalToken.set(viewToken);
            try {
                MatViewRefreshJob.finalizeAndUnlock(engine, engine.getMatViewStateStore(), viewToken, state, false);
                drainMatViewQueue(engine);
            } finally {
                walRefusalToken.set(null);
                isReadOnly.set(false);
            }
            Assert.assertFalse("the release must claim the request", state.hasPendingIncrementalRefreshForTesting());
            Assert.assertTrue("the refused refresh must move the sequence", state.getRefreshSeq() > seqBeforeWindow);

            // The node is writable again and the next timer firing lands the row.
            currentMicros += Micros.MINUTE_MICROS;
            drainMatViewTimerQueue(timerJob);
            drainMatViewQueue(engine);
            drainWalQueue();
            assertQuery("select count() from price_1h").noLeakCheck().expectSize().noRandomAccess().returns("count\n3\n");
        });
    }

    @Test
    public void testUpdateRefreshIntervalsHoldingLockFinalizesDeferredInvalidation() throws Exception {
        assertHolderFinalizesDeferredInvalidation(
                "update operation",
                token -> engine.getMatViewStateStore().enqueueUpdateRefreshIntervals(token)
        );
    }

    @Test
    public void testWalPurgeTreatsOwnerOnlyMarkerAsValidView() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();
            final MatViewState state = fixture.state();

            // Leave the view lagging: a new base commit applied to the base table only.
            execute("insert into base_price (sym, price, ts) values('gbpusd', 1.777, '2024-09-10T16:00')");
            drainWalQueue();
            final TableToken baseToken = engine.getTableTokenIfExists("base_price");
            Assert.assertNotNull(baseToken);

            // Control: a plain valid lagging view clamps the purge frontier; the WAL survives.
            engine.releaseInactive();
            try (WalPurgeJob purgeJob = new WalPurgeJob(engine)) {
                purgeJob.drain(0);
            }
            Assert.assertTrue("plain valid lagging view must retain the base WAL", baseWalDirExists(baseToken));

            // An owner-only marker must purge identically: WalPurgeJob's invalid fold keys on
            // hasPendingInvalidationReason(), so a parked FULL owner is not "invalid" and the
            // lagging-view clamp still applies.
            state.markAsPendingFullRefreshForTesting();
            engine.releaseInactive();
            try (WalPurgeJob purgeJob = new WalPurgeJob(engine)) {
                purgeJob.drain(0);
            }
            Assert.assertTrue("owner-only marker must not lift the purge clamp", baseWalDirExists(baseToken));
            clearPendingInvalidation(state);

            // Falsifiability: once the view catches up, the same purge deletes the WAL.
            drainMatViewQueue(engine);
            drainWalQueue();
            engine.releaseInactive();
            if (engine.getConfiguration().getCommitMode() == CommitMode.ADAPTIVE) {
                // The WAL purge keeps the WAL above the older of the two save points, which recovery falls back
                // to; one more save point at the applied cut moves the older one past the base WAL.
                try (TableWriter writer = getWriter(baseToken)) {
                    writer.advanceDurableEpoch(engine.getConfiguration().getMicrosecondClock().getTicks() / 1000L);
                }
            }
            try (WalPurgeJob purgeJob = new WalPurgeJob(engine)) {
                purgeJob.drain(0);
            }
            Assert.assertFalse("a caught-up view must release the WAL", baseWalDirExists(baseToken));
        });
    }

    private static Runnable oneShotOom(String message) {
        final AtomicBoolean hasFired = new AtomicBoolean();
        return () -> {
            if (hasFired.compareAndSet(false, true)) {
                throw new OutOfMemoryError(message);
            }
        };
    }

    private void assertConcurrentCasRetryScenario(boolean isFullOwnerPublishedInBackground) throws Exception {
        // merged body; the flag selects which facet publishes from the background thread
        // and which marker-read seam parks it
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createUnseededAutoPriceViewFixture();

            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();
            final String backgroundRole = isFullOwnerPublishedInBackground ? "full-refresh" : "invalidation";

            final CountDownLatch hasReadEmptyMarker = new CountDownLatch(1);
            final CountDownLatch resumeBackgroundPublisher = new CountDownLatch(1);
            final AtomicReference<Throwable> publisherFailure = new AtomicReference<>();
            final Runnable onMarkerRead = () -> {
                hasReadEmptyMarker.countDown();
                try {
                    if (!resumeBackgroundPublisher.await(30, TimeUnit.SECONDS)) {
                        throw new AssertionError("timed out waiting to resume the " + backgroundRole + " publisher");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            };
            if (isFullOwnerPublishedInBackground) {
                state.setOnPendingFullRefreshMarkerReadForTesting(onMarkerRead);
            } else {
                state.setOnPendingInvalidationMarkerReadForTesting(onMarkerRead);
            }

            final Thread backgroundPublisher = new Thread(() -> {
                try {
                    if (isFullOwnerPublishedInBackground) {
                        state.markAsPendingFullRefreshForTesting();
                    } else {
                        state.markAsPendingInvalidation("update operation");
                    }
                } catch (Throwable th) {
                    publisherFailure.set(th);
                }
            }, backgroundRole + "-publisher");
            backgroundPublisher.start();
            try {
                Assert.assertTrue(
                        "the " + backgroundRole + " publisher must pause after reading the empty marker",
                        hasReadEmptyMarker.await(30, TimeUnit.SECONDS)
                );
                if (isFullOwnerPublishedInBackground) {
                    state.markAsPendingInvalidation("update operation");
                } else {
                    state.markAsPendingFullRefreshForTesting();
                }
            } finally {
                resumeBackgroundPublisher.countDown();
                backgroundPublisher.join(30_000);
            }

            Assert.assertFalse("the " + backgroundRole + " publisher did not terminate", backgroundPublisher.isAlive());
            Assert.assertNull("the " + backgroundRole + " publisher failed", publisherFailure.get());
            assertPendingReasonAndFullFacets(viewToken, state, "update operation");
        });
    }

    private void assertHolderFinalizesDeferredInvalidation(
            String invalidationReason,
            Consumer<TableToken> enqueueTrigger
    ) throws Exception {
        assertMemoryLeak(() -> {
            final MatViewFixture fixture = createAutoPriceViewFixture();

            // Baseline: the view refreshed and is valid.
            assertPriceViewValid();

            final TableToken viewToken = fixture.viewToken();
            final MatViewState state = fixture.state();

            // A concurrent INVALIDATE deferring while the triggered holder owns the view latch:
            // the seam fires once during the hold. The marker must survive the hold and the
            // post-release handoff must wake it.
            final AtomicBoolean hasFired = new AtomicBoolean();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnHoldingLockForTesting(() -> {
                    if (hasFired.compareAndSet(false, true)) {
                        state.markAsPendingInvalidation(invalidationReason);
                    }
                });

                enqueueTrigger.accept(viewToken);
                drainMatViewQueue(job);
                drainWalQueue();
            }

            Assert.assertTrue("the seam must have fired during the hold", hasFired.get());

            // The deferred invalidation must be finalized: the view ends invalid (not
            // valid-with-stale), carrying the deferral's reason.
            assertQuery("select view_name, base_table_name, view_status, invalidation_reason from materialized_views")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("view_name\tbase_table_name\tview_status\tinvalidation_reason\n"
                            + "price_1h\tbase_price\tinvalid\t" + invalidationReason + "\n");
        });
    }

    // Asserts that the range refresh that an invalidation stopped left nothing behind: it ran, or finished on the
    // invalid view, and the refresh queue is empty.
    private void assertNoRangeRefreshLeft(MatViewState state) {
        Assert.assertTrue("the refresh queue must be empty", engine.getMatViewStateStore().isRefreshQueueEmpty());
        Assert.assertEquals("no range refresh may stay parked", 0, state.getParkedRangeRefreshCountForTesting());
    }

    private void assertPendingReasonAndFullFacets(TableToken viewToken, MatViewState state, String expectedReason) {
        final MatViewStateStore stateStore = engine.getMatViewStateStore();
        final MatViewRefreshTask firstTask = new MatViewRefreshTask();
        final MatViewRefreshTask secondTask = new MatViewRefreshTask();
        final MatViewRefreshTask unexpectedTask = new MatViewRefreshTask();
        try {
            Assert.assertEquals("the concurrent FULL publication erased the invalidation reason",
                    expectedReason, state.getPendingInvalidationReason());
            Assert.assertTrue(state.tryLock());
            MatViewRefreshJob.finalizeAndUnlock(engine, stateStore, viewToken, state, false);

            Assert.assertTrue("the reason facet must publish an INVALIDATE task", stateStore.tryDequeueRefreshTask(firstTask));
            Assert.assertEquals(MatViewRefreshTask.INVALIDATE, firstTask.operation);
            Assert.assertTrue("the full-refresh facet must publish a FULL task", stateStore.tryDequeueRefreshTask(secondTask));
            Assert.assertEquals(MatViewRefreshTask.FULL_REFRESH, secondTask.operation);
            Assert.assertFalse("the marker must contain exactly two pending facets",
                    stateStore.tryDequeueRefreshTask(unexpectedTask));
        } finally {
            clearPendingInvalidation(state);
            while (stateStore.tryDequeueRefreshTask(unexpectedTask)) {
                unexpectedTask.clear();
            }
        }
    }

    // Asserts the last refreshed period of the period view and its cached refresh intervals, which the base UPDATE at
    // base txn 2 queued after the refresh at base txn 1, in memory and in the view's state file.
    private void assertPeriodAndCache(TableToken viewToken, MatViewState state, String periodHi, LongList intervals) {
        Assert.assertEquals(parseFloorPartialTimestamp(periodHi), state.getLastPeriodHi());
        Assert.assertEquals(1, state.getLastRefreshBaseTxn());
        Assert.assertEquals(2, state.getRefreshIntervalsBaseTxn());
        TestUtils.assertEquals(intervals, state.getRefreshIntervals());
        try (Path path = new Path(); BlockFileReader reader = new BlockFileReader(configuration)) {
            path.of(configuration.getDbRoot()).concat(viewToken).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME);
            reader.of(path.$());
            final MatViewStateReader persisted = new MatViewStateReader().of(reader, viewToken);
            Assert.assertEquals(parseFloorPartialTimestamp(periodHi), persisted.getLastPeriodHi());
            Assert.assertEquals(1, persisted.getLastRefreshBaseTxn());
            Assert.assertEquals(2, persisted.getRefreshIntervalsBaseTxn());
            TestUtils.assertEquals(intervals, persisted.getRefreshIntervals());
        }
    }

    private void assertJpyPrice(String expectedPrice) throws Exception {
        assertQuery("SELECT sym, price FROM price_1h WHERE sym = 'jpyusd'")
                .noLeakCheck()
                .returns("sym\tprice\njpyusd\t" + expectedPrice + "\n");
    }

    private void assertPriceViewValid() throws Exception {
        assertQuery("select view_name, base_table_name, view_status from materialized_views")
                .noRandomAccess()
                .noLeakCheck()
                .returns("""
                        view_name\tbase_table_name\tview_status
                        price_1h\tbase_price\tvalid
                        """);
    }

    // The view after a range refresh that an invalidation stopped ran once the invalidation was settled: valid, with no
    // invalidation, refresh request or parked range left, and holding the rows of the day the range refresh rebuilt
    // once its WAL applied. A range refresh persists no refresh state, so the catalogue keeps the finish timestamp of
    // the refresh before it, and the test reads the view's in-memory state instead of view_status.
    private void assertRangeRefreshedAfterSettledInvalidation(MatViewState state) throws Exception {
        Assert.assertFalse("the invalidation must leave the view valid", state.isInvalid());
        Assert.assertFalse("the invalidation must be settled", state.hasPendingInvalidationReason());
        Assert.assertFalse("no incremental refresh may be requested", state.hasPendingIncrementalRefreshForTesting());
        Assert.assertNull("the range refresh must succeed", state.getLastRefreshError());
        assertNoRangeRefreshLeft(state);
        drainWalQueue();
        assertQuery("price_1h order by sym, ts").expectSize().noLeakCheck().returns(FIXTURE_ROWS);
    }

    // The view after a refresh that an invalidation stopped ran again once the invalidation was settled: valid, with
    // no invalidation or refresh request left, and holding the expected rows once its WAL applied.
    private void assertRefreshedAfterSettledInvalidation(MatViewState state, String expectedRows) throws Exception {
        Assert.assertFalse("the invalidation must leave the view valid", state.isInvalid());
        Assert.assertFalse("the invalidation must be settled", state.hasPendingInvalidationReason());
        Assert.assertFalse("the woken refresh must claim the request", state.hasPendingIncrementalRefreshForTesting());
        drainWalQueue();
        assertPriceViewValid();
        assertQuery("price_1h order by sym, ts").expectSize().noLeakCheck().returns(expectedRows);
    }

    private void assertSkippedTaskIncrementsRefreshSeq(TableToken viewToken, MatViewState state, String task) {
        final long seqBefore = state.getRefreshSeq();
        engine.getMatViewStateStore().enqueueIncrementalRefresh(viewToken);
        try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
            drainMatViewQueue(job);
        }
        Assert.assertTrue(task + " must increment the sequence", state.getRefreshSeq() > seqBefore);
    }

    private boolean baseWalDirExists(TableToken baseToken) {
        try (Path path = new Path()) {
            path.of(configuration.getDbRoot()).concat(baseToken).concat(WalUtils.WAL_NAME_BASE).put(1);
            return configuration.getFilesFacade().exists(path.$());
        }
    }

    private void clearPendingInvalidation(MatViewState state) {
        Assert.assertTrue("the test must own the view latch before clearing pending intent", state.tryLock());
        try {
            state.clearPendingInvalidationForTesting();
        } finally {
            state.unlock();
        }
    }

    private void createAutoPriceViewDefinition() throws SqlException {
        createBasePriceTable();
        execute("CREATE MATERIALIZED VIEW price_1h AS (" +
                "SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h" +
                ") PARTITION BY DAY");
    }

    private MatViewFixture createAutoPriceViewFixture() throws SqlException {
        createAutoPriceViewDefinition();
        insertBasePriceRows();
        drainWalAndMatViewQueues();
        return resolvePriceViewFixture();
    }

    private void createBasePriceTable() throws SqlException {
        execute("CREATE TABLE base_price (" +
                "sym VARCHAR, price DOUBLE, amount INT, ts TIMESTAMP" +
                ") TIMESTAMP(ts) PARTITION BY DAY WAL");
    }

    // An immediate view whose last FULL refresh covers base txn 1, the insert of the fixture rows.
    private MatViewFixture createFullRefreshedAutoPriceViewFixture() throws SqlException {
        final MatViewFixture fixture = createAutoPriceViewFixture();
        execute("REFRESH MATERIALIZED VIEW price_1h FULL");
        drainWalAndMatViewQueues();
        return fixture;
    }

    private MatViewFixture createManualPriceViewAndDrainFixture() throws SqlException {
        final MatViewFixture fixture = createManualPriceViewFixture();
        drainWalAndMatViewQueues();
        return fixture;
    }

    private void createManualPriceViewDefinition() throws SqlException {
        createBasePriceTable();
        execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" +
                "SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h" +
                ") PARTITION BY DAY");
    }

    private MatViewFixture createManualPriceViewFixture() throws SqlException {
        createManualPriceViewDefinition();
        insertBasePriceRows();
        drainWalQueue();
        return resolvePriceViewFixture();
    }

    private MatViewFixture createSumAmountViewFixture() throws SqlException {
        createBasePriceTable();
        execute("CREATE MATERIALIZED VIEW price_1h AS (" +
                "SELECT sym, sum(amount) AS amount, ts FROM base_price SAMPLE BY 1h" +
                ") PARTITION BY DAY");
        execute("""
                INSERT INTO base_price (sym, amount, ts) VALUES
                ('gbpusd', 1, '2024-09-10T12:01'),
                ('gbpusd', 2, '2024-09-10T12:02'),
                ('jpyusd', 3, '2024-09-10T12:02')
                """);
        drainWalAndMatViewQueues();

        return resolvePriceViewFixture();
    }

    private MatViewFixture createUnseededAutoPriceViewFixture() throws SqlException {
        createAutoPriceViewDefinition();
        drainWalAndMatViewQueues();
        return resolvePriceViewFixture();
    }

    // Drops the view's partition of 2024-09-10, all of its rows, and queues the REFRESH ... RANGE that rebuilds it.
    private void dropViewDayAndQueueRangeRefresh() throws Exception {
        execute("ALTER MATERIALIZED VIEW price_1h DROP PARTITION LIST '2024-09-10'");
        drainWalAndMatViewQueues();
        assertQuery("select count() from price_1h").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
        execute("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-09-10' TO '2024-09-11'");
    }

    // Publishes the invalidation that an apply-time base change publishes for the view at the base's last applied
    // transaction, as the bare-name guard does for a base column change: a view-scoped, non-forced INVALIDATE that
    // carries the base table and the txn, which a FULL refresh whose fixed base snapshot includes the txn consumes.
    // No other base operation invalidates a mat view when it applies.
    private void enqueueBaseInvalidation(TableToken viewToken) {
        final TableToken baseToken = engine.verifyTableName("base_price");
        final long baseTxn = engine.getTableSequencerAPI().getTxnTracker(baseToken).getWriterTxn();
        engine.getMatViewStateStore().enqueueInvalidate(viewToken, "base invalidation", baseToken, baseTxn, false);
    }

    private void insertBasePriceRows() throws SqlException {
        execute("""
                INSERT INTO base_price (sym, price, ts) VALUES
                ('gbpusd', 1.320, '2024-09-10T12:01'),
                ('gbpusd', 1.323, '2024-09-10T12:02'),
                ('jpyusd', 103.21, '2024-09-10T12:02')
                """);
    }

    // Publishes the invalidation of the view as the bare-name guard does, at base txn 1, which the view's last FULL
    // refresh covers: the INVALIDATE handler consumes it, and the view stays valid.
    private void publishCoveredInvalidation(TableToken viewToken, MatViewState state) {
        final TableToken baseToken = engine.verifyTableName("base_price");
        state.markAsPendingInvalidationForTesting("covered invalidation", baseToken, 1, false);
        engine.getMatViewStateStore().enqueueInvalidate(viewToken, "covered invalidation", baseToken, 1, false);
    }

    // Publishes a non-forced invalidation, which the INVALIDATE handler declines for a view that never completed a
    // refresh.
    private void publishDeclinedInvalidation(TableToken viewToken, MatViewState state) {
        state.markAsPendingInvalidationForTesting("declined invalidation", null, Numbers.LONG_NULL, false);
        engine.getMatViewStateStore().enqueueInvalidate(viewToken, "declined invalidation", null, Numbers.LONG_NULL, false);
    }

    private MatViewFixture resolvePriceViewFixture() {
        final TableToken viewToken = engine.verifyTableName("price_1h");
        final MatViewState state = engine.getMatViewStateStore().getViewState(viewToken);
        Assert.assertNotNull("expected a real (non-no-op) state store to hold the view state", state);
        return new MatViewFixture(viewToken, state);
    }

    private MatViewStateStoreImpl resolveStateStoreImpl() {
        return (MatViewStateStoreImpl) ((ForwardingMatViewStateStore) engine.getMatViewStateStore()).getDelegate();
    }

    // Runs one refresh job pass while the test holds the view lock. The pass's incremental refresh loses the
    // lock and leaves its request on the view for the holder's release.
    private void runRefreshThatLosesTheLock(MatViewState state) {
        try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
            Assert.assertFalse("a refresh that lost the lock must report no work", job.run());
        }
        Assert.assertTrue("the refresh must leave its request on the view", state.hasPendingIncrementalRefreshForTesting());
    }

    /**
     * Counts facet enqueues and optionally trips on unbounded re-enqueue. A facet with its
     * isDelegating* flag false is a count-only sink: the call is counted and dropped. Counting
     * always happens; a facet's max*Enqueues <= 0 disables only that facet's bound, independently
     * of the other facet's bound and of its own delegation flag. The bound-trip exception type and
     * message match the site-specific "self-feeding ... loop detected" guards this class replaces.
     */
    private static final class CountingStateStore extends ForwardingMatViewStateStore {
        final AtomicInteger fullRefreshEnqueues = new AtomicInteger();
        final AtomicInteger invalidateEnqueues = new AtomicInteger();
        private final boolean isDelegatingFullRefresh;
        private final boolean isDelegatingInvalidate;
        private final int maxFullRefreshEnqueues;
        private final int maxInvalidateEnqueues;

        CountingStateStore(
                MatViewStateStore delegate,
                boolean isDelegatingInvalidate,
                boolean isDelegatingFullRefresh,
                int maxInvalidateEnqueues,
                int maxFullRefreshEnqueues
        ) {
            super(delegate);
            this.isDelegatingInvalidate = isDelegatingInvalidate;
            this.isDelegatingFullRefresh = isDelegatingFullRefresh;
            this.maxInvalidateEnqueues = maxInvalidateEnqueues;
            this.maxFullRefreshEnqueues = maxFullRefreshEnqueues;
        }

        @Override
        public void enqueueFullRefresh(TableToken matViewToken, @Nullable Object fullRefreshOwner) {
            checkFullRefreshBound(fullRefreshEnqueues.incrementAndGet());
            if (isDelegatingFullRefresh) {
                super.enqueueFullRefresh(matViewToken, fullRefreshOwner);
            }
        }

        @Override
        public void enqueueInvalidate(TableToken matViewToken, String invalidationReason) {
            checkInvalidateBound(invalidateEnqueues.incrementAndGet());
            if (isDelegatingInvalidate) {
                super.enqueueInvalidate(matViewToken, invalidationReason);
            }
        }

        @Override
        public void enqueueInvalidate(
                TableToken matViewToken,
                String invalidationReason,
                @Nullable TableToken invalidationBaseTableToken,
                long invalidationBaseTxn,
                boolean isInvalidationForced
        ) {
            checkInvalidateBound(invalidateEnqueues.incrementAndGet());
            if (isDelegatingInvalidate) {
                super.enqueueInvalidate(
                        matViewToken, invalidationReason, invalidationBaseTableToken, invalidationBaseTxn, isInvalidationForced
                );
            }
        }

        private void checkFullRefreshBound(int count) {
            if (maxFullRefreshEnqueues > 0 && count > maxFullRefreshEnqueues) {
                throw new IllegalStateException("self-feeding full refresh loop detected");
            }
        }

        private void checkInvalidateBound(int count) {
            if (maxInvalidateEnqueues > 0 && count > maxInvalidateEnqueues) {
                throw new IllegalStateException("self-feeding invalidation loop detected");
            }
        }
    }

    /**
     * Throws a one-shot OutOfMemoryError from the selected facet's enqueue, or an IllegalStateException for a
     * *_DEFECT facet, then passes through.
     */
    private static final class FailOnceStateStore extends ForwardingMatViewStateStore {
        static final int FAIL_FULL_REFRESH = 1;
        static final int FAIL_INCREMENTAL_REFRESH = 2;
        static final int FAIL_INCREMENTAL_REFRESH_DEFECT = 3;
        static final int FAIL_INVALIDATE = 0;
        static final int FAIL_INVALIDATE_DEFECT = 4;

        private final int failingFacet;
        private final AtomicBoolean hasFired = new AtomicBoolean();
        private final String message;

        FailOnceStateStore(MatViewStateStore delegate, int failingFacet, String message) {
            super(delegate);
            this.failingFacet = failingFacet;
            this.message = message;
        }

        @Override
        public void enqueueFullRefresh(TableToken matViewToken, @Nullable Object fullRefreshOwner) {
            if (failingFacet == FAIL_FULL_REFRESH && hasFired.compareAndSet(false, true)) {
                throw new OutOfMemoryError(message);
            }
            super.enqueueFullRefresh(matViewToken, fullRefreshOwner);
        }

        @Override
        public void enqueueIncrementalRefresh(TableToken matViewToken) {
            if (failingFacet == FAIL_INCREMENTAL_REFRESH && hasFired.compareAndSet(false, true)) {
                throw new OutOfMemoryError(message);
            }
            if (failingFacet == FAIL_INCREMENTAL_REFRESH_DEFECT && hasFired.compareAndSet(false, true)) {
                throw new IllegalStateException(message);
            }
            super.enqueueIncrementalRefresh(matViewToken);
        }

        @Override
        public void enqueueInvalidate(
                TableToken matViewToken,
                String invalidationReason,
                @Nullable TableToken invalidationBaseTableToken,
                long invalidationBaseTxn,
                boolean isInvalidationForced
        ) {
            if (failingFacet == FAIL_INVALIDATE && hasFired.compareAndSet(false, true)) {
                throw new OutOfMemoryError(message);
            }
            if (failingFacet == FAIL_INVALIDATE_DEFECT && hasFired.compareAndSet(false, true)) {
                throw new IllegalStateException(message);
            }
            super.enqueueInvalidate(
                    matViewToken, invalidationReason, invalidationBaseTableToken, invalidationBaseTxn, isInvalidationForced
            );
        }
    }

    // Throws on the second enqueueRangeRefresh it gets, as a queue that cannot grow does, so that a release of the view
    // lock delivers the first parked range refresh and keeps the second.
    private static final class FailSecondRangeRefreshStateStore extends ForwardingMatViewStateStore {
        private final AtomicInteger rangeRefreshEnqueueCount = new AtomicInteger();

        FailSecondRangeRefreshStateStore(MatViewStateStore delegate) {
            super(delegate);
        }

        @Override
        public void enqueueRangeRefresh(TableToken matViewToken, long rangeFrom, long rangeTo) {
            if (rangeRefreshEnqueueCount.incrementAndGet() == 2) {
                throw new OutOfMemoryError("test queue growth failure");
            }
            super.enqueueRangeRefresh(matViewToken, rangeFrom, rangeTo);
        }
    }

    /**
     * Permanently wraps the engine-installed store. Pass-through unless a static hook is armed.
     * The armed overrides MODEL the impl-level failure contract of {@code MatViewStateStoreImpl}
     * (record the per-facet retry flag, then throw) because the store's task queue is private:
     * a genuine queue-growth failure cannot be injected through the engine seam. The real
     * flag-on-throw catches live in enqueueInvalidate0, the owner overload of
     * enqueueFullRefresh, and reenqueueRefreshTask; the testStore*AppendFailure* tests drive them
     * genuinely through MatViewStateStoreImpl#setOnTaskQueueAppendForTesting, so the armed
     * overrides here remain only for flows that must fail at the engine-wrapper boundary.
     * {@code reenqueuePendingOnResume} models the same flag-recording contract with two independent
     * live reads of the current marker rather than a single atomic snapshot, since the store's own
     * snapshot accessors are package-private to {@code io.questdb.cairo.mv}; the hook only ever fires
     * synchronously inside a test-driven RESUME WAL flow, so the theoretical read-tear is inert here.
     */
    private static final class InstrumentedStateStore extends ForwardingMatViewStateStore {
        InstrumentedStateStore(MatViewStateStore delegate) {
            super(delegate);
        }

        @Override
        public void enqueueFullRefresh(TableToken matViewToken, @Nullable Object fullRefreshOwner) {
            engineFullRefreshEnqueues.incrementAndGet();
            super.enqueueFullRefresh(matViewToken, fullRefreshOwner);
        }

        @Override
        public void enqueueIncrementalRefresh(TableToken matViewToken) {
            engineIncrementalRefreshEnqueues.incrementAndGet();
            super.enqueueIncrementalRefresh(matViewToken);
        }

        @Override
        public void enqueueInvalidate(
                TableToken matViewToken,
                String invalidationReason,
                @Nullable TableToken invalidationBaseTableToken,
                long invalidationBaseTxn,
                boolean isInvalidationForced
        ) {
            if (isInvalidateWakeFailureArmed.compareAndSet(true, false)) {
                throw new OutOfMemoryError("test invalidation wake enqueue failure");
            }
            super.enqueueInvalidate(matViewToken, invalidationReason, invalidationBaseTableToken, invalidationBaseTxn, isInvalidationForced);
        }

        @Override
        public void reenqueuePendingOnResume(TableToken matViewToken) {
            if (isResumeRedeliveryFailureArmed.compareAndSet(true, false)) {
                final MatViewState state = getDelegate().getViewState(matViewToken);
                if (state != null) {
                    if (state.getPendingInvalidationReason() != null) {
                        getDelegate().requestPendingInvalidationReenqueue(state);
                    }
                    if (state.hasPendingFullRefreshOwnerForTesting()) {
                        getDelegate().requestPendingFullRefreshReenqueue(state);
                    }
                }
                throw new OutOfMemoryError("test resume redelivery failure");
            }
            super.reenqueuePendingOnResume(matViewToken);
        }

        @Override
        public void reenqueueRefreshTask(MatViewRefreshTask task) {
            if (isPutBackFailureArmed.compareAndSet(true, false)) {
                if (task.matViewToken != null) {
                    final MatViewState state = getDelegate().getViewState(task.matViewToken);
                    if (state != null) {
                        if (task.operation == MatViewRefreshTask.FULL_REFRESH && task.fullRefreshOwner != null) {
                            getDelegate().requestPendingFullRefreshReenqueue(state);
                        } else if (task.operation == MatViewRefreshTask.INVALIDATE) {
                            getDelegate().requestPendingInvalidationReenqueue(state);
                        } else if (task.operation == MatViewRefreshTask.INCREMENTAL_REFRESH) {
                            getDelegate().requestPendingIncrementalRefreshReenqueue(state);
                        }
                    }
                }
                throw new OutOfMemoryError("test put-back enqueue failure");
            }
            super.reenqueueRefreshTask(task);
        }
    }

    private record MatViewFixture(TableToken viewToken, MatViewState state) {
    }
}
