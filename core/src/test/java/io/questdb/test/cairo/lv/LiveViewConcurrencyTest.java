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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.file.BlockFileWriter;
import io.questdb.cairo.lv.ForwardingLiveViewStateStore;
import io.questdb.cairo.lv.LiveViewCheckpointLayout;
import io.questdb.cairo.lv.LiveViewCheckpointRepairSession;
import io.questdb.cairo.lv.LiveViewEvent;
import io.questdb.cairo.lv.LiveViewInMemoryBuffer;
import io.questdb.cairo.lv.LiveViewInMemoryTier;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewLifecycleState;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.lv.LiveViewRefreshStats;
import io.questdb.cairo.lv.LiveViewRefreshTask;
import io.questdb.cairo.lv.LiveViewState;
import io.questdb.cairo.lv.LiveViewStateStore;
import io.questdb.cairo.lv.LiveViewSymbolCache;
import io.questdb.cairo.lv.WalSegmentPageFrameCursor;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.griffin.DefaultSqlExecutionCircuitBreakerConfiguration;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.batch.LiveViewFrameScan;
import io.questdb.griffin.engine.lv.LiveViewPageFrameCursor;
import io.questdb.griffin.engine.lv.LiveViewRecordCursor;
import io.questdb.griffin.engine.lv.LiveViewRecordCursorFactory;
import io.questdb.griffin.engine.table.PageFrameRecordCursorImpl;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.std.Chars;
import io.questdb.std.Files;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Numbers;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.std.datetime.millitime.MillisecondClockImpl;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.CairoTestConfiguration;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.lang.management.LockInfo;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_ASC;

/**
 * Concurrency tests for live views, covering the ingestion and lifecycle shapes the
 * single-writer {@link LiveViewFuzzTest} cannot reach. The production-shaped scenarios:
 * <ul>
 *   <li><b>Multi-WalWriter base interleaving.</b> Several threads each open their own
 *   {@link WalWriter} on the same base table and commit concurrently, so the sequencer
 *   weaves their transactions into an interleaved log. Because a later-committed
 *   transaction can carry earlier timestamps than an already-materialized one, the
 *   live view's incremental refresh exercises O3 head-miss replay over a transaction
 *   stream no single-writer test produces.</li>
 *   <li><b>Concurrent refresh during ingestion.</b> A refresh-driver thread applies
 *   the base WAL and runs the refresh job while the writer threads are still
 *   ingesting - the steady-state production timing where base writes and live-view
 *   maintenance overlap.</li>
 *   <li><b>Concurrent DROP during refresh.</b> A {@code DROP LIVE VIEW} races a
 *   refresh-driver thread that keeps pumping the refresh job. The refresh job swallows
 *   per-view failures (so a torn-down view never throws into the worker); the test
 *   asserts the drop tears the view down cleanly - registry empty, base table intact,
 *   no leak, no crash - whatever the interleaving.</li>
 *   <li><b>Concurrent CREATE during ingestion.</b> A {@code CREATE LIVE VIEW ...
 *   SEED} races concurrent base writes. The earliest rows are committed before
 *   CREATE so the seed floor sits at the global-min timestamp and no concurrently
 *   ingested row falls below it; the seed sweep and forward refresh between them
 *   cover every row exactly once, so the final state still equals a from-scratch
 *   recompute.</li>
 *   <li><b>Reader-churn soak.</b> Many reader threads repeatedly open and drain a
 *   cursor over an {@code IN MEMORY} live view while a refresh-driver appends to the
 *   in-memory tier via the fast-path CAS and writers ingest - the lock-free
 *   read/publish hand-off is the concurrency risk under test. Readers must never see a torn
 *   read or crash, and the quiesced final state still matches the recompute. The
 *   {@code InMem} variant uses a SYMBOL-free {@code row_number()} view so the reads
 *   route through Mode B (seam routing over the pinned slot), and each read asserts
 *   the per-snapshot invariant - rows ts-ascending, rn a gapless 1..N sequence - so
 *   a stale-restamped pre-O3 row or a seam duplicate/gap fails the read. The
 *   cross-writer O3 drives the in-mem rebuild against the live Mode B readers (the
 *   both-slots-pinned skip path). The {@code VarSize} variant adds STRING + VARCHAR
 *   passthrough columns so the reads also dereference the tier's var-length (data,
 *   aux) regions - which realloc and move their base address on append - under the
 *   same lock-free hand-off; the per-snapshot invariant extends to the var-length
 *   values decoding back to their ts-derived form. No ARM-specific canary is needed
 *   for it because, unlike the cross-slot symbol cache, var-length values live in
 *   the per-slot buffers and are frozen while a reader pins the slot.</li>
 *   <li><b>Parallel filter racing a tier swap.</b> Every soak above reads through the
 *   record-cursor path, whose slot reads all happen on the reading thread. A FILTERED
 *   read instead routes through {@code LiveViewPageFrameCursor}, which publishes the
 *   pinned slot's raw native addresses as a page frame and hands that frame to filter
 *   workers on other threads - so the slot gets read by threads that never pinned it.
 *   This variant runs real filter workers (a query {@code WorkerPool}) over the frame
 *   while the refresh worker swaps tier slots on EVERY publish (a growth budget of 0
 *   forces the slow path) and writers ingest. The safety argument is that a frame
 *   consumer cannot outlive the cursor that holds the pin, so the writer can only ever
 *   reclaim the slot the readers are not on; a break is a use-after-free, surfacing as
 *   a torn value against the same per-snapshot invariant, or as a crash.</li>
 *   <li><b>Parked repairs across refresh workers.</b> Two or three workers, sharded as a
 *   pool shards them, park and resume one-row-budget repairs of an anchored view under
 *   each other, and a repair parked by a worker outside the view's shard must be finished
 *   by that worker alone.</li>
 *   <li><b>SYMBOL labels across recoveries.</b> Mid-drain faults make recoveries discard
 *   leads whose symbol values the view's table never committed, and readers that hold
 *   their tier pin must refuse the rewind of those ids; every label a reader sees must be
 *   its base row's.</li>
 * </ul>
 * <p>
 * <b>Why the oracle stays deterministic despite the concurrency.</b> The premise of
 * an incremental-maintenance engine is that the incrementally materialized state
 * equals a from-scratch recompute over the base table. The threads race only during
 * ingestion (and, for the second scenario, refresh); the test then joins every
 * worker, quiesces the refresh single-threaded, and only then compares the live view
 * against the same window query recomputed over the base table. Whatever order the
 * transactions interleaved in, the final state is a deterministic function of the row
 * set, so the comparison is sound. As in the fuzz test, every generated row has a
 * strictly-unique, strictly-increasing timestamp, so {@code OVER (ORDER BY ts ...)}
 * and the natural ts scan order used by {@code OVER ()} are total orders that both
 * the incremental and the batch path agree on. Out-of-order ingestion comes purely
 * from the cross-writer commit interleaving, never from colliding timestamps.
 * <p>
 * The test clock is pinned a full year below the data: a non-seed view's lower
 * bound is the wall-clock CREATE moment and O3 head-miss replay only re-emits base
 * rows at or above that floor, so the data must sit above the clock. The refresh
 * driver advances the clock to clear FLUSH EVERY gating, but never by enough to cross
 * the one-year gap, so every row stays above the floor.
 */
public class LiveViewConcurrencyTest extends AbstractLiveViewTest {

    // The reason the CREATE LIVE VIEW rollback tests invalidate the views over base with, through the base-table writer.
    private static final String BASE_REASON = "invalidated by the base";
    // The reason the checkpoint soak's teardown invalidates the view with.
    private static final String CHECKPOINT_SOAK_INVALIDATION_REASON = "invalidated during the checkpoint soak";
    // The clock sits at 2026-01-01 (the CREATE moment / view lower bound); the data
    // starts a year later so the refresh driver's clock advances can never lift the
    // floor above a data row, even if it spins many times during ingestion.
    private static final String CLOCK_START = "2026-01-01T00:00:00.000000Z";
    private static final String COULD_NOT_PERSIST_LINE = "could not persist live view invalidation [view=";
    // What registerBaseTableFault throws in the CREATE LIVE VIEW rollback tests, once the CREATE published the view.
    private static final String CREATE_FAILURE = "injected registerBaseTable failure";
    private static final String DATA_START = "2027-01-01T00:00:00.000000Z";
    // Filter workers for the parallel-filter tier-swap soak: the pool's size and, because
    // the two must agree for the reduce work to land on those threads, the shared-worker
    // count each reader's execution context declares.
    private static final int FILTER_WORKER_COUNT = 4;
    // The filtered read the parallel-filter soak routes through the tier's page frame. The
    // predicate keeps every row of the (ts, i, rn) view - see readFilteredRowNumberViewOnce.
    private static final String FILTERED_VIEW_SQL = "SELECT * FROM lv WHERE rn > 0";
    // The reason the tests of a checkpoint freeze that holds the refresh latch invalidate their view with.
    private static final String FREEZE_HOLD_REASON = "invalidated during the freeze";
    // The view those tests freeze: an IN MEMORY 60s view over base (ts, sym, i) with a running sum per sym.
    private static final String FREEZE_VIEW_SQL = "SELECT ts, sym, i, sum(i) OVER (PARTITION BY sym ORDER BY ts "
            + "ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) AS v FROM base";
    // Refresh passes the parallel-filter soak's driver runs per tick, matching drainJob's
    // own bound - the driver inlines that loop to sample the tier between passes.
    private static final int REFRESH_PASSES_PER_TICK = 64;
    // The name of a refresh worker thread of the soaks, ahead of its worker id.
    private static final String REFRESH_WORKER_THREAD_NAME = "lv-refresh-worker-";
    // The CREATE the CREATE LIVE VIEW rollback tests fail once it published lv, and run again once the fault is gone.
    // base holds rows, so the view it publishes seeds.
    private static final String ROLLBACK_CREATE_SQL = "CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + FREEZE_VIEW_SQL;
    // The reason invalidateLiveView invalidates the view a CREATE LIVE VIEW rollback test fails with.
    private static final String ROLLBACK_REASON = "invalidated during the rollback";
    // How long the shutdown soak's driver holds its closing tick for the readers' first read through
    // the tier: well inside the REFRESH_TICK_WAIT_NANOS a paced writer waits for that tick.
    private static final long ROUTED_READ_WAIT_NANOS = 10_000_000_000L;
    // Rewinds the readers of the SYMBOL soak must refuse before its driver stops the writers.
    private static final int SYMBOL_SOAK_REFUSALS = 3;
    private static final String[] SYMBOLS = {"AA", "BB", "CC", "DD"};
    // How long the multi-worker soak's driver waits after a tick for a worker to finish a
    // turn that did work. A tick no writer committed on has no turn to wait for, so the bound
    // keeps such a tick from stalling the driver.
    private static final long TURN_WAIT_NANOS = 2_000_000_000L;
    // Fault injection for the tests that fail a CREATE LIVE VIEW after it published the view, armed for the duration
    // of each. Null (the default) makes the state-store wrapper below a pure pass-through, so
    // every other test in the class sees a stock engine.
    private static volatile Runnable registerBaseTableFault;

    @BeforeClass
    public static void setUpStatic() throws Exception {
        // The soaks advance the mocked microsecond clock to drive FLUSH EVERY while readers hold
        // cursors open. Keep millisecond deadlines on the production wall clock so those synthetic
        // jumps cannot consume TableReader's spin timeout.
        AbstractCairoTest.configurationFactory = (root, telemetry, overrides) ->
                new CairoTestConfiguration(root, telemetry, overrides) {
                    @Override
                    public MillisecondClock getMillisecondClock() {
                        return MillisecondClockImpl.INSTANCE;
                    }
                };
        // The engine builds its LiveViewStateStore once, in load(), via the createLiveViewStateStore
        // hook. Wrapping it here - rather than reflecting the field out of a live engine and setting
        // it back afterwards - keeps the swap inside the API the engine already exposes for it.
        AbstractCairoTest.engineFactory = conf -> new CairoEngine(conf) {
            @Override
            protected LiveViewStateStore createLiveViewStateStore() {
                return new ForwardingLiveViewStateStore(super.createLiveViewStateStore()) {
                    @Override
                    public void registerBaseTable(CharSequence baseTableName) {
                        final Runnable fault = registerBaseTableFault;
                        if (fault != null) {
                            fault.run();
                            return;
                        }
                        super.registerBaseTable(baseTableName);
                    }
                };
            }
        };
        AbstractCairoTest.setUpStatic();
    }

    @Test
    public void testAnInvalidationAfterTheCreateRollbackMarkedTheViewWritesNothing() throws Exception {
        // The rollback of a CREATE LIVE VIEW that failed once it published the view marks the view dropped, tripping
        // its refresh breaker, and then the base-table writer and invalidateLiveView reach the view. Both find it
        // dropped and write nothing over the rollback's teardown, and the base-table writer goes on to lv0.
        final LiveViewStateFileFault fault = new LiveViewStateFileFault();
        assertMemoryLeak(fault, () -> {
            final LiveViewEventRecorder events = new LiveViewEventRecorder();
            events.start();
            try {
                final TableToken baseToken = createRollbackFixture(true);
                final AtomicReference<LiveViewInstance> partialRef = new AtomicReference<>();
                final AtomicBoolean isStateFileOpened = new AtomicBoolean();
                final AtomicBoolean isRefreshCancelledAtTheMark = new AtomicBoolean();
                final AtomicReference<Thread> invalidatorRef = new AtomicReference<>();
                final AtomicReference<Throwable> invalidatorError = new AtomicReference<>();
                registerBaseTableFault = () -> {
                    final LiveViewInstance partial = engine.getLiveViewRegistry().getViewInstance("lv");
                    Assert.assertNotNull("the CREATE must have published the view", partial);
                    partialRef.set(partial);
                    fault.watchStateFile(partial);
                    fault.runAtNextStateFileOpen(() -> isStateFileOpened.set(true));
                    throw CairoException.critical(0).put(CREATE_FAILURE);
                };
                // Right after the mark: both invalidations run, on a thread of their own, before the rollback goes on.
                engine.setLiveViewCreateRollbackHooks(() -> {
                    final LiveViewInstance partial = partialRef.get();
                    isRefreshCancelledAtTheMark.set(partial.getRefreshCancelledFlag().get());
                    final Thread invalidator = startThread("lv-invalidator", invalidatorError, () -> {
                        engine.invalidateLiveViewsForBaseTable(baseToken, BASE_REASON);
                        engine.invalidateLiveView(partial, ROLLBACK_REASON);
                    });
                    invalidatorRef.set(invalidator);
                    try {
                        invalidator.join(THREAD_JOIN_MILLIS);
                    } catch (InterruptedException e) {
                        throw new AssertionError(e);
                    }
                }, null);
                try {
                    assertCreateFailsAfterPublishing();
                } finally {
                    registerBaseTableFault = null;
                    engine.setLiveViewCreateRollbackHooks(null, null);
                }
                joinWithoutError(invalidatorRef.get(), invalidatorError);
                Assert.assertFalse("an invalidation must not open the state file of a view the rollback marked dropped", isStateFileOpened.get());
                Assert.assertEquals(0, fault.getStateFileOpensAfterDrop());
                Assert.assertTrue("the mark must trip the view's refresh breaker", isRefreshCancelledAtTheMark.get());
                final LiveViewInstance partial = partialRef.get();
                Assert.assertTrue(partial.isDropped());
                Assert.assertFalse("an invalidation must not flip a view the rollback marked dropped", partial.isInvalid());
                Assert.assertNull(partial.getInvalidationReason());
                final LiveViewInstance sibling = engine.getLiveViewRegistry().getViewInstance("lv0");
                Assert.assertTrue("the base-table writer must go on past the dropped view", sibling.isInvalid());
                TestUtils.assertEquals(BASE_REASON, sibling.getInvalidationReason());
                assertCreateRolledBackCleanly(events, partial.getLiveViewToken().getDirName(), 0, BASE_REASON);
            } finally {
                events.stop();
            }
        });
    }

    @Test
    public void testApplyLagDeferralRebuildsAdvancedWindowState() throws Exception {
        // Regression for questdb#7514: a reader saw the view's FIRST row carrying a running
        // count well above 1 (rn=193 on a 12-row lead, rn=201 on a 22-row generation).
        //
        // The drain walks base commits in sequencer order, feeding each through the compiled
        // window cursor. On an out-of-order commit it rolls the cycle back - the WAL draft and
        // latestSeenTs - and hands off to o3Replay, which clears the accumulators before it
        // recomputes. But o3Replay first gates on the base being applied, and when
        // ApplyWal2TableJob has not caught up ensureBaseApplied throws LiveViewApplyLagException
        // to defer the cycle. That deferral used to be treated as a clean no-op. It is not: the
        // commits BELOW the offending one had already advanced the accumulators, and the
        // rollback does not undo them. windowStateDirty is a per-turn field that refreshInstance
        // re-seeds from the instance at every entry, so the debt evaporated and the next turn
        // drained the same commits again over accumulators that already counted them.
        //
        // This test drives that interleaving with no threads at all: it withholds the base apply
        // so ensureBaseApplied is guaranteed to throw. The assertion is the debt itself -
        // isWindowStateDirty() after the deferral - because that is what the next turn reads.
        // Asserting only the final contents would not hold the fix: once the apply lands, the
        // re-drain hits the same O3 commit again, this time replays for real, and clearWindowState
        // converges the view. That is exactly why the soak only ever caught this mid-flight.
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosTimestampDriver.floor(CLOCK_START));
            execute("CREATE TABLE base (ts TIMESTAMP, i LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    CREATE LIVE VIEW lv FLUSH EVERY 100ms IN MEMORY 60s START FROM NOW AS
                    SELECT ts, i, count(*) OVER (
                        PARTITION BY 0
                        ORDER BY ts
                        ROWS BETWEEN 1_000_000 PRECEDING AND CURRENT ROW
                    ) AS rn
                    FROM base
                    """);

            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                Assert.assertFalse("the seeded view must start healthy", instance.isInvalid());
                Assert.assertFalse("a quiesced seed owes no window-state rebuild", instance.isWindowStateDirty());

                // Commit 1: three in-order rows. The drain feeds these through the window cursor,
                // which is what leaves the accumulators at 3.
                execute("""
                        INSERT INTO base VALUES
                            ('2027-01-01T00:00:01.000000Z', 1),
                            ('2027-01-01T00:00:02.000000Z', 2),
                            ('2027-01-01T00:00:03.000000Z', 3)
                        """);
                // Commit 2: a row below commit 1's maximum, so the drain classifies it as
                // cross-commit O3 and diverts to o3Replay.
                execute("INSERT INTO base VALUES ('2027-01-01T00:00:00.500000Z', 4)");

                // Both commits are in the sequencer, but only commit 1 queued a refresh task:
                // LiveViewStateStoreImpl gates the notification per base table and commit 2 found
                // the gate closed. A turn driven from that task would stop AT commit 1, so the two
                // commits would land in different turns and the O3 detect would fire having fed
                // nothing - not the shape this regression is about. Consume the task without
                // refreshing; notifyBaseRefreshed observes the newer commit and re-enqueues at
                // commit 2's seqTxn, so the next turn walks BOTH: it feeds commit 1 through the
                // window cursor and only THEN discovers commit 2 is out of order.
                final LiveViewStateStore stateStore = engine.getLiveViewStateStore();
                final LiveViewRefreshTask pendingTask = new LiveViewRefreshTask();
                Assert.assertTrue(
                        "the base commits must have queued a refresh task",
                        stateStore.tryDequeueRefreshTask(pendingTask)
                );
                stateStore.notifyBaseRefreshed(pendingTask, pendingTask.seqTxn);

                // Deliberately NO drainWalQueue() here. The raw-WAL drain reads both commits, but
                // the base TABLE is unapplied, so o3Replay's ensureBaseApplied gate cannot be
                // satisfied and the cycle defers. This is the whole point of the fixture: it makes
                // the apply lag a certainty rather than a race the test would have to win.
                drainJob(job);

                Assert.assertNotEquals(
                        "the cycle must have deferred on base apply lag, or this test is not exercising the gate",
                        Numbers.LONG_NULL,
                        instance.getApplyLagDeferTargetSeqTxn()
                );
                Assert.assertTrue(
                        "a deferred cycle that fed rows through the window cursor must leave the "
                                + "accumulator debt on the instance for the next turn to rebuild",
                        instance.isWindowStateDirty()
                );

                // Let the apply land and the view converge, then assert the view agrees with a
                // from-scratch evaluation of its own SELECT - rn gapless from 1.
                drainWalQueue();
                driveRefreshToQuiescence(job);
            }

            TestUtils.assertSqlCursors(
                    engine,
                    sqlExecutionContext,
                    """
                            (SELECT ts, i, count(*) OVER (
                                PARTITION BY 0
                                ORDER BY ts
                                ROWS BETWEEN 1_000_000 PRECEDING AND CURRENT ROW
                            ) AS rn FROM base) ORDER BY 1""",
                    "(lv) ORDER BY 1",
                    LOG,
                    true
            );
            assertNoRefreshFaults("lv");

            execute("DROP LIVE VIEW lv");
            execute("DROP TABLE base");
        });
    }

    @Test
    public void testCheckpointFreezeDuringLatchHeldRewriteDoesNotDeadlock() throws Exception {
        // Deterministic regression for the CHECKPOINT <-> refresh-worker deadlock.
        // advanceLiveViewConsumedSeqTxn (and the in-band applyLiveViewData reconcile
        // path) rewrite _lv.s while the refresh worker holds the refresh latch. If a
        // latch-held rewrite parked on waitForUnfrozen(), it would wait for an unfreeze
        // only endCheckpoint delivers - and endCheckpoint is never reached, because
        // startCheckpoint is still waiting for the latch the parked worker holds. A
        // permanent hang of CHECKPOINT plus the shared refresh worker. The
        // startCheckpoint latch handshake already serialises the rewrite against the
        // agent's file copy, so the latch-held path must not wait. This forces the
        // window: the worker takes the latch, the agent arms the freeze, then the
        // worker runs the rewrite with the freeze armed.
        //
        // Since startCheckpoint publishes the copy flag only under the latch, the
        // rewrite now runs with the intent armed but the copy flag clear, so a
        // re-introduced waitForUnfrozen() would no longer park here. The
        // structural guarantee has moved to the isFreezeArmed() gate in
        // refreshInstance, which precedes every latch-held rewrite.
        assertMemoryLeak(this::runCheckpointFreezeDuringLatchHeldRewrite);
    }

    @Test
    public void testCheckpointFreezeFreesViewInvalidatedDuringItsHold() throws Exception {
        // An invalidation frees the view's runtime state through a refresh-latch CAS and, when the CAS loses,
        // leaves the free to the latch holder. CHECKPOINT CREATE's startCheckpoint holds the latch while it waits
        // for the view's monitor, which invalidateLiveView holds while it writes _lv.s, so the invalidation's free
        // loses to the freeze. startCheckpoint makes the free once it lets the latch go, as a refresh turn does.
        assertCheckpointFreezeFreesViewInvalidatedDuringItsHold(false);
    }

    @Test
    public void testCheckpointFreezeFreesViewTheBaseInvalidatedDuringItsHold() throws Exception {
        // As testCheckpointFreezeFreesViewInvalidatedDuringItsHold, through the base-table writer's invalidation,
        // which the WAL apply job runs for a base DROP, RENAME, UPDATE or schema change.
        assertCheckpointFreezeFreesViewInvalidatedDuringItsHold(true);
    }

    @Test
    public void testCheckpointFreezeKeepsRuntimeStateOfValidView() throws Exception {
        // startCheckpoint frees a dropped or invalid view's runtime state once it lets the refresh latch go. A valid
        // view keeps its compiled factory, in-memory tier and memory tracker through the freeze, and its window
        // state carries on: the next AA row sums with the AA row before it.
        assertMemoryLeak(() -> {
            final LiveViewInstance instance = createRefreshedFreezeView();
            final RecordCursorFactory factory = instance.getCompiledFactory();
            final LiveViewInMemoryTier tier = instance.getInMemoryTier();
            final MemoryTracker tracker = instance.getMemoryTracker();
            Assert.assertTrue(instance.startCheckpoint(SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER));
            try {
                Assert.assertTrue(instance.isFreezeInProgress());
                Assert.assertSame(factory, instance.getCompiledFactory());
                Assert.assertSame(tier, instance.getInMemoryTier());
                Assert.assertSame(tracker, instance.getMemoryTracker());
            } finally {
                instance.endCheckpoint();
            }
            Assert.assertFalse(instance.isFreezeArmed());

            execute("INSERT INTO base VALUES ('2027-01-01T00:00:03.000000Z', 'AA', 3)");
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }
            assertQuery("SELECT * FROM lv")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tsym\ti\tv
                            2027-01-01T00:00:01.000000Z\tAA\t1\t1.0
                            2027-01-01T00:00:02.000000Z\tBB\t2\t2.0
                            2027-01-01T00:00:03.000000Z\tAA\t3\t4.0
                            """);
            assertNoRefreshFaults("lv");

            execute("DROP LIVE VIEW lv");
            execute("DROP TABLE base");
        });
    }

    @Test
    public void testCheckpointFreezeOfInvalidViewWithNothingLeftToFree() throws Exception {
        // The frees startCheckpoint retries find nothing to do on an invalid view whose own invalidation freed its
        // runtime state, or that was invalidated before a refresh allocated any. Each of two checkpoints in a row
        // publishes its freeze and leaves the view invalid with nothing in memory, and no free fails.
        assertMemoryLeak(() -> {
            final LiveViewEventRecorder events = new LiveViewEventRecorder();
            events.start();
            try {
                assertCheckpointFreezeOfInvalidViewWithNothingLeftToFree(true);
                assertCheckpointFreezeOfInvalidViewWithNothingLeftToFree(false);
                events.assertNotLogged(LiveViewEvent.RUNTIME_STATE_FREE_FAILED);
            } finally {
                events.stop();
            }
        });
    }

    @Test
    public void testCheckpointFreezeReleasesSeedSnapshotOfViewInvalidatedDuringItsHold() throws Exception {
        // A seeding view pins its base snapshot across sweep turns, and the free of an invalidated view returns it
        // to the pool. As in testCheckpointFreezeFreesViewInvalidatedDuringItsHold, the invalidation's free loses to
        // a checkpoint freeze, which returns the snapshot once it lets the refresh latch go.
        // One row per sweep turn, so the sweep yields with its snapshot pinned.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosTimestampDriver.floor(CLOCK_START));
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                        ('2025-01-01T00:00:01.000000Z', 'AA', 1),
                        ('2025-01-02T00:00:01.000000Z', 'AA', 2),
                        ('2025-01-03T00:00:01.000000Z', 'BB', 3)
                    """);
            drainWalQueue();
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms IN MEMORY 60s START FROM BEGINNING AS " + FREEZE_VIEW_SQL);
            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                for (int pass = 0; pass < SEED_COMPLETION_PASSES && instance.getSeedBaseReader() == null; pass++) {
                    job.run();
                }
            }
            Assert.assertEquals(LiveViewState.SEED_STATE_SEEDING, instance.getStateReader().getSeedState());
            Assert.assertNotNull("the sweep must yield with its base snapshot pinned", instance.getSeedBaseReader());

            final AtomicBoolean isFrozen = new AtomicBoolean();
            final AtomicReference<Throwable> agentError = new AtomicReference<>();
            final Thread agent = newCheckpointAgentThread(instance, isFrozen, agentError);
            synchronized (instance) {
                agent.start();
                awaitAgentBlockedHoldingTheLatch(agent, instance);
                engine.invalidateLiveView(instance, FREEZE_HOLD_REASON);
                Assert.assertTrue(instance.isInvalid());
                Assert.assertNotNull("the invalidation's free must lose to the freeze", instance.getSeedBaseReader());
                Assert.assertNotNull(instance.getCompiledFactory());
                Assert.assertNotNull(instance.getMemoryTracker());
            }
            joinWithoutError(agent, agentError);
            Assert.assertTrue("the freeze of a view that is not dropped must be published", isFrozen.get());
            Assert.assertTrue(instance.isFreezeInProgress());
            Assert.assertTrue(instance.isInvalid());
            Assert.assertEquals(LiveViewState.SEED_STATE_SEEDING, instance.getStateReader().getSeedState());
            assertRuntimeStateFreed(instance);
            instance.endCheckpoint();
            Assert.assertFalse(instance.isFreezeArmed());

            execute("DROP LIVE VIEW lv");
            Assert.assertNull(engine.getLiveViewRegistry().getViewInstance("lv"));
            execute("DROP TABLE base");
        });
    }

    @Test
    public void testCheckpointFreezeRequestDoesNotParkAnInvalidator() throws Exception {
        // The three-way stall. A refresh turn holds the refresh latch (in production it
        // is inside waitForApply, waiting for ApplyWal2TableJob). CHECKPOINT CREATE
        // requests a freeze and waits for that latch, holding the database-wide WAL
        // purge lock. Meanwhile the WAL apply worker - holding the base table's
        // TableWriter - reaches invalidateLiveViewsForBaseTable and parks in
        // waitForUnfrozen(). Apply then cannot advance, so the refresh turn cannot
        // finish, so the freeze cannot be taken: A waits on B waits on C waits on A.
        //
        // startCheckpoint therefore publishes only its INTENT before waiting for the
        // latch, and the copy flag waitForUnfrozen() parks on afterwards, under the
        // latch. An invalidator must sail straight through while the request is still
        // waiting. Before that split it parked here indefinitely.
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosTimestampDriver.floor(CLOCK_START));
            execute("DROP LIVE VIEW IF EXISTS lv");
            execute("DROP TABLE IF EXISTS base");
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms IN MEMORY 60s START FROM NOW AS " +
                    "SELECT ts, sym, sum(i) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) AS v FROM base");

            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);
            final TableToken baseToken = engine.verifyTableName("base");

            final ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
            final CountDownLatch invalidatorReturned = new CountDownLatch(1);

            // Stand in for the refresh turn parked in waitForApply.
            Assert.assertTrue("test setup must take the refresh latch", instance.tryLockForRefresh());
            final Thread agent = new Thread(
                    () -> {
                        try {
                            instance.startCheckpoint(SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
                        } catch (Throwable th) {
                            errors.add(th);
                        } finally {
                            clearWorkerThreadLocals();
                        }
                    },
                    "lv-checkpoint-agent"
            );
            final Thread invalidator = new Thread(
                    () -> {
                        try {
                            engine.invalidateLiveViewsForBaseTable(baseToken, "test apply-worker invalidation");
                            invalidatorReturned.countDown();
                        } catch (Throwable th) {
                            errors.add(th);
                        } finally {
                            clearWorkerThreadLocals();
                        }
                    },
                    "lv-apply-worker"
            );
            try {
                agent.start();
                // Fence on the freeze INTENT, which both orderings publish before waiting
                // for the latch. That is strictly tighter than probing the agent's stack,
                // which can observe startCheckpoint before it has published anything. What
                // must not appear here is the copy flag - that is the whole property.
                TestUtils.assertEventually(() -> Assert.assertTrue(
                        "the checkpoint agent must have armed the freeze intent",
                        instance.isFreezeArmed()
                ), 30);
                Assert.assertFalse(
                        "the copy flag must not be published while the latch is held",
                        instance.isFreezeInProgress()
                );

                invalidator.start();
                Assert.assertTrue(
                        "the invalidator parked behind a freeze that is itself waiting for the refresh latch",
                        invalidatorReturned.await(30, TimeUnit.SECONDS)
                );
            } finally {
                instance.unlockAfterRefresh();
                agent.join(30_000);
                invalidator.join(30_000);
                if (instance.isFreezeArmed()) {
                    instance.endCheckpoint();
                }
            }

            Assert.assertFalse("checkpoint agent thread did not finish", agent.isAlive());
            if (!errors.isEmpty()) {
                throw new RuntimeException("worker thread failed", errors.peek());
            }

            execute("DROP LIVE VIEW lv");
            execute("DROP TABLE base");
        });
    }

    @Test
    public void testCheckpointFreezeWaitIsCancellable() throws Exception {
        // CHECKPOINT CREATE holds the database-wide WAL purge lock while it waits for a
        // view's refresh latch, so an unbounded uninterruptible wait there blocks purge
        // for every table. The wait polls the statement's circuit breaker, which is what
        // lets CANCEL QUERY (and shutdown) abort it. On that abort nothing may be left
        // frozen: a stranded freeze intent would silently stop the view refreshing for
        // the process's life.
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosTimestampDriver.floor(CLOCK_START));
            execute("DROP LIVE VIEW IF EXISTS lv");
            execute("DROP TABLE IF EXISTS base");
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms IN MEMORY 60s START FROM NOW AS " +
                    "SELECT ts, sym, sum(i) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) AS v FROM base");

            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);

            final AtomicBooleanCircuitBreaker circuitBreaker = new AtomicBooleanCircuitBreaker(engine);
            circuitBreaker.cancel();

            // Hold the latch so the wait cannot complete, then let the breaker end it.
            Assert.assertTrue("test setup must take the refresh latch", instance.tryLockForRefresh());
            try {
                instance.startCheckpoint(circuitBreaker);
                Assert.fail("a tripped circuit breaker must abort the freeze wait");
            } catch (CairoException e) {
                Assert.assertTrue("expected a cancellation, got: " + e.getFlyweightMessage(), e.isCancellation());
            } finally {
                instance.unlockAfterRefresh();
            }

            Assert.assertFalse("an aborted freeze must not strand its intent", instance.isFreezeArmed());
            Assert.assertFalse("an aborted freeze must not publish the copy flag", instance.isFreezeInProgress());
            // The latch is free again, so a later checkpoint still works.
            Assert.assertTrue(instance.startCheckpoint(SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER));
            Assert.assertTrue(instance.isFreezeInProgress());
            instance.endCheckpoint();

            execute("DROP LIVE VIEW lv");
            execute("DROP TABLE base");
        });
    }

    @Test
    public void testConcurrentCheckpointDuringRefresh() throws Exception {
        // A checkpoint-agent thread cycles startCheckpoint/endCheckpoint on the
        // view (the DatabaseCheckpointAgent freeze handshake) while a refresh
        // driver maintains the view and writers ingest. The freeze gate must
        // serialise against the worker: each frozen turn is skipped and resumes
        // after endCheckpoint, so no _lv.s / on-disk tier advance is torn. After
        // every thread joins and the refresh quiesces single-threaded, the view
        // still equals the from-scratch recompute.
        final Rnd rnd = TestUtils.generateRandom(LOG);
        assertMemoryLeak(() -> runCheckpointDuringRefresh(rnd, 4, 800, CheckpointSoakTeardown.NONE));
    }

    @Test
    public void testConcurrentCheckpointDuringRefreshThenDrop() throws Exception {
        // As testConcurrentCheckpointDuringRefresh, with DROP LIVE VIEW on another thread at a random cycle of the
        // checkpoint agent while the refresh driver and the writers run, and a thread that holds the view's monitor
        // on and off, as the view's state file writers do, which keeps the agent on the refresh latch while it waits
        // for the monitor. The drop closes the view it unregistered through a refresh-latch CAS, and whichever holder
        // that close loses to - a refresh turn, or the agent's freeze, refused once the view is dropped - closes the
        // view once it lets the latch go: nothing of the view stays in memory, and the leak check passes with no
        // close of the test's own.
        final Rnd rnd = TestUtils.generateRandom(LOG);
        assertMemoryLeak(() -> runCheckpointDuringRefresh(rnd, 4, 800, CheckpointSoakTeardown.DROP));
    }

    @Test
    public void testConcurrentCheckpointDuringRefreshThenInvalidation() throws Exception {
        // As testConcurrentCheckpointDuringRefreshThenDrop, with an invalidation of the view, the base-table writer's
        // or invalidateLiveView's, in place of the drop. Whichever holder of the refresh latch the invalidation's free
        // loses to - a refresh turn or the agent's freeze - makes the free once it lets the latch go: the view ends
        // invalid with nothing in memory.
        final Rnd rnd = TestUtils.generateRandom(LOG);
        assertMemoryLeak(() -> runCheckpointDuringRefresh(rnd, 4, 800, CheckpointSoakTeardown.INVALIDATION));
    }

    @Test
    public void testConcurrentCreateDuringIngestion() throws Exception {
        // CREATE LIVE VIEW ... SEED races concurrent base ingestion.
        final Rnd rnd = TestUtils.generateRandom(LOG);
        assertMemoryLeak(() -> runCreateDuringIngestion(rnd, 4, 700));
    }

    @Test
    public void testConcurrentDropDuringSeed() throws Exception {
        // DROP LIVE VIEW races a refresh driver that is still driving the SEED
        // sweep while writers ingest the suffix. This tears down the seed state
        // (sweep cursor, sealed seed boundaries, in-mem tier) mid-sweep, a path
        // the non-seed DROP-during-refresh test never reaches. Whatever the
        // interleaving, the drop must leave the registry empty and the base table
        // intact, with no leak or crash. An invalidation of the base's views races
        // the drop too, and never writes the state file of the view the drop marked
        // dropped.
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final InvalidationAfterDropCount invalidationsAfterDrop = new InvalidationAfterDropCount();
        assertMemoryLeak(invalidationsAfterDrop, () -> runDropDuringSeed(rnd, 4, 700, invalidationsAfterDrop));
    }

    @Test
    public void testConcurrentDropDuringRefresh() throws Exception {
        // DROP LIVE VIEW races a refresh-driver thread pumping the refresh job, and an
        // invalidation of the base's views, which never writes the state file of the
        // view the drop marked dropped.
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final InvalidationAfterDropCount invalidationsAfterDrop = new InvalidationAfterDropCount();
        assertMemoryLeak(invalidationsAfterDrop, () -> runDropDuringRefresh(rnd, 4, 700, invalidationsAfterDrop));
    }

    @Test
    public void testConcurrentMultiViewRefresh() throws Exception {
        // Two live views with different shapes over the same base, maintained by a
        // single refresh driver while four writers ingest concurrently. One base
        // commit fans out to both views (getViewsForBaseTable) and each carries its
        // own per-view refresh latch, so the driver advances both independently
        // under the cross-writer O3 stream. After quiescence both views must equal
        // their from-scratch recomputes.
        final Rnd rnd = TestUtils.generateRandom(LOG);
        assertMemoryLeak(() -> runMultiViewConcurrent(rnd, 4, 800));
    }

    @Test
    public void testConcurrentRefreshCannotInvalidateFromStaleBaseHead() throws Exception {
        // The fallback worker used to read the base head first and the volatile view watermark
        // second, without the per-view refresh latch. Freeze it BETWEEN those two reads, publish a
        // new base commit, and let a notification worker consume that commit. The freeze point is
        // what gives this test its force: the commit lands after one operand is captured and before
        // the other, so the two read orders disagree. In the correct order the watermark is already
        // captured (old) and the base head is read after (new), which is coherent; in the racy order
        // the base head is captured (old) and the watermark is read after (new), and that mixed-time
        // pair durably invalidates a healthy view. Assert the view survives.
        assertMemoryLeak(() -> {
            setCurrentMicros(0);
            execute("CREATE TABLE base (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS
                    SELECT ts, x, count(*) OVER (
                        PARTITION BY 0
                        ORDER BY ts
                        ROWS BETWEEN 1_000_000 PRECEDING AND CURRENT ROW
                    ) AS rn
                    FROM base
                    """);

            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);
            try (LiveViewRefreshJob seedJob = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(seedJob, "lv");
            }
            Assert.assertFalse("the seeded view must start healthy", instance.isInvalid());
            final long processedBefore = instance.getLastProcessedSeqTxn();
            final LiveViewStateStore stateStore = engine.getLiveViewStateStore();
            final LiveViewRefreshTask staleTask = new LiveViewRefreshTask();
            while (stateStore.tryDequeueRefreshTask(staleTask)) {
                stateStore.notifyBaseRefreshed(staleTask, staleTask.seqTxn);
            }

            // The idle fallback scan is sharded by table id (LiveViewRegistry.getShardedViews), so the
            // fallback worker reaches the ahead guard only for the views it owns. It owns this one today
            // - setUpCairo resets the table id generator per test, making base=1 and lv=2 - but pin the
            // assumption here. Without this, a fixture edit that shifts lv's id (one more CREATE TABLE
            // ahead of it) would surface as the 30s guardReadsSplit timeout below, which names the latch
            // rather than the shard it actually lost.
            final int fallbackWorkerId = 0;
            final int workerCount = 2;
            Assert.assertEquals(
                    "the fallback worker must own the lv shard, or its scan never reaches the ahead guard",
                    fallbackWorkerId,
                    Math.floorMod(instance.getLiveViewToken().getTableId(), workerCount)
            );

            final CountDownLatch guardReadsSplit = new CountDownLatch(1);
            final CountDownLatch releaseFallback = new CountDownLatch(1);
            final ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
            try (
                    LiveViewRefreshJob fallbackJob = new LiveViewRefreshJob(fallbackWorkerId, workerCount, engine, 1);
                    LiveViewRefreshJob notificationJob = new LiveViewRefreshJob(1, workerCount, engine, 1)
            ) {
                hooks(fallbackJob).setSimulateBaseCommitBetweenAheadGuardReads(() -> {
                    guardReadsSplit.countDown();
                    try {
                        if (!releaseFallback.await(30, TimeUnit.SECONDS)) {
                            throw new AssertionError("timed out waiting to release fallback scan");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError("fallback scan interrupted", e);
                    }
                });
                final Thread fallbackThread = new Thread(() -> {
                    try {
                        fallbackJob.processNotificationsForTest();
                    } catch (Throwable t) {
                        errors.add(t);
                        guardReadsSplit.countDown();
                    } finally {
                        clearWorkerThreadLocals();
                    }
                }, "lv-stale-base-head-scan");
                fallbackThread.start();
                try {
                    Assert.assertTrue(
                            "fallback scan did not stop between the two ahead-guard reads",
                            guardReadsSplit.await(30, TimeUnit.SECONDS)
                    );
                    if (!errors.isEmpty()) {
                        throw new RuntimeException("fallback scan thread failed", errors.peek());
                    }
                    execute("INSERT INTO base VALUES ('2026-06-01T00:00:00.000000Z', 1)");
                    Assert.assertTrue("the notification worker must consume the new commit",
                            notificationJob.processNotificationsForTest());
                    Assert.assertTrue(
                            "the notification worker must advance the view before the fallback resumes",
                            instance.getLastProcessedSeqTxn() > processedBefore
                    );
                    // The guard compares the watermark against max(cached head, writerTxn), so a
                    // read-order swap only shows while the base apply trails the view. Nothing
                    // drains the WAL queue here; pin that, or a fixture edit that applies the
                    // commit first leaves this test green under the swap.
                    Assert.assertTrue(
                            "the base writerTxn must trail the view watermark, or a read-order swap in the ahead guard goes undetected",
                            engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("base")).getWriterTxn()
                                    < instance.getLastProcessedSeqTxn()
                    );
                } finally {
                    releaseFallback.countDown();
                    fallbackThread.join(30_000);
                }
                Assert.assertFalse("fallback scan thread did not finish", fallbackThread.isAlive());
            }
            if (!errors.isEmpty()) {
                throw new RuntimeException("fallback scan thread failed", errors.peek());
            }

            Assert.assertFalse(
                    "a fresh base commit processed concurrently with the fallback scan must not invalidate the live view",
                    instance.isInvalid()
            );
            execute("DROP LIVE VIEW lv");
            execute("DROP TABLE base");
        });
    }

    @Test
    public void testConcurrentRefreshDuringIngestion() throws Exception {
        // A refresh-driver thread maintains the view while four writers ingest.
        final Rnd rnd = TestUtils.generateRandom(LOG);
        assertMemoryLeak(() -> runConcurrent(rnd, 0, 4, 800, false, true));
    }

    @Test
    public void testCreateRollbackAfterABaseInvalidationWhoseStateFileGrowthFailed() throws Exception {
        // As testCreateRollbackWaitsForABaseInvalidationWritingTheStateFile, with a reason longer than a page: the
        // base-table writer's open of the view's state file succeeds, and the growth of the file past its first page
        // that the reason needs fails. The writer logs the failure once and closes the file it opened all the same
        // before it lets the view's monitor go; the view flips invalid in memory, and the rollback still waits for the
        // writer and leaves nothing behind.
        assertCreateRollbackWaitsForAnInvalidationWritingTheStateFile(
                true,
                BASE_REASON + ' ' + "x".repeat((int) Files.PAGE_SIZE),
                StateFileWriteFailure.GROWTH
        );
    }

    @Test
    public void testCreateRollbackAfterABaseInvalidationWhoseStateFileWriteFailed() throws Exception {
        // As testCreateRollbackWaitsForABaseInvalidationWritingTheStateFile, and the base-table writer's open of the
        // view's state file fails. The view flips invalid in memory all the same, the failure is logged once, and the
        // rollback still waits for the writer and leaves nothing behind.
        assertCreateRollbackWaitsForAnInvalidationWritingTheStateFile(true, BASE_REASON, StateFileWriteFailure.OPEN);
    }

    @Test
    public void testCreateRollbackDoesNotWaitForACheckpointFreeze() throws Exception {
        // A checkpoint freeze of the view a failing CREATE LIVE VIEW published holds the base-table writer, which
        // invalidated lv0 and waits for the freeze to end, with the view's monitor released. The rollback marks the
        // view dropped and tears it down without waiting for the freeze: no checkpoint copies a view whose name never
        // committed. Once the freeze ends, the writer finds the view dropped and writes nothing.
        final LiveViewStateFileFault fault = new LiveViewStateFileFault();
        assertMemoryLeak(fault, () -> {
            final LiveViewEventRecorder events = new LiveViewEventRecorder();
            events.start();
            try {
                final TableToken baseToken = createRollbackFixture(true);
                final AtomicReference<LiveViewInstance> partialRef = new AtomicReference<>();
                final AtomicReference<Thread> invalidatorRef = new AtomicReference<>();
                final AtomicReference<Throwable> invalidatorError = new AtomicReference<>();
                final AtomicReference<Throwable> createError = new AtomicReference<>();
                registerBaseTableFault = () -> {
                    final LiveViewInstance partial = engine.getLiveViewRegistry().getViewInstance("lv");
                    Assert.assertNotNull("the CREATE must have published the view", partial);
                    partialRef.set(partial);
                    fault.watchStateFile(partial);
                    Assert.assertTrue(partial.startCheckpoint(SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER));
                    final Thread invalidator = startThread(
                            "lv-invalidator",
                            invalidatorError,
                            () -> engine.invalidateLiveViewsForBaseTable(baseToken, BASE_REASON)
                    );
                    invalidatorRef.set(invalidator);
                    awaitWaiting(invalidator);
                    throw CairoException.critical(0).put(CREATE_FAILURE);
                };
                final Thread creator;
                try {
                    creator = startCreateThread(createError);
                    creator.join(THREAD_JOIN_MILLIS);
                } finally {
                    registerBaseTableFault = null;
                }
                final LiveViewInstance partial = partialRef.get();
                Assert.assertNotNull("the CREATE must have published the view", partial);
                try {
                    Assert.assertFalse("the rollback must not wait for a checkpoint freeze", creator.isAlive());
                    Assert.assertTrue(partial.isFreezeInProgress());
                    Assert.assertTrue(partial.isDropped());
                } finally {
                    partial.endCheckpoint();
                }
                assertCreateFailedAfterPublishing(createError.get());
                joinWithoutError(invalidatorRef.get(), invalidatorError);
                Assert.assertEquals(0, fault.getStateFileOpensAfterDrop());
                Assert.assertEquals(0, fault.getOpenStateFileFdCount());
                Assert.assertFalse("an invalidation must not flip a view the rollback marked dropped", partial.isInvalid());
                Assert.assertNull(partial.getInvalidationReason());
                final LiveViewInstance sibling = engine.getLiveViewRegistry().getViewInstance("lv0");
                Assert.assertTrue(sibling.isInvalid());
                TestUtils.assertEquals(BASE_REASON, sibling.getInvalidationReason());
                assertCreateRolledBackCleanly(events, partial.getLiveViewToken().getDirName(), 0, BASE_REASON);
            } finally {
                events.stop();
            }
        });
    }

    @Test
    public void testCreateRollbackFencesARefreshTurnThatTakesTheMonitor() throws Exception {
        // A refresh worker holds the refresh latch of the view a failing CREATE LIVE VIEW published and, once the
        // rollback marked the view dropped, takes the view's monitor, as persistState does under the latch. The mark
        // lets the monitor go before the rollback waits for the latch, so the worker gets through, lets the latch go,
        // and the rollback ends: no deadlock.
        assertMemoryLeak(() -> {
            final LiveViewEventRecorder events = new LiveViewEventRecorder();
            events.start();
            try {
                createRollbackFixture(false);
                final CountDownLatch instanceRegistered = new CountDownLatch(1);
                final CountDownLatch workerLatched = new CountDownLatch(1);
                final CountDownLatch viewMarked = new CountDownLatch(1);
                final AtomicReference<LiveViewInstance> partialRef = new AtomicReference<>();
                final AtomicReference<Throwable> workerError = new AtomicReference<>();
                final AtomicReference<Throwable> createError = new AtomicReference<>();
                final Thread worker = startThread("lv-refresh-worker", workerError, () -> {
                    awaitLatch(instanceRegistered, "the CREATE never published the view");
                    final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                    Assert.assertNotNull("the worker must see the published view", instance);
                    Assert.assertTrue(instance.tryLockForRefresh());
                    try {
                        workerLatched.countDown();
                        awaitLatch(viewMarked, "the rollback never marked the view dropped");
                        synchronized (instance) {
                            Assert.assertTrue(instance.isDropped());
                        }
                    } finally {
                        instance.unlockAfterRefresh();
                        instance.tryCloseIfDropped();
                    }
                });
                registerBaseTableFault = () -> {
                    partialRef.set(engine.getLiveViewRegistry().getViewInstance("lv"));
                    instanceRegistered.countDown();
                    awaitLatch(workerLatched, "the refresh worker never took the view's refresh latch");
                    throw CairoException.critical(0).put(CREATE_FAILURE);
                };
                // Right after the mark, ahead of the fence.
                engine.setLiveViewCreateRollbackHooks(viewMarked::countDown, null);
                final Thread creator;
                try {
                    creator = startCreateThread(createError);
                    creator.join(THREAD_JOIN_MILLIS);
                    worker.join(THREAD_JOIN_MILLIS);
                } finally {
                    registerBaseTableFault = null;
                    engine.setLiveViewCreateRollbackHooks(null, null);
                }
                Assert.assertFalse("the rollback must not deadlock with a refresh turn", creator.isAlive());
                joinWithoutError(worker, workerError);
                assertCreateFailedAfterPublishing(createError.get());
                final LiveViewInstance partial = partialRef.get();
                Assert.assertTrue(partial.isDropped());
                Assert.assertFalse(partial.isInvalid());
                assertCreateRolledBackCleanly(events, partial.getLiveViewToken().getDirName(), 0, null);
            } finally {
                events.stop();
            }
        });
    }

    @Test
    public void testCreateRollbackFencesLateRefreshAndKeepsLifecycleBounded() throws Exception {
        // createLiveView publishes the instance into the registry the refresh worker
        // iterates (registerView -> getViews) BEFORE the CREATE commits. If a later
        // CREATE step throws, the rollback must not free the instance off-latch. A
        // worker that has latched the fresh instance and is installing its runtime
        // state would then either race close() into a UAF, or (the case reproduced
        // here) leak that state: the off-latch close() sets isClosed, so the worker's
        // finally-hook tryCloseIfDropped short-circuits and never frees. The fix routes
        // the rollback through the DROP path's latch-aware teardown, so the free defers
        // to that finally hook.
        //
        // This forces exactly that window: registerBaseTable (the step right after
        // registerView) throws while a worker holds the refresh latch on the fresh
        // instance. Pre-fix the tier the worker installs after the teardown leaks
        // (assertMemoryLeak fails); post-fix the worker's tryCloseIfDropped frees it.
        final CountDownLatch instanceRegistered = new CountDownLatch(1);
        final CountDownLatch workerLatched = new CountDownLatch(1);
        final CountDownLatch workerMayWrite = new CountDownLatch(1);
        final CountDownLatch workerWroteLifecycleState = new CountDownLatch(1);
        final AtomicLong workerLifecycleIdentity = new AtomicLong();
        final ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();

        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");

            final Thread worker = new Thread(() -> {
                LiveViewInstance instance = null;
                boolean isRefreshLocked = false;
                try {
                    if (!instanceRegistered.await(30, TimeUnit.SECONDS)) {
                        throw new AssertionError("timed out waiting for CREATE to register the instance");
                    }
                    instance = engine.getLiveViewRegistry().getViewInstance("lv");
                    Assert.assertNotNull("worker must see the registered instance", instance);
                    // Mirror refreshInstance: take the latch, clear the fresh-instance
                    // guards (all false), then hold it across the teardown.
                    Assert.assertTrue(instance.tryLockForRefresh());
                    isRefreshLocked = true;
                    Assert.assertFalse(instance.isDropped());
                    workerLatched.countDown();
                    // The rollback hook releases us immediately before the fence. The CREATE
                    // catch must mark the instance dropped and fence this latch before it resets
                    // publication purge state; otherwise this late mutation can repopulate it.
                    if (!workerMayWrite.await(30, TimeUnit.SECONDS)) {
                        throw new AssertionError("timed out waiting for CREATE rollback coordination");
                    }
                    final LongList pendingRetirements = new LongList();
                    pendingRetirements.add(17);
                    final long lifecycleIdentity = instance.getLifecycleIdentity();
                    workerLifecycleIdentity.set(lifecycleIdentity);
                    engine.getLiveViewCheckpointPurgeState().markReconciled(lifecycleIdentity);
                    engine.getLiveViewCheckpointPurgeState().replacePendingRetirements(
                            lifecycleIdentity,
                            pendingRetirements
                    );
                    final IntList types = new IntList(1);
                    types.add(ColumnType.LONG);
                    instance.setInMemoryTier(new LiveViewInMemoryTier(types, 0, 4096L));
                    workerWroteLifecycleState.countDown();
                } catch (Throwable th) {
                    errors.add(th);
                } finally {
                    // Mirror refreshInstance's finally hook even if fixture setup fails, so
                    // the rollback fence cannot deadlock on an abandoned latch.
                    if (isRefreshLocked) {
                        instance.unlockAfterRefresh();
                        instance.tryCloseIfDropped();
                    }
                    clearWorkerThreadLocals();
                }
            }, "lv-refresh-worker");

            // Arm the class's state-store wrapper (installed via the engine's own
            // createLiveViewStateStore hook in setUpStatic). registerBaseTable, the step right after
            // registerView, releases the worker to latch the instance, waits for it to hold the
            // latch, then throws - so the rollback teardown runs against a latched instance.
            engine.setLiveViewCreateRollbackHooks(
                    workerMayWrite::countDown,
                    () -> {
                        workerMayWrite.countDown();
                        try {
                            if (!workerWroteLifecycleState.await(30, TimeUnit.SECONDS)) {
                                throw new AssertionError("late refresh did not write purge state after reset");
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new RuntimeException(e);
                        }
                    }
            );
            registerBaseTableFault = () -> {
                instanceRegistered.countDown();
                try {
                    if (!workerLatched.await(30, TimeUnit.SECONDS)) {
                        throw new AssertionError("refresh worker did not acquire the instance latch");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
                throw CairoException.critical(0).put("injected registerBaseTable failure");
            };

            worker.start();
            boolean threw = false;
            try {
                execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms IN MEMORY 60s START FROM NOW AS " +
                        "SELECT ts, sym, i, sum(i) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) AS v FROM base");
            } catch (Throwable expected) {
                threw = true; // the injected registerBaseTable failure rolls the CREATE back
            } finally {
                registerBaseTableFault = null;
                engine.setLiveViewCreateRollbackHooks(null, null);
            }

            worker.join(30_000);
            Assert.assertFalse("refresh worker did not finish", worker.isAlive());
            if (!errors.isEmpty()) {
                throw new RuntimeException("worker thread failed", errors.peek());
            }
            Assert.assertTrue("CREATE LIVE VIEW must fail when registerBaseTable throws", threw);
            // The rollback removed the half-built view; the name is free to reuse.
            Assert.assertFalse(engine.getLiveViewRegistry().hasView("lv"));
            final int activeGenerationCount =
                    engine.getLiveViewCheckpointPurgeState().getActiveGenerationCountForTest();
            final int pendingRetirementIdentity = activeGenerationCount == 0
                    ? 0
                    : engine.getLiveViewCheckpointPurgeState().getPendingRetirementIdentityForTest(
                    workerLifecycleIdentity.get()
            );
            final int retirementPoolSize =
                    engine.getLiveViewCheckpointPurgeState().getRetirementPoolSizeForTest();
            Assert.assertEquals(
                    "CREATE rollback must prune purge state seeded by a late refresh"
                            + " [activeGenerationCount=" + activeGenerationCount
                            + ", pendingRetirementIdentity=" + pendingRetirementIdentity
                            + ", retirementPoolSize=" + retirementPoolSize + ']',
                    0,
                    activeGenerationCount
            );
            Assert.assertEquals("CREATE rollback must retain one reusable pending-list shell", 1, retirementPoolSize);

            // Every retry publishes a distinct instance before the same deterministic failure.
            // None may leave a live lifecycle entry or grow the one-shell pool.
            registerBaseTableFault = () -> {
                throw CairoException.critical(0).put("injected repeated registerBaseTable failure");
            };
            try {
                for (int i = 0; i < 16; i++) {
                    try {
                        execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM NOW AS " +
                                "SELECT ts, sym, i, sum(i) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) AS v FROM base");
                        Assert.fail("expected injected CREATE failure");
                    } catch (CairoException expected) {
                        TestUtils.assertContains(expected.getFlyweightMessage(), "injected repeated registerBaseTable failure");
                    }
                    Assert.assertFalse(engine.getLiveViewRegistry().hasView("lv"));
                    Assert.assertEquals(0, engine.getLiveViewCheckpointPurgeState().getActiveGenerationCountForTest());
                    Assert.assertEquals(1, engine.getLiveViewCheckpointPurgeState().getRetirementPoolSizeForTest());
                }
            } finally {
                registerBaseTableFault = null;
            }

            execute("DROP TABLE base");
        });
    }

    @Test
    public void testCreateRollbackWaitsForABaseInvalidationWritingTheStateFile() throws Exception {
        // The base-table writer, which a base DROP, RENAME, UPDATE or schema change runs, invalidates lv0 and then
        // the view a failing CREATE LIVE VIEW published, and holds that view's monitor inside its open of the view's
        // state file when the CREATE's rollback marks the view dropped.
        assertCreateRollbackWaitsForAnInvalidationWritingTheStateFile(true, BASE_REASON, StateFileWriteFailure.NONE);
    }

    @Test
    public void testCreateRollbackWaitsForAnInvalidationWritingTheStateFile() throws Exception {
        // As testCreateRollbackWaitsForABaseInvalidationWritingTheStateFile, through invalidateLiveView, which a
        // refresh worker runs off the refresh latch.
        assertCreateRollbackWaitsForAnInvalidationWritingTheStateFile(false, ROLLBACK_REASON, StateFileWriteFailure.NONE);
    }

    @Test
    public void testRetryPendingApplyFreesRuntimeStateOfInvalidatedView() throws Exception {
        // Invalidation frees a view's runtime state (factory, maps, tier, tracker) through a
        // refresh-latch CAS. If that CAS loses because retryPendingLiveViewApply holds the latch,
        // the invalidator relies on the latch holder's finally to free instead - exactly as the
        // main refresh finally does. Without that mirror the invalid view's runtime state strands
        // until DROP or shutdown. Here the view is invalid while its installed tier is still
        // present (the leftover the losing CAS could not reclaim); retryPendingLiveViewApply's
        // finally must free it.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms IN MEMORY 60s START FROM NOW AS " +
                    "SELECT ts, sym, i, sum(i) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) AS v FROM base");
            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull("the created view must be registered", instance);

            // Install a native-memory-backed tier as the runtime state that must be reclaimed.
            Assert.assertNull("a never-refreshed view has no tier yet", instance.getInMemoryTier());
            final IntList types = new IntList(1);
            types.add(ColumnType.LONG);
            instance.setInMemoryTier(new LiveViewInMemoryTier(types, 0, 4096L));

            // Invalidate the view but leave its runtime state in place - the leftover a concurrent
            // invalidator's own tryFreeRuntimeStateIfInvalid could not free because the refresh
            // latch was held by this helper.
            instance.markInvalid("injected", 0);

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                job.retryPendingLiveViewApplyForTest(instance);
            }
            Assert.assertNull(
                    "retryPendingLiveViewApply's finally must free the invalid view's runtime tier",
                    instance.getInMemoryTier()
            );

            execute("DROP LIVE VIEW lv");
            execute("DROP TABLE base");
        });
    }

    @Test
    public void testDemoteRefusedMintDoesNotInvalidateView() throws Exception {
        // Deterministic regression for the live-view commit demote fence (17a1f40e08).
        // Every LV commit family routes through fencedLiveViewCommit, which fires the
        // role-switch mint observer inside the role-switch read-lock hold at the exact
        // WAL externalization point. A witness that throws the read-only authorization
        // error there models a PRIMARY-to-REPLICA demote winning the race - the fence's
        // in-lock isReadOnlyMode() re-check (or getWalWriter's eager check) refusing the
        // mint. handleRefreshFailure must classify that authorization refusal as
        // retry-later and NEVER invalidate: a live view is derived state the new primary
        // recomputes forward, and invalidation is durable/sticky with no replica-side
        // recovery, so a demote refusal must not brick the view locally. Once the demote
        // clears, the same view must resume and converge to the from-scratch recompute.
        assertMemoryLeak(this::runDemoteRefusedMintDoesNotInvalidate);
    }

    @Test
    public void testCheckpointRefusesDroppedLiveView() throws Exception {
        // C2, lookup-before-drop half of the checkpoint/drop handshake: if a concurrent
        // DROP LIVE VIEW has already marked the instance dropped, a checkpoint freeze
        // started afterwards must be REFUSED, so DatabaseCheckpointAgent skips the view
        // rather than freeze (and copy) a directory whose file teardown is imminent. A
        // refused freeze must leave freezeInProgress clear.
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosTimestampDriver.floor(CLOCK_START));
            execute("DROP LIVE VIEW IF EXISTS lv");
            execute("DROP TABLE IF EXISTS base");
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms IN MEMORY 60s START FROM NOW AS " +
                    "SELECT ts, sym, sum(i) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) AS v FROM base");

            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);

            // A DROP marked the instance dropped first; the agent looks it up and only now
            // calls startCheckpoint. It must observe the drop and refuse the freeze.
            instance.markAsDropped();
            instance.startCheckpoint(SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
            Assert.assertFalse(
                    "startCheckpoint on a dropped instance must not set freezeInProgress",
                    instance.isFreezeInProgress()
            );
            Assert.assertFalse(
                    "a refused freeze must not leave its intent behind either, or refresh stops",
                    instance.isFreezeArmed()
            );

            // Finish the drop cleanly (no freeze to wait out) and drop the base.
            engine.dropLiveView("lv", AllowAllSecurityContext.INSTANCE);
            Assert.assertFalse(engine.getLiveViewRegistry().hasView("lv"));
            execute("DROP TABLE base");
        });
    }

    @Test
    public void testDropLiveViewWaitsForCheckpointFreeze() throws Exception {
        // C2, freeze-before-drop half of the checkpoint/drop handshake: with a
        // DatabaseCheckpointAgent freeze in progress (startCheckpoint published), a
        // concurrent DROP LIVE VIEW must PARK in markDroppedAndAwaitCheckpoint ->
        // waitForUnfrozen and only tear the view's files down after endCheckpoint clears
        // the freeze. A broken handshake lets the drop delete _lv / _lv.s / _meta while
        // the agent is mid-copy, aborting the whole checkpoint or corrupting the snapshot.
        final AtomicBoolean dropReturned = new AtomicBoolean(false);
        final CountDownLatch dropStarted = new CountDownLatch(1);
        final ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();

        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosTimestampDriver.floor(CLOCK_START));
            execute("DROP LIVE VIEW IF EXISTS lv");
            execute("DROP TABLE IF EXISTS base");
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms IN MEMORY 60s START FROM NOW AS " +
                    "SELECT ts, sym, sum(i) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) AS v FROM base");

            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);

            // Publish a checkpoint freeze on the main thread exactly as the agent does:
            // startCheckpoint fences the refresh latch and publishes freezeInProgress
            // under that hold.
            Assert.assertTrue(instance.startCheckpoint(SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER));
            Assert.assertTrue(instance.isFreezeInProgress());

            final Thread dropper = new Thread(() -> {
                try {
                    dropStarted.countDown();
                    engine.dropLiveView("lv", AllowAllSecurityContext.INSTANCE);
                    dropReturned.set(true);
                } catch (Throwable th) {
                    errors.add(th);
                } finally {
                    clearWorkerThreadLocals();
                }
            }, "lv-dropper");

            try {
                dropper.start();
                dropStarted.await();
                // The dropper must park in the checkpoint handshake, not race the teardown.
                // markDroppedAndAwaitCheckpoint publishes dropped=true, then parks in waitForUnfrozen
                // under the freeze; awaiting that published drop state fences deterministically without
                // probing the dropper's stack for a private frame.
                awaitDropped(instance, 60_000);
                Assert.assertFalse(
                        "dropLiveView must block while a checkpoint freeze is in progress",
                        dropReturned.get()
                );
                Assert.assertTrue("dropper thread must still be parked in the handshake", dropper.isAlive());
                // Nothing torn down while frozen: the view is still fully present.
                Assert.assertTrue(engine.getLiveViewRegistry().hasView("lv"));
                Assert.assertNotNull(engine.getTableTokenIfExists("lv"));
            } finally {
                // Always clear the freeze so the parked dropper can unwind, even on failure.
                instance.endCheckpoint();
            }

            dropper.join(60_000);
            if (!errors.isEmpty()) {
                throw new RuntimeException("thread failed", errors.peek());
            }
            Assert.assertTrue("dropLiveView must complete once the freeze clears", dropReturned.get());
            Assert.assertFalse("dropper thread must have finished", dropper.isAlive());

            // Clean teardown after the freeze released: the view is gone, the base survived.
            Assert.assertFalse(engine.getLiveViewRegistry().hasView("lv"));
            Assert.assertNull("LV name must no longer resolve after the drop", engine.getTableTokenIfExists("lv"));
            execute("DROP TABLE base");
        });
    }

    @Test
    public void testDropLiveViewFencesRefreshWorker() throws Exception {
        // Fence proof: dropLiveView's fenceRefresh() must block until an in-flight
        // refresh turn releases the latch. A worker holds the refresh latch; the
        // dropper's dropLiveView must park in the fence, then complete cleanly once
        // the latch releases (registry empty, base intact, no leak).
        final CountDownLatch latchHeld = new CountDownLatch(1);
        final CountDownLatch releaseLatch = new CountDownLatch(1);
        final CountDownLatch dropStarted = new CountDownLatch(1);
        final AtomicBoolean dropReturned = new AtomicBoolean(false);
        final ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();

        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosTimestampDriver.floor(CLOCK_START));
            execute("DROP LIVE VIEW IF EXISTS lv");
            execute("DROP TABLE IF EXISTS base");
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms IN MEMORY 60s START FROM NOW AS " +
                    "SELECT ts, sym, sum(i) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) AS v FROM base");

            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);

            // Worker: takes the refresh latch and holds it across the whole drop
            // attempt (mirrors refreshInstance's tryLockForRefresh .. unlockAfterRefresh
            // turn), releasing only once the main thread has proven the drop is blocked.
            final Thread worker = new Thread(() -> {
                try {
                    Assert.assertTrue(instance.tryLockForRefresh());
                    latchHeld.countDown();
                    releaseLatch.await();
                    instance.unlockAfterRefresh();
                } catch (Throwable th) {
                    errors.add(th);
                } finally {
                    clearWorkerThreadLocals();
                }
            }, "lv-refresh-worker");

            // Dropper: runs the real engine.dropLiveView, which must park in
            // fenceRefresh until the worker releases the latch.
            final Thread dropper = new Thread(() -> {
                try {
                    dropStarted.countDown();
                    engine.dropLiveView("lv", AllowAllSecurityContext.INSTANCE);
                    dropReturned.set(true);
                } catch (Throwable th) {
                    errors.add(th);
                } finally {
                    clearWorkerThreadLocals();
                }
            }, "lv-dropper");

            worker.start();
            latchHeld.await();
            dropper.start();
            // Wait until the dropper is actually spinning in the fence, then prove it is blocked:
            // while the worker holds the latch, fenceRefresh cannot complete, so dropLiveView cannot
            // return. A broken fence would let the drop tear the table down and return.
            //
            // dropStarted counts down *before* dropLiveView is called, so it says nothing about the
            // fence, and the fixed sleep that used to stand in for one meant the two assertions below
            // would hold trivially on a machine where the dropper had not got going yet - a test that
            // passes without the fence ever being exercised. fenceRefresh busy-spins on Os.pause
            // instead of parking, so the dropper stays RUNNABLE and Thread.State is no fence either.
            // Instead await the drop's own published state: markDroppedAndAwaitCheckpoint sets
            // dropped=true before dropLiveView commits to the fenceRefresh spin, so once the view reads
            // dropped the dropper is at the fence and, with the latch held, cannot return.
            dropStarted.await();
            awaitDropped(instance, 60_000);
            Assert.assertFalse("dropLiveView must block in fenceRefresh while the refresh latch is held",
                    dropReturned.get());
            Assert.assertTrue("dropper thread must still be running (spinning in the fence)", dropper.isAlive());

            // Release the latch: the fence completes and the drop finishes.
            releaseLatch.countDown();
            worker.join();
            dropper.join(60_000);

            if (!errors.isEmpty()) {
                throw new RuntimeException("thread failed", errors.peek());
            }
            Assert.assertTrue("dropLiveView must complete once the latch is released", dropReturned.get());
            Assert.assertFalse("dropper thread must have finished", dropper.isAlive());

            // Clean teardown: the view is gone from the registry, the base survived.
            Assert.assertFalse(engine.getLiveViewRegistry().hasView("lv"));
            Assert.assertNull("LV name must no longer resolve after the drop", engine.getTableTokenIfExists("lv"));
            drainWalQueue();
            assertQuery("SELECT count(*) FROM base").noRandomAccess().expectSize().returns("count\n0\n");

            execute("DROP TABLE base");
        });
    }

    @Test
    public void testDropKeepsViewRegistryVisibleUntilFenced() throws Exception {
        // Regression for the DROP-vs-checkpoint freeze race. The checkpoint agent decides whether to
        // freeze a live view with a live getViewInstance(name) lookup and only calls startCheckpoint()
        // (which fences the refresh worker) when it finds one. dropLiveView used to remove the name
        // mapping BEFORE marking the view dropped and fencing it, so in the window between the two a
        // concurrent checkpoint could look the view up, get null, skip the freeze, and copy _lv.s +
        // the table data while a refresh turn was still mutating them.
        //
        // The fix marks+fences BEFORE unregistering. This test pins that ordering deterministically:
        // a worker holds the refresh latch (an in-flight refresh turn), so dropLiveView parks in
        // fenceRefresh; while it is parked, the checkpoint's freeze-lookup must still return the
        // instance (and see it already marked dropped). Pre-fix the lookup returned null here.
        final CountDownLatch latchHeld = new CountDownLatch(1);
        final CountDownLatch releaseLatch = new CountDownLatch(1);
        final CountDownLatch dropStarted = new CountDownLatch(1);
        final AtomicBoolean dropReturned = new AtomicBoolean(false);
        final ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();

        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosTimestampDriver.floor(CLOCK_START));
            execute("DROP LIVE VIEW IF EXISTS lv");
            execute("DROP TABLE IF EXISTS base");
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms IN MEMORY 60s START FROM NOW AS " +
                    "SELECT ts, sym, sum(i) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) AS v FROM base");

            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);

            // Worker: holds the refresh latch across the whole drop attempt, standing in for an
            // in-flight refresh turn that a checkpoint freeze would have to fence.
            final Thread worker = new Thread(() -> {
                try {
                    Assert.assertTrue(instance.tryLockForRefresh());
                    latchHeld.countDown();
                    releaseLatch.await();
                    instance.unlockAfterRefresh();
                } catch (Throwable th) {
                    errors.add(th);
                } finally {
                    clearWorkerThreadLocals();
                }
            }, "lv-refresh-worker");

            // Dropper: runs the real engine.dropLiveView, which must park in fenceRefresh until the
            // worker releases the latch.
            final Thread dropper = new Thread(() -> {
                try {
                    dropStarted.countDown();
                    engine.dropLiveView("lv", AllowAllSecurityContext.INSTANCE);
                    dropReturned.set(true);
                } catch (Throwable th) {
                    errors.add(th);
                } finally {
                    clearWorkerThreadLocals();
                }
            }, "lv-dropper");

            worker.start();
            latchHeld.await();
            dropper.start();
            dropStarted.await();
            // markDroppedAndAwaitCheckpoint publishes dropped=true before dropLiveView commits to the
            // fenceRefresh spin, so awaiting that published state parks the test at the fence
            // deterministically - no stack-frame probe, and with the latch held the drop cannot return.
            awaitDropped(instance, 60_000);

            // The observation: while the drop is parked in the fence (refresh still in flight), what
            // does the checkpoint agent's freeze-lookup see? Capture it all now, before releasing the
            // latch, so the assertions below are made against the exact window.
            final boolean isDropReturnedWhileFenced = dropReturned.get();
            final LiveViewInstance checkpointView = engine.getLiveViewRegistry().getViewInstance("lv");
            final boolean isDroppedDuringFence = checkpointView != null && checkpointView.isDropped();

            // Release the latch FIRST (no assertion between the await and here), so the fence
            // completes and both threads join cleanly regardless of what was observed. Only then
            // assert - a red run reports the assertion instead of stranding the parked threads.
            releaseLatch.countDown();
            worker.join();
            dropper.join(60_000);
            if (!errors.isEmpty()) {
                throw new RuntimeException("thread failed", errors.peek());
            }

            Assert.assertFalse("dropLiveView must block in fenceRefresh while the refresh latch is held",
                    isDropReturnedWhileFenced);
            Assert.assertNotNull(
                    "DROP must keep the view registry-visible until it is fenced, so a concurrent"
                            + " checkpoint freeze-lookup cannot miss it while a refresh is in flight",
                    checkpointView);
            Assert.assertTrue("the view must already be marked dropped before the fence completes",
                    isDroppedDuringFence);
            Assert.assertTrue("dropLiveView must complete once the latch is released", dropReturned.get());

            // Clean teardown: the view is gone from the registry, the base survived.
            Assert.assertFalse(engine.getLiveViewRegistry().hasView("lv"));
            Assert.assertNull("LV name must no longer resolve after the drop", engine.getTableTokenIfExists("lv"));
            execute("DROP TABLE base");
        });
    }

    @Test
    public void testMultiRefreshWorkerConvergence() throws Exception {
        // Production runs one LiveViewRefreshJob per refresh-pool worker (2-4 by
        // default, ServerMain.setupLiveViewJobs) with no per-view sharding: every
        // worker scans the whole registry and contends the shared task queue and the
        // per-view refresh latch (tryLockForRefresh; the loser bails, no wait). This
        // soak runs several refresh workers on their own threads against sustained
        // multi-writer O3 ingestion, with reader threads asserting the prefix
        // invariant mid-flight, then asserts the quiesced view equals the
        // from-scratch recompute. Nothing else exercises refresh-vs-refresh: every
        // other test drives a single LiveViewRefreshJob(0, engine, 1).
        final Rnd rnd = TestUtils.generateRandom(LOG);
        assertMemoryLeak(() -> runMultiRefreshWorkerSoak(rnd, 4, 3, 3, reducedOnWindows(800, 200), null));
    }

    @Test
    public void testMultiRefreshWorkerParkedRepairSoak() throws Exception {
        // testMultiRefreshWorkerConvergence runs PARTITION BY 0 at the default budgets, so its
        // workers never park a repair, never loop over anchor segments and never replay by
        // key. This soak runs two or three refresh workers, sharded as ServerMain shards them,
        // over an anchored PARTITION BY sym view with an indexed key, a one-row replay budget
        // and segment yield on, with the other repair knobs drawn per run (LiveViewFuzzKnobs).
        // Paced writers interleave their commits, so late rows reach closed segments while the
        // workers park and resume repairs under each other, and readers check every row they
        // see against the dataset. The concurrent phase must show repairs parked and resumed
        // and two workers at work. A parked repair is the parking worker's alone, so the soak
        // then parks one on a worker that does not own the view's shard: the view's own worker
        // must back off, and the parker must find it again from its own list. The quiesced view
        // must equal the recompute, and again after a restart and forward rows.
        final Rnd rnd = TestUtils.generateRandom(LOG);
        assertMemoryLeak(() -> runMultiRefreshWorkerRepairSoak(rnd, 3, 2 + rnd.nextInt(2), 2, reducedOnWindows(1500 + rnd.nextInt(1000), 500)));
    }

    @Test
    public void testMultiRefreshWorkerShutdownSoak() throws Exception {
        // testMultiRefreshWorkerConvergence with a shutdown in it. At a random tick the engine's closing flag, which
        // ServerMain raises while the refresh pools still run, rises inside a refresh worker's turn, and the soak
        // keeps ticking past FLUSH EVERY with the flag up until the writers finish. No turn may start then, and
        // above all none may run over what a turn the shutdown cancelled left in the accumulators: a worker that
        // flushed the lead over a peer's cancelled drain would seal its rows as the root of a commit they run past.
        // The views then restart with the flag down, and the view the restart recovers must equal the recompute.
        final Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        // A turn learns of the shutdown at its next consult of the refresh breaker. Under the suite's throttle the
        // drain's window cursor checks the flag on one consult in five, so a commit of a row or two read last in a
        // turn could end it with no check; at 0 every consult checks. The jobs read the throttle when the soak
        // builds them.
        circuitBreakerConfiguration = new DefaultSqlExecutionCircuitBreakerConfiguration() {
            @Override
            public int getCircuitBreakerThrottle() {
                return 0;
            }
        };
        final ClosingAtRefreshTimestampRead closingFault = new ClosingAtRefreshTimestampRead();
        try {
            assertMemoryLeak(closingFault, () -> runMultiRefreshWorkerSoak(rnd, 4, 3, 3, reducedOnWindows(800, 200), closingFault));
        } finally {
            engine.setClosing(false);
        }
    }

    @Test
    public void testSymbolReadersAcrossMidDrainRecoveries() throws Exception {
        // The other tier soaks read their SYMBOL labels with no recovery under them, over four
        // values the view commits at once. This soak reads labels while recoveries discard
        // leads whose symbol values the view's table never committed: each recovery's tier
        // rebuild tries to take the stranded ids back, and a reader that pins a slot listing
        // them must refuse it, or the reader's rows name no account or another one. Readers
        // check every row's label against the base row at its timestamp.
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault("ts", "i", "sym");
        assertMemoryLeak(fault.facade(), () -> runSymbolRecoverySoak(rnd, fault, 4, reducedOnWindows(24_000, 6_000)));
    }

    @Test
    public void testMultiWalWriterInterleaving() throws Exception {
        // Four concurrent writers, then a single-threaded refresh to quiescence.
        final Rnd rnd = TestUtils.generateRandom(LOG);
        assertMemoryLeak(() -> runConcurrent(rnd, 0, 4, 600, false, false));
    }

    @Test
    public void testMultiWalWriterInterleavingInMemory() throws Exception {
        // Same, with the in-memory tier enabled (fixed-width output, tier-eligible).
        final Rnd rnd = TestUtils.generateRandom(LOG);
        assertMemoryLeak(() -> runConcurrent(rnd, 0, 4, 600, true, false));
    }

    @Test
    public void testMultiWalWriterInterleavingRowNumber() throws Exception {
        // Ranking re-sequencing under interleaved multi-writer O3 (the Finding 1/2b
        // surface, now from genuinely concurrent commits rather than shuffled inserts).
        final Rnd rnd = TestUtils.generateRandom(LOG);
        assertMemoryLeak(() -> runConcurrent(rnd, 1, 6, 600, false, false));
    }

    @Test
    public void testOperatorSuspendResumeUnderIngest() throws Exception {
        // An ingest thread commits base rows and applies them, two refresh workers serve the view - sharded
        // scan, shared notification queue - and an operator thread toggles the view's suspension through SUSPEND
        // WAL / RESUME WAL and its listing in cairo.wal.apply.suspended.tables, all started together, with write
        // denial drawn per run. However the toggles fall between and into the workers' turns, no turn fails and
        // the view is never invalidated, and once the operator resumes and unlists it, the view converges on
        // the recompute and wal_tables() reports it running.
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final boolean isWriteDenied = rnd.nextBoolean();
        final int commitCount = 100 + rnd.nextInt(100);
        final int toggleCount = 50 + rnd.nextInt(100);
        final LiveViewEventRecorder events = new LiveViewEventRecorder();
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, String.valueOf(isWriteDenied));
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosTimestampDriver.floor(CLOCK_START));
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String viewSql = "SELECT ts, sym, i, count(*) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 1000 PRECEDING AND CURRENT ROW) AS c, "
                    + "sum(i) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 1000 PRECEDING AND CURRENT ROW) AS s FROM base";
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM NOW AS " + viewSql);
            final TableToken baseToken = engine.verifyTableName("base");
            final TableToken lvToken = engine.verifyTableName("lv");
            LOG.info().$("operator suspension under ingest [writeDenied=").$(isWriteDenied)
                    .$(", commits=").$(commitCount).$(", toggles=").$(toggleCount).I$();
            events.start();
            final ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
            final ObjList<LiveViewRefreshJob> jobs = new ObjList<>();
            try {
                jobs.add(new LiveViewRefreshJob(0, engine, 2));
                jobs.add(new LiveViewRefreshJob(1, engine, 2));
                final CyclicBarrier barrier = new CyclicBarrier(4);
                final AtomicBoolean isRunning = new AtomicBoolean(true);
                final AtomicLong workedTurns = new AtomicLong();
                final ObjList<Thread> workers = new ObjList<>();
                for (int w = 0; w < 2; w++) {
                    workers.add(newRefreshWorkerThread(w, jobs.getQuick(w), barrier, isRunning, workedTurns, errors));
                }
                final long seed0 = rnd.nextLong();
                final long seed1 = rnd.nextLong();
                final Thread ingest = new Thread(() -> {
                    final Rnd ingestRnd = new Rnd(seed0, seed1);
                    try (WalWriter walWriter = engine.getWalWriter(baseToken)) {
                        barrier.await(REFRESH_TICK_WAIT_NANOS, TimeUnit.NANOSECONDS);
                        long ts = MicrosTimestampDriver.floor("2026-04-01T00:00:00.000000Z");
                        for (int c = 0; c < commitCount && errors.isEmpty(); c++) {
                            for (int r = 0, n = 1 + ingestRnd.nextInt(5); r < n; r++) {
                                ts += 1 + ingestRnd.nextInt(60_000_000);
                                final TableWriter.Row row = walWriter.newRow(ts);
                                row.putSym(1, "k" + ingestRnd.nextInt(8));
                                row.putLong(2, ingestRnd.nextLong(1000));
                                row.putDouble(3, ingestRnd.nextDouble());
                                row.append();
                            }
                            walWriter.commit();
                            setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                            drainWalQueue();
                        }
                    } catch (Throwable th) {
                        errors.add(th);
                        barrier.reset();
                    } finally {
                        clearWorkerThreadLocals();
                    }
                }, "lv-ingest");
                final Thread operator = new Thread(() -> {
                    final Rnd operatorRnd = new Rnd(seed1, seed0);
                    try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(AllowAllSecurityContext.INSTANCE)) {
                        barrier.await(REFRESH_TICK_WAIT_NANOS, TimeUnit.NANOSECONDS);
                        for (int t = 0; t < toggleCount && errors.isEmpty(); t++) {
                            switch (operatorRnd.nextInt(4)) {
                                case 0 ->
                                        execute("ALTER LIVE VIEW lv SUSPEND WAL WITH 'DISK FULL', 'operator " + t + "'", context);
                                case 1 -> execute("ALTER LIVE VIEW lv RESUME WAL", context);
                                case 2 ->
                                        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_TABLES, lvToken.getDirName());
                                default -> setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_TABLES, null);
                            }
                            for (int spin = operatorRnd.nextInt(2_000); spin > 0; spin--) {
                                Os.pause();
                            }
                        }
                    } catch (Throwable th) {
                        errors.add(th);
                        barrier.reset();
                    } finally {
                        clearWorkerThreadLocals();
                    }
                }, "lv-operator");
                for (int w = 0, n = workers.size(); w < n; w++) {
                    workers.getQuick(w).start();
                }
                ingest.start();
                operator.start();
                ingest.join();
                operator.join();
                isRunning.set(false);
                for (int w = 0, n = workers.size(); w < n; w++) {
                    workers.getQuick(w).join();
                }
                if (!errors.isEmpty()) {
                    throw new AssertionError("a thread failed", errors.peek());
                }

                execute("ALTER LIVE VIEW lv RESUME WAL");
                setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_TABLES, null);
                Assert.assertFalse("RESUME WAL and the unlisting must lift the view's suspension", engine.isWalApplySuspended(lvToken));
                for (int pass = 0; pass < 4; pass++) {
                    setCurrentMicros(currentMicros + 61_000_000L);
                    driveRefreshToQuiescence(jobs);
                }
                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(instance);
                Assert.assertFalse("[reason=" + instance.getInvalidationReason() + ']', instance.isInvalid());
                Assert.assertEquals(
                        engine.getTableSequencerAPI().getTxnTracker(baseToken).getWriterTxn(),
                        instance.getLastProcessedSeqTxn()
                );
                TestUtils.assertSqlCursors(engine, sqlExecutionContext, viewSql, "lv", LOG);
                assertQuery("SELECT name, suspended, errorTag, errorMessage FROM wal_tables() WHERE name = 'lv'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("name\tsuspended\terrorTag\terrorMessage\nlv\tfalse\t\t\n");
                events.assertNotLogged(LiveViewEvent.REFRESH_FAILED_RECOVERY_ADVANCED, LiveViewEvent.REFRESH_FAILED_WINDOW_STATE_RECOVERED, LiveViewEvent.REFRESH_FAILED);
                events.assertNotLogged(LiveViewEvent.REFRESH_BUDGET_EXHAUSTED_SEED_RESUME, LiveViewEvent.REFRESH_BUDGET_EXHAUSTED_REFUSED_RESTORE, LiveViewEvent.REFRESH_BUDGET_EXHAUSTED, LiveViewEvent.REFRESH_BUDGET_EXHAUSTED_FAILED_RESTORE);
            } finally {
                events.stop();
                setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_TABLES, null);
                Misc.freeObjList(jobs);
            }
            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testPacedWriterWaitStopsOnFailure() {
        final AtomicLong refreshTicks = new AtomicLong();
        final ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
        errors.add(new RuntimeException("injected refresh failure"));
        awaitRefreshTick(refreshTicks, errors);
        Assert.assertEquals("failure must not manufacture progress", 0, refreshTicks.get());
    }

    @Test
    public void testParallelFilterRacesTierSwap() throws Exception {
        // The page-frame read path under its own risk: a filtered read routes through the
        // tier's synthetic frame, which publishes the pinned slot's raw native addresses,
        // and the parallel filter hands that frame to workers on OTHER threads. The
        // argument that this is safe is that the frame cursor holds the pin for its whole
        // life and no worker outlives the cursor that produced it - so a swap can only
        // ever take the slot the readers are NOT on. This drives it: real filter workers
        // read tier frames while the refresh worker swaps slots on normal publication and
        // writers ingest cross-writer O3. A worker reading a slot the writer reclaimed is
        // a use-after-free, so it surfaces as a torn value or a crash rather than a
        // wrong-but-plausible answer.
        final Rnd rnd = TestUtils.generateRandom(LOG);
        assertMemoryLeak(() -> runParallelFilterTierSwapSoak(rnd, 4, 4, reducedOnWindows(2000, 500)));
    }

    @Test
    public void testReaderChurnSoak() throws Exception {
        // Reader threads churn cursors over an IN MEMORY view while a refresh driver
        // appends via the fast-path CAS and writers ingest - the read/publish risk.
        // The sum() view carries a SYMBOL passthrough, and its reads route through the
        // tier too, resolving each label through the tier's symbol table: every row a
        // reader sees must carry its base row's label and value.
        final Rnd rnd = TestUtils.generateRandom(LOG);
        assertMemoryLeak(() -> runReaderChurnSoak(rnd, 4, 4, reducedOnWindows(800, 200), false, false));
    }

    @Test
    public void testReaderChurnSoakInMem() throws Exception {
        // Same soak with a SYMBOL-free row_number() view so the reads genuinely
        // route through Mode B (seam routing over the pinned in-mem slot). The
        // readers assert a mid-flight invariant on every snapshot - ts strictly
        // ascending and rn a gapless 1..N sequence - so a torn slot, a seam
        // duplicate/gap, or a stale-restamped pre-O3 row surfaces as a value
        // mismatch, not merely a crash. The cross-writer O3 drives the in-mem
        // rebuild against the live Mode B readers (the both-slots-pinned race).
        final Rnd rnd = TestUtils.generateRandom(LOG);
        assertMemoryLeak(() -> runReaderChurnSoak(rnd, 4, 4, reducedOnWindows(800, 200), true, false));
    }

    @Test
    public void testReaderChurnSoakModeALead() throws Exception {
        // Mode A variant of the row_number() soak: the refresh driver advances the
        // clock only a fraction of FLUSH EVERY per tick, so most refreshes publish
        // an un-flushed lead into the in-mem tier (the tier leads disk) and flushes
        // land underneath the readers only every few ticks. The readers churn
        // cursors over the live lead and assert the same per-snapshot invariant - ts
        // strictly ascending, rn a gapless 1..N sequence - which must hold whether a
        // snapshot is served from the lead, the overlap, or disk-only after a fence
        // miss. So a torn lead publish, a seam duplicate/gap at the overlap/lead
        // boundary, or a stale-restamped slot surfaces as a value mismatch. After
        // the run quiesces the test rebuilds a known lead and asserts Mode A is
        // engaged (the cursor serves the lead and equals the recompute).
        final Rnd rnd = TestUtils.generateRandom(LOG);
        assertMemoryLeak(() -> runReaderChurnSoak(rnd, 4, 4, reducedOnWindows(800, 200), true, true));
    }

    @Test
    public void testReaderChurnSoakVarSize() throws Exception {
        // Reader-churn soak over an IN MEMORY view whose output carries var-length
        // passthrough columns (STRING + VARCHAR) alongside row_number(), so the
        // reads route through the in-mem tier (Mode B) and dereference the
        // var-length (data, aux) regions per row while a refresh driver appends via
        // the fast-path CAS and writers ingest - the lock-free read/publish
        // hand-off under test, now with var-length buffers in play.
        // Each read asserts a per-snapshot invariant: rows ts-ascending, rn a
        // gapless 1..N sequence, and the STRING / VARCHAR passthroughs decoding
        // back to their ts-derived values (vs == decimal ts, vv == 'v' + ts). So a
        // torn var-length read - a stale base pointer after a region realloc, a
        // seam duplicate/gap, a use-after-free - surfaces as a value mismatch or a
        // crash, not silent corruption. No ARM-specific canary is needed here:
        // unlike the symbol cache, which is shared across BOTH tier slots and grows
        // concurrently with readers (hence its bounded-scan horizon and
        // volatile-backed list), var-length values live in the PER-SLOT buffers and
        // stay frozen while any reader pins the slot (the writer needs the slot's
        // exclusive sentinel to mutate it). Reader pins are shared/refcounted, not
        // exclusive, so several cursors can pin one slot at once; the read flyweights
        // are therefore NOT shared - each reader cursor owns its own per-column
        // var-size views (LiveViewRecordCursor's MergedRecord, so recordA vs recordB
        // do not alias either), pointing into the frozen buffer memory. That is what
        // makes concurrent var-length reads safe; see LiveViewInMemReadTest's
        // testInMemVarSizeRecordsAreIndependent for the deterministic proof.
        final Rnd rnd = TestUtils.generateRandom(LOG);
        assertMemoryLeak(() -> runVarSizeReaderChurnSoak(rnd, 4, 4, reducedOnWindows(800, 200)));
    }

    @Test
    public void testRefusedCheckpointFreezeClosesViewItsDropCouldNotClose() throws Exception {
        // DROP LIVE VIEW marks the view dropped, fences its refresh, unregisters it and then closes it through a
        // refresh-latch CAS, which leaves the close to the latch holder when it loses. A checkpoint that looked the
        // view up before the drop unregistered it takes the latch and waits for the view's monitor, then refuses to
        // freeze the dropped view. The drop's close loses to it, and nothing else reaches the unregistered view
        // again, so startCheckpoint closes it once it lets the latch go. The leak check fails without that close.
        final DropPausedAtTimelineRetire ff = new DropPausedAtTimelineRetire();
        assertMemoryLeak(ff, () -> {
            final LiveViewInstance instance = createRefreshedFreezeView();
            final AtomicReference<Throwable> dropError = new AtomicReference<>();
            final Thread dropper = new Thread(() -> {
                try {
                    engine.dropLiveView("lv", AllowAllSecurityContext.INSTANCE);
                } catch (Throwable th) {
                    dropError.set(th);
                } finally {
                    clearWorkerThreadLocals();
                }
            }, "lv-dropper");
            ff.pause(dropper);
            dropper.start();
            ff.awaitPaused();
            Assert.assertTrue(instance.isDropped());
            Assert.assertSame("the paused drop has not unregistered the view yet", instance, engine.getLiveViewRegistry().getViewInstance("lv"));

            final AtomicBoolean isFrozen = new AtomicBoolean(true);
            final AtomicReference<Throwable> agentError = new AtomicReference<>();
            final Thread agent = newCheckpointAgentThread(instance, isFrozen, agentError);
            synchronized (instance) {
                try {
                    agent.start();
                    awaitAgentBlockedHoldingTheLatch(agent, instance);
                } finally {
                    ff.resume();
                }
                joinWithoutError(dropper, dropError);
                Assert.assertNull(engine.getLiveViewRegistry().getViewInstance("lv"));
                Assert.assertNull(engine.getTableTokenIfExists("lv"));
                Assert.assertNotNull("the drop's close must lose to the freeze", instance.getCompiledFactory());
                Assert.assertNotNull(instance.getInMemoryTier());
                Assert.assertNotNull(instance.getMemoryTracker());
            }
            joinWithoutError(agent, agentError);
            Assert.assertFalse("the freeze of a dropped view must be refused", isFrozen.get());
            Assert.assertFalse(instance.isFreezeArmed());
            Assert.assertFalse(instance.isFreezeInProgress());
            assertRuntimeStateFreed(instance);
            Assert.assertEquals(LiveViewLifecycleState.DROPPING, instance.getLifecycleState());
            Assert.assertNull(engine.getLiveViewRegistry().getViewInstance("lv"));
            Assert.assertNull(engine.getTableTokenIfExists("lv"));
            execute("DROP TABLE base");
        });
    }

    @Test
    public void testTierSwapDriverClosesInitialCursorAfterSwap() throws Exception {
        assertMemoryLeak(() -> assertInitialTierCursorClosed(false));
    }

    @Test
    public void testTwoViewsPublishingZeroRowResumesInterleavedKeepTheirTimelines() throws Exception {
        // As below, with the checkpoint chain declined: each view's resume of a row both filters
        // reject truncates at its anchor, the root at the view's frontier, and publishes that root
        // at the commit with a watermark. The first job's hook ahead of that publication drives
        // the second job, whose turn over the other view - truncate, watermark and sweep - runs
        // between the first view's truncate and its watermark. Each publication names its own
        // view's newest root, so neither refuses, and neither view retires its timeline.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1_000_000);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_MAX_DURATION_MICROS, 1_000_000);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, sym)");
            final String viewSql = "SELECT ts, sym, x, sum(x) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) s "
                    + "FROM base WHERE x > 0";
            execute("CREATE LIVE VIEW lv1 FLUSH EVERY 100ms START FROM BEGINNING AS " + viewSql);
            execute("CREATE LIVE VIEW lv2 FLUSH EVERY 100ms START FROM BEGINNING AS " + viewSql);
            try (
                    LiveViewRefreshJob jobA = new LiveViewRefreshJob(0, engine, 1);
                    LiveViewRefreshJob jobB = new LiveViewRefreshJob(0, engine, 1)
            ) {
                setCurrentMicros(1_000_000_000_000L);
                commitAndRefresh(jobA, "('2026-01-01T00:01:00.000000Z', 'a', 1.5)");
                commitAndRefresh(jobA, "('2026-01-01T00:02:00.000000Z', 'a', 2.5), ('2026-01-01T00:03:00.000000Z', 'a', 4.5)");
                // The row at 00:03 leaves both filters: each view's head goes back to a root at 00:02.
                commitAndRefresh(jobA, "('2026-01-01T00:03:00.000000Z', 'a', -4.5)");
                final LiveViewInstance lv1 = engine.getLiveViewRegistry().getViewInstance("lv1");
                final LiveViewInstance lv2 = engine.getLiveViewRegistry().getViewInstance("lv2");
                Assert.assertNotNull(lv1);
                Assert.assertNotNull(lv2);
                final long resets1 = lv1.getCheckpointTimelineResets();
                final long resets2 = lv2.getCheckpointTimelineResets();
                for (int i = 0; i < 4; i++) {
                    hooks(jobA).setSimulateResumeHeadSealStart(() -> drainJob(jobB));
                    final long keepsA = jobA.getStatsForTest().get(LiveViewRefreshStats.TRUNCATE_ZERO_ROW_KEEP_COUNT);
                    final long keepsB = jobB.getStatsForTest().get(LiveViewRefreshStats.TRUNCATE_ZERO_ROW_KEEP_COUNT);
                    commitAndRefresh(jobA, "('2026-01-01T00:02:1" + i + ".000000Z', 'b', -1.0)");
                    Assert.assertEquals("the other job took one view's turn", keepsB + 1, jobB.getStatsForTest().get(LiveViewRefreshStats.TRUNCATE_ZERO_ROW_KEEP_COUNT));
                    Assert.assertEquals(keepsA + 1, jobA.getStatsForTest().get(LiveViewRefreshStats.TRUNCATE_ZERO_ROW_KEEP_COUNT));
                    final long seqTxn = 4 + i;
                    for (LiveViewInstance view : new LiveViewInstance[]{lv1, lv2}) {
                        Assert.assertEquals(seqTxn, view.getHeadCheckpointBaseSeqTxn());
                        Assert.assertEquals(MicrosTimestampDriver.floor("2026-01-01T00:02:00.000000Z"), view.getHeadCheckpointMaxTs());
                        Assert.assertEquals(0, view.getCheckpointSealFailures());
                    }
                }
                Assert.assertEquals(resets1, lv1.getCheckpointTimelineResets());
                Assert.assertEquals(resets2, lv2.getCheckpointTimelineResets());
                assertCatalogueMatchesDisk(lv1);
                assertCatalogueMatchesDisk(lv2);
                for (String view : new String[]{"lv1", "lv2"}) {
                    TestUtils.assertSqlCursors(
                            engine,
                            sqlExecutionContext,
                            "(" + viewSql + ") ORDER BY ts, sym",
                            "(" + view + ") ORDER BY ts, sym",
                            LOG,
                            true
                    );
                    assertNoRefreshFaults(view);
                }
            }
        });
    }

    @Test
    public void testTwoViewsSplicingInterleavedCarryOnlyTheirOwnSweptEntries() throws Exception {
        // Two filtered views over one deduplicating base, refreshed by two jobs that share the
        // engine's purge state. Both lose their newest row, then rows both filters reject land
        // below it, so each view's resume splices at the commit, emits nothing and re-stamps its
        // head. The first job's hook ahead of that re-stamp drives the second job, whose turn
        // over the other view - splice, re-stamp and sweep - runs between the first view's splice
        // and its re-stamp. A splice that carried the other view's proposal would refuse to
        // retire an entry its own catalogue does not hold the way the sweep found it, or remove
        // a live one, and retire its timeline.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1_000_000);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_MAX_DURATION_MICROS, 1_000_000);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, sym)");
            final String viewSql = "SELECT ts, sym, x, sum(x) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) s "
                    + "FROM base WHERE x > 0";
            execute("CREATE LIVE VIEW lv1 FLUSH EVERY 100ms START FROM BEGINNING AS " + viewSql);
            execute("CREATE LIVE VIEW lv2 FLUSH EVERY 100ms START FROM BEGINNING AS " + viewSql);
            try (
                    LiveViewRefreshJob jobA = new LiveViewRefreshJob(0, engine, 1);
                    LiveViewRefreshJob jobB = new LiveViewRefreshJob(0, engine, 1)
            ) {
                setCurrentMicros(1_000_000_000_000L);
                commitAndRefresh(jobA, "('2026-01-01T00:01:00.000000Z', 'a', 1.5)");
                commitAndRefresh(jobA, "('2026-01-01T00:02:00.000000Z', 'a', 2.5), ('2026-01-01T00:03:00.000000Z', 'a', 4.5)");
                // The row at 00:03 leaves both filters: each view's head goes back to a root at 00:02.
                commitAndRefresh(jobA, "('2026-01-01T00:03:00.000000Z', 'a', -4.5)");
                final LiveViewInstance lv1 = engine.getLiveViewRegistry().getViewInstance("lv1");
                final LiveViewInstance lv2 = engine.getLiveViewRegistry().getViewInstance("lv2");
                Assert.assertNotNull(lv1);
                Assert.assertNotNull(lv2);
                final long resets1 = lv1.getCheckpointTimelineResets();
                final long resets2 = lv2.getCheckpointTimelineResets();
                final long[] entries = {-1, -1};
                final int[] files = {-1, -1};
                for (int i = 0; i < 4; i++) {
                    hooks(jobA).setSimulateResumeHeadSealStart(() -> drainJob(jobB));
                    final long zeroRowKeepsB = jobB.getStatsForTest().get(LiveViewRefreshStats.SPLICE_ZERO_ROW_KEEP_COUNT);
                    commitAndRefresh(jobA, "('2026-01-01T00:02:1" + i + ".000000Z', 'b', -1.0)");
                    Assert.assertEquals("the other job took one view's turn", zeroRowKeepsB + 1, jobB.getStatsForTest().get(LiveViewRefreshStats.SPLICE_ZERO_ROW_KEEP_COUNT));
                    Assert.assertEquals(i + 1, jobA.getStatsForTest().get(LiveViewRefreshStats.SPLICE_ZERO_ROW_KEEP_COUNT));
                    final long seqTxn = 4 + i;
                    final LiveViewInstance[] views = {lv1, lv2};
                    for (int v = 0; v < 2; v++) {
                        final LiveViewInstance view = views[v];
                        Assert.assertEquals(seqTxn, view.getHeadCheckpointBaseSeqTxn());
                        Assert.assertEquals(MicrosTimestampDriver.floor("2026-01-01T00:02:00.000000Z"), view.getHeadCheckpointMaxTs());
                        if (i == 1) {
                            entries[v] = catalogueSize(view);
                            files[v] = checkpointFileCount(view);
                        } else if (i > 1) {
                            Assert.assertEquals(entries[v], catalogueSize(view));
                            Assert.assertEquals(files[v], checkpointFileCount(view));
                        }
                    }
                }
                Assert.assertEquals(resets1, lv1.getCheckpointTimelineResets());
                Assert.assertEquals(resets2, lv2.getCheckpointTimelineResets());
                assertCatalogueMatchesDisk(lv1);
                assertCatalogueMatchesDisk(lv2);
                for (String view : new String[]{"lv1", "lv2"}) {
                    TestUtils.assertSqlCursors(
                            engine,
                            sqlExecutionContext,
                            "(" + viewSql + ") ORDER BY ts, sym",
                            "(" + view + ") ORDER BY ts, sym",
                            LOG,
                            true
                    );
                    assertNoRefreshFaults(view);
                }
            }
        });
    }

    @Test
    public void testTierSwapDriverClosesInitialCursorOnFailure() throws Exception {
        assertMemoryLeak(() -> assertInitialTierCursorClosed(true));
    }

    /**
     * False: {@link #setUpStatic} pins this class's {@code MillisecondClock} to
     * {@code MillisecondClockImpl.INSTANCE}, so the storage engine's spin deadlines measure real
     * time here no matter how far the soaks fast-forward the microsecond clock. That keeps
     * {@link AbstractLiveViewTest#setUp} from raising {@code spinLockTimeout} past a simulated year,
     * which would cost this class - the only live view suite running readers against a real clock -
     * its 5s reader-side "Transaction read timeout" and leave only the 20-minute class timeout.
     */
    @Override
    protected boolean isMillisecondClockSimulated() {
        return false;
    }

    // Advances the clock on a tick that drains a base commit or waits out a refresh retry, and
    // returns the base seqTxn it clocked: the idle ticks between commits must not flush every lead.
    private static long advanceClockOnDrain(TableToken baseToken, long clockedBaseSeqTxn, long stepMicros) {
        final long baseSeqTxn = engine.getTableSequencerAPI().lastTxn(baseToken);
        if (baseSeqTxn != clockedBaseSeqTxn || nextRefreshRetryMicros() != Numbers.LONG_NULL) {
            setCurrentMicros(currentMicros + stepMicros);
        }
        return baseSeqTxn;
    }

    private static void appendRow(WalWriter walWriter, long ts, int symIdx, long iv, double xv) {
        appendRow(walWriter, ts, symIdx < 0 ? null : SYMBOLS[symIdx], iv, xv);
    }

    private static void appendRow(WalWriter walWriter, long ts, @Nullable CharSequence sym, long iv, double xv) {
        TableWriter.Row row = walWriter.newRow(ts);
        row.putSym(1, sym);
        row.putLong(2, iv); // LONG_NULL stores as NULL
        row.putDouble(3, xv);
        row.append();
    }

    // Appends one row to the var-size base table (ts, vs STRING, vv VARCHAR), deriving
    // both var-length values from the row's (unique) timestamp - vs is the decimal ts,
    // vv is 'v' + the decimal ts - so a reader can decode them back and detect a torn
    // var-length read. The caller owns the two sinks so a tight writer loop reuses them.
    private static void appendVarSizeRow(WalWriter walWriter, long ts, StringSink strSink, Utf8StringSink vcSink) {
        final TableWriter.Row row = walWriter.newRow(ts);
        strSink.clear();
        strSink.put(ts);
        row.putStr(1, strSink); // vs STRING = decimal ts
        vcSink.clear();
        vcSink.put('v').put(ts);
        row.putVarchar(2, vcSink); // vv VARCHAR = 'v' + decimal ts
        row.append();
    }

    // For each row of a generateDataset dataset, how many rows of its key share its UTC day up
    // to and including it: the count an ANCHOR DAILY '00:00' count() gives the row once the
    // whole dataset is in. The timestamps ascend, so the days do too. symIdx holds keys below
    // symbolCount, or -1 for the NULL key.
    private static long[] dailyKeyCounts(long[] tsv, int[] symIdx, int symbolCount) {
        final long[] counts = new long[tsv.length];
        // Indexed by key + 1, so the NULL key takes slot 0.
        final long[] keyCounts = new long[symbolCount + 1];
        long day = Long.MIN_VALUE;
        for (int k = 0; k < tsv.length; k++) {
            final long rowDay = Math.floorDiv(tsv[k], Micros.DAY_MICROS);
            if (rowDay != day) {
                Arrays.fill(keyCounts, 0);
                day = rowDay;
            }
            counts[k] = ++keyCounts[symIdx[k] + 1];
        }
        return counts;
    }

    // Generates the logical dataset: strictly-unique, strictly-increasing timestamps
    // (so OVER (ORDER BY ts) and the natural ts scan order used by OVER () are total
    // orders both the incremental and the batch path agree on), random symbols and
    // values with occasional NULLs. The data starts a year above the test clock so
    // every row sits above a non-seed view's CREATE-moment lower bound.
    private static void generateDataset(Rnd rnd, int rowCount, long[] tsv, int[] symIdx, long[] iv, double[] xv) {
        long ts = MicrosTimestampDriver.floor(DATA_START);
        for (int k = 0; k < rowCount; k++) {
            ts += 1 + rnd.nextInt(5_000_000); // 1us .. 5s, keeps ts strictly increasing
            if (rnd.nextInt(20) == 0) {
                ts += 86_400_000_000L; // occasional full-day jump to span more partitions
            }
            tsv[k] = ts;
            symIdx[k] = rnd.nextInt(20) == 0 ? -1 : rnd.nextInt(SYMBOLS.length); // -1 => NULL symbol
            iv[k] = rnd.nextInt(20) == 0 ? Numbers.LONG_NULL : (rnd.nextInt(2001) - 1000);
            xv[k] = rnd.nextDouble() * 1000.0;
        }
    }

    // The two grammar-legal, deterministic window shapes the fuzz test also uses:
    // a partitioned bounded-frame aggregate and ranking OVER (). Both carry the
    // incremental-snapshot contract and are total deterministic functions of a
    // unique-ts row set, so the recompute oracle holds under any ingestion order.
    private static String projection(int variant, int n) {
        final String frame = "PARTITION BY sym ORDER BY ts ROWS BETWEEN " + n + " PRECEDING AND CURRENT ROW";
        return switch (variant) {
            case 0 -> "ts, sym, i, sum(i) OVER (" + frame + ") AS v";
            case 1 ->
                    "ts, sym, count(*) OVER (PARTITION BY 0 ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn";
            default -> throw new IllegalArgumentException("variant=" + variant);
        };
    }

    private static long sumWorkedTurns(ObjList<AtomicLong> workedTurns) {
        long sum = 0;
        for (int i = 0, n = workedTurns.size(); i < n; i++) {
            sum += workedTurns.getQuick(i).get();
        }
        return sum;
    }

    // None of the runtime state the frees of a dropped or invalid view release is left.
    private static void assertRuntimeStateFreed(LiveViewInstance instance) {
        Assert.assertNull(instance.getCompiledFactory());
        Assert.assertNull(instance.getInMemoryTier());
        Assert.assertNull(instance.getMemoryTracker());
        Assert.assertNull(instance.getAnchorWindow());
        Assert.assertNull(instance.getRepairRuntime());
        Assert.assertNull(instance.getStoredRowScanFactory());
        Assert.assertNull(instance.getSeedBaseReader());
    }

    // Runs ROLLBACK_CREATE_SQL, which registerBaseTableFault fails once the CREATE published lv.
    private static void assertCreateFailsAfterPublishing() throws SqlException {
        try {
            execute(ROLLBACK_CREATE_SQL);
            Assert.fail("the CREATE must fail");
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), CREATE_FAILURE);
        }
    }

    // The CREATE on a thread of startCreateThread failed with what registerBaseTableFault throws once it published lv.
    private static void assertCreateFailedAfterPublishing(@Nullable Throwable createError) {
        Assert.assertTrue("the CREATE must fail with the injected failure, not " + createError, createError instanceof CairoException);
        TestUtils.assertContains(((CairoException) createError).getFlyweightMessage(), CREATE_FAILURE);
    }

    // The directory and the name of the view the failed CREATE published are gone.
    private static void assertPartialViewGone(String partialDirName) {
        try (Path path = new Path()) {
            path.of(configuration.getDbRoot()).concat(partialDirName);
            Assert.assertFalse("the rollback must remove the view's directory", configuration.getFilesFacade().exists(path.$()));
        }
        Assert.assertNull(engine.getTableTokenByDirName(partialDirName));
    }

    private static void awaitLatch(CountDownLatch latch, String failure) {
        try {
            Assert.assertTrue(failure, latch.await(THREAD_JOIN_MILLIS, TimeUnit.MILLISECONDS));
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }

    // Spins until the rollback of the failed CREATE on createThread blocks on the view's monitor to mark the view
    // dropped, or has marked it. False when neither comes within THREAD_JOIN_MILLIS.
    private static boolean awaitRollbackAtTheMark(Thread createThread, LiveViewInstance partial) {
        final long deadlineNanos = System.nanoTime() + THREAD_JOIN_MILLIS * 1_000_000L;
        while (!partial.isDropped() && !isBlockedOn(createThread, partial)) {
            if (System.nanoTime() > deadlineNanos) {
                return false;
            }
            Os.pause();
        }
        return true;
    }

    // base with two rows, so a view created over it seeds, and with isSiblingCreated lv0 over it, which registers
    // ahead of any view created later.
    private static TableToken createRollbackFixture(boolean isSiblingCreated) throws SqlException {
        execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("INSERT INTO base VALUES ('2027-01-01T00:00:01.000000Z', 'AA', 1), ('2027-01-01T00:00:02.000000Z', 'BB', 2)");
        drainWalQueue();
        if (isSiblingCreated) {
            execute("CREATE LIVE VIEW lv0 FLUSH EVERY 100ms START FROM BEGINNING AS " + FREEZE_VIEW_SQL);
        }
        return engine.verifyTableName("base");
    }

    // Is the thread blocked entering the monitor of the object?
    private static boolean isBlockedOn(Thread thread, Object monitor) {
        if (thread.getState() != Thread.State.BLOCKED) {
            return false;
        }
        final ThreadInfo info = ManagementFactory.getThreadMXBean().getThreadInfo(thread.threadId());
        if (info == null) {
            return false;
        }
        final LockInfo lock = info.getLockInfo();
        return lock != null && lock.getIdentityHashCode() == System.identityHashCode(monitor);
    }

    // Runs ROLLBACK_CREATE_SQL on a thread of its own, as a client session does, and records what it threw in
    // createError.
    private static Thread startCreateThread(AtomicReference<Throwable> createError) {
        return startThread("lv-create", createError, () -> {
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(AllowAllSecurityContext.INSTANCE)) {
                execute(ROLLBACK_CREATE_SQL, context);
            } catch (SqlException e) {
                throw new AssertionError(e);
            }
        });
    }

    // Builds the thread that tears the checkpoint soak's view down: it awaits the barrier and the view's first
    // in-memory tier, waits until the checkpoint agent has run a number of cycles it draws after that, spins a number
    // of pauses it draws, and then drops the view or invalidates it, through the base-table writer or
    // invalidateLiveView as it draws. Logs its draws, so a seed reproduces the run, and sets isTornDown once it is
    // done, however it ends.
    private static Thread newCheckpointSoakTeardownThread(
            Rnd rnd,
            CheckpointSoakTeardown teardown,
            LiveViewInstance instance,
            TableToken baseToken,
            CyclicBarrier barrier,
            AtomicLong agentCycles,
            AtomicBoolean isTornDown,
            ConcurrentLinkedQueue<Throwable> errors
    ) {
        final int cycles = rnd.nextInt(64);
        final int spins = rnd.nextInt(10_000);
        final boolean isBaseWriter = rnd.nextBoolean();
        LOG.info().$("LV concurrency checkpoint soak teardown: teardown=").$(teardown.name())
                .$(", cycles=").$(cycles)
                .$(", spins=").$(spins)
                .$(", baseWriter=").$(isBaseWriter).$();
        return new Thread(() -> {
            try {
                barrier.await();
                // The view has runtime state to free once a refresh turn built its in-memory tier.
                while (instance.getInMemoryTier() == null && errors.isEmpty()) {
                    Os.pause();
                }
                final long cyclesBefore = agentCycles.get();
                while (agentCycles.get() - cyclesBefore < cycles && errors.isEmpty()) {
                    Os.pause();
                }
                for (int spin = spins; spin > 0; spin--) {
                    Os.pause();
                }
                if (teardown == CheckpointSoakTeardown.DROP) {
                    engine.dropLiveView("lv", AllowAllSecurityContext.INSTANCE);
                } else if (isBaseWriter) {
                    engine.invalidateLiveViewsForBaseTable(baseToken, CHECKPOINT_SOAK_INVALIDATION_REASON);
                } else {
                    engine.invalidateLiveView(instance, CHECKPOINT_SOAK_INVALIDATION_REASON);
                }
            } catch (Throwable th) {
                errors.add(th);
            } finally {
                isTornDown.set(true);
                clearWorkerThreadLocals();
            }
        }, "lv-checkpoint-soak-teardown");
    }

    // Builds the thread that stands in for the writers of the soak view's state file - the WAL apply job's rewrite of
    // it, an invalidation's - which hold the view's monitor while they write. Until the teardown is done and the
    // writers stop, it holds the monitor for a number of pauses it draws, then lets it go for another number it draws.
    // A checkpoint freeze that takes the refresh latch meanwhile keeps it until the monitor frees up, and that is the
    // hold the frees of a dropped or invalidated view lose to. Logs its draws, so a seed reproduces the run.
    private static Thread newViewMonitorHolderThread(
            Rnd rnd,
            LiveViewInstance instance,
            CyclicBarrier barrier,
            AtomicBoolean running,
            AtomicBoolean isTornDown,
            ConcurrentLinkedQueue<Throwable> errors
    ) {
        final int holdSpins = rnd.nextInt(2_000);
        final int gapSpins = rnd.nextInt(2_000);
        LOG.info().$("LV concurrency checkpoint soak monitor holder: holdSpins=").$(holdSpins)
                .$(", gapSpins=").$(gapSpins).$();
        return new Thread(() -> {
            try {
                barrier.await();
                while (running.get() || !isTornDown.get()) {
                    synchronized (instance) {
                        for (int spin = holdSpins; spin > 0; spin--) {
                            Os.pause();
                        }
                    }
                    for (int spin = gapSpins; spin > 0; spin--) {
                        Os.pause();
                    }
                }
            } catch (Throwable th) {
                errors.add(th);
            } finally {
                clearWorkerThreadLocals();
            }
        }, "lv-view-monitor-holder");
    }

    // A checkpoint freeze takes the refresh latch of a refreshed IN MEMORY view and waits for the view's monitor,
    // which this thread holds while it invalidates the view, the base-table writer's way with isBaseWriter,
    // invalidateLiveView's without. The invalidation's free loses its latch CAS to the freeze, and the freeze frees
    // the view's runtime state once it lets the latch go. The view stays invalid, serves its rows from disk, loads
    // invalid after a restart, and drops.
    private void assertCheckpointFreezeFreesViewInvalidatedDuringItsHold(boolean isBaseWriter) throws Exception {
        assertMemoryLeak(() -> {
            final LiveViewInstance instance = createRefreshedFreezeView();
            final TableToken baseToken = engine.verifyTableName("base");
            final AtomicBoolean isFrozen = new AtomicBoolean();
            final AtomicReference<Throwable> agentError = new AtomicReference<>();
            final Thread agent = newCheckpointAgentThread(instance, isFrozen, agentError);
            final LiveViewEventRecorder events = new LiveViewEventRecorder();
            events.start();
            try {
                synchronized (instance) {
                    agent.start();
                    awaitAgentBlockedHoldingTheLatch(agent, instance);
                    if (isBaseWriter) {
                        engine.invalidateLiveViewsForBaseTable(baseToken, FREEZE_HOLD_REASON);
                    } else {
                        engine.invalidateLiveView(instance, FREEZE_HOLD_REASON);
                    }
                    Assert.assertTrue(instance.isInvalid());
                    Assert.assertNotNull("the invalidation's free must lose to the freeze", instance.getCompiledFactory());
                    Assert.assertNotNull(instance.getInMemoryTier());
                    Assert.assertNotNull(instance.getMemoryTracker());
                }
                joinWithoutError(agent, agentError);
                events.assertNotLogged(LiveViewEvent.RUNTIME_STATE_FREE_FAILED);
            } finally {
                events.stop();
            }
            Assert.assertTrue("the freeze of a view that is not dropped must be published", isFrozen.get());
            Assert.assertTrue(instance.isFreezeInProgress());
            assertRuntimeStateFreed(instance);
            assertInvalidWithNoInMemoryRows(FREEZE_HOLD_REASON);
            instance.endCheckpoint();
            Assert.assertFalse(instance.isFreezeArmed());

            assertQuery("SELECT * FROM lv")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tsym\ti\tv
                            2027-01-01T00:00:01.000000Z\tAA\t1\t1.0
                            2027-01-01T00:00:02.000000Z\tBB\t2\t2.0
                            """);
            restartLiveViewsAndRecover();
            assertInvalidWithNoInMemoryRows(FREEZE_HOLD_REASON);

            execute("DROP LIVE VIEW lv");
            Assert.assertNull(engine.getLiveViewRegistry().getViewInstance("lv"));
            Assert.assertNull(engine.getTableTokenIfExists("lv"));
            execute("DROP TABLE base");
        });
    }

    // An invalid view with nothing in memory - refreshed, then invalidated with no freeze in the way, so the
    // invalidation freed it, or invalidated before a refresh allocated anything - goes through two checkpoints in a
    // row: each publishes its freeze and leaves the view as it was, and the view drops.
    private void assertCheckpointFreezeOfInvalidViewWithNothingLeftToFree(boolean isRefreshed) throws Exception {
        final LiveViewInstance instance = isRefreshed ? createRefreshedFreezeView() : createFreezeView();
        engine.invalidateLiveView(instance, FREEZE_HOLD_REASON);
        Assert.assertTrue(instance.isInvalid());
        assertRuntimeStateFreed(instance);
        for (int checkpoint = 0; checkpoint < 2; checkpoint++) {
            Assert.assertTrue(instance.startCheckpoint(SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER));
            try {
                Assert.assertTrue(instance.isFreezeInProgress());
                assertRuntimeStateFreed(instance);
                assertInvalidWithNoInMemoryRows(FREEZE_HOLD_REASON);
            } finally {
                instance.endCheckpoint();
            }
            Assert.assertFalse(instance.isFreezeArmed());
        }
        execute("DROP LIVE VIEW lv");
        Assert.assertNull(engine.getLiveViewRegistry().getViewInstance("lv"));
        execute("DROP TABLE base");
    }

    // A CREATE LIVE VIEW fails once it published the view, while an invalidation of the view holds the view's monitor
    // and is inside its open of the view's state file, past its check for a drop: the base-table writer's, after it
    // invalidated lv0, with isBaseWriter, invalidateLiveView's without. The rollback's mark of the drop waits for the
    // monitor, so the invalidation's write, file closed, lands ahead of it, and nothing opens the file after it: the
    // rollback removes a directory nothing writes to. A failure of the write, which the invalidation logs, leaves the
    // view flipped invalid in memory all the same.
    private void assertCreateRollbackWaitsForAnInvalidationWritingTheStateFile(
            boolean isBaseWriter,
            String reason,
            StateFileWriteFailure failure
    ) throws Exception {
        final LiveViewStateFileFault fault = new LiveViewStateFileFault();
        assertMemoryLeak(fault, () -> {
            final LiveViewEventRecorder events = new LiveViewEventRecorder();
            events.start();
            try {
                final TableToken baseToken = createRollbackFixture(isBaseWriter);
                final Thread createThread = Thread.currentThread();
                final AtomicReference<LiveViewInstance> partialRef = new AtomicReference<>();
                final AtomicReference<Thread> invalidatorRef = new AtomicReference<>();
                final AtomicReference<Throwable> invalidatorError = new AtomicReference<>();
                final CountDownLatch invalidatorInsideTheOpen = new CountDownLatch(1);
                final AtomicBoolean isRollbackAtTheMark = new AtomicBoolean();
                registerBaseTableFault = () -> {
                    final LiveViewInstance partial = engine.getLiveViewRegistry().getViewInstance("lv");
                    Assert.assertNotNull("the CREATE must have published the view", partial);
                    partialRef.set(partial);
                    fault.watchStateFile(partial);
                    // On the invalidator, holding the view's monitor, ahead of its open of the state file.
                    fault.runAtNextStateFileOpen(() -> {
                        invalidatorInsideTheOpen.countDown();
                        isRollbackAtTheMark.set(awaitRollbackAtTheMark(createThread, partial));
                        if (failure == StateFileWriteFailure.OPEN) {
                            fault.failStateFileOpens(1);
                        } else if (failure == StateFileWriteFailure.GROWTH) {
                            fault.failStateFileGrowths(1);
                        }
                    });
                    invalidatorRef.set(startThread("lv-invalidator", invalidatorError, () -> {
                        if (isBaseWriter) {
                            engine.invalidateLiveViewsForBaseTable(baseToken, reason);
                        } else {
                            engine.invalidateLiveView(partial, reason);
                        }
                    }));
                    awaitLatch(invalidatorInsideTheOpen, "the invalidation never reached its open of the state file");
                    throw CairoException.critical(0).put(CREATE_FAILURE);
                };
                try {
                    assertCreateFailsAfterPublishing();
                } finally {
                    registerBaseTableFault = null;
                }
                joinWithoutError(invalidatorRef.get(), invalidatorError);
                Assert.assertTrue("the rollback never came to its mark", isRollbackAtTheMark.get());
                Assert.assertEquals("nothing may open the state file once the rollback marked the view dropped", 0, fault.getStateFileOpensAfterDrop());
                Assert.assertEquals(
                        "the invalidation must close the state file holding the view's monitor",
                        failure == StateFileWriteFailure.OPEN ? 0 : 1,
                        fault.getStateFileClosesHoldingTheMonitor()
                );
                Assert.assertEquals(0, fault.getStateFileClosesWithoutTheMonitor());
                Assert.assertEquals(0, fault.getOpenStateFileFdCount());
                final LiveViewInstance partial = partialRef.get();
                final String partialDirName = partial.getLiveViewToken().getDirName();
                Assert.assertTrue(partial.isDropped());
                // The invalidation held the monitor first, so it ran first.
                Assert.assertTrue(partial.isInvalid());
                TestUtils.assertEquals(reason, partial.getInvalidationReason());
                if (isBaseWriter) {
                    final LiveViewInstance sibling = engine.getLiveViewRegistry().getViewInstance("lv0");
                    Assert.assertTrue(sibling.isInvalid());
                    TestUtils.assertEquals(reason, sibling.getInvalidationReason());
                }
                final int persistFailures = failure == StateFileWriteFailure.NONE ? 0 : 1;
                // A log record keeps a line's first 4 KiB, which a reason longer than a page overflows, so the error
                // after such a reason never shows: count its line by the reason's first 1,000 chars.
                final String loggedReason = reason.length() > 1_000 ? reason.substring(0, 1_000) : reason + ", error=";
                Assert.assertEquals(
                        persistFailures,
                        events.count(LiveViewEvent.INVALIDATION_PERSIST_FAILED, COULD_NOT_PERSIST_LINE + partialDirName + ", reason=" + loggedReason)
                );
                assertCreateRolledBackCleanly(events, partialDirName, persistFailures, isBaseWriter ? reason : null);
            } finally {
                events.stop();
            }
        });
    }

    // The rollback of a CREATE of lv that failed once it published the view left nothing behind: none of its steps
    // failed, persistFailures invalidations failed to write the view's state file, the view's directory and names
    // are gone, the same CREATE then succeeds in a directory of its own, and a restart loads lv seeding, next to lv0
    // invalid with siblingReason unless that is null.
    private void assertCreateRolledBackCleanly(
            LiveViewEventRecorder events,
            String partialDirName,
            int persistFailures,
            @Nullable String siblingReason
    ) throws Exception {
        Assert.assertEquals(persistFailures, events.count(LiveViewEvent.INVALIDATION_PERSIST_FAILED));
        events.assertNotLogged(LiveViewEvent.PARTIAL_CREATE_CLEANUP_FAILED);
        events.assertNotLogged(LiveViewEvent.PARTIAL_CREATE_ROLLBACK_FAILED);
        events.assertNotLogged(LiveViewEvent.PARTIAL_CREATE_UNREGISTER_FAILED);
        assertPartialViewGone(partialDirName);
        Assert.assertFalse(engine.getLiveViewRegistry().hasView("lv"));
        Assert.assertNull(engine.getTableTokenIfExists("lv"));

        execute(ROLLBACK_CREATE_SQL);
        final String createdDirName = engine.verifyTableName("lv").getDirName();
        Assert.assertNotEquals(partialDirName, createdDirName);

        // What a restart does: the registries drop their entries and load them back from disk.
        engine.getLiveViewRegistry().clear();
        engine.releaseAllReaders();
        engine.releaseAllWriters();
        engine.releaseInactive();
        engine.closeNameRegistry();
        engine.reloadTableNames();
        engine.buildViewGraphs();
        assertQuery("SELECT view_name, view_status, invalidation_reason FROM live_views() ORDER BY view_name")
                .noLeakCheck()
                .returns("view_name\tview_status\tinvalidation_reason\n"
                        + "lv\tseeding\t\n"
                        + (siblingReason != null ? "lv0\tinvalid\t" + siblingReason + '\n' : ""));
        TestUtils.assertEquals(createdDirName, engine.verifyTableName("lv").getDirName());
        assertPartialViewGone(partialDirName);
    }

    // live_views() reports the view invalid with the reason, and with no in-memory tier, so no in-memory bytes or rows.
    private void assertInvalidWithNoInMemoryRows(String reason) throws Exception {
        assertQuery("SELECT view_status, invalidation_reason, in_mem_bytes, in_mem_rows FROM live_views() WHERE view_name = 'lv'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("view_status\tinvalidation_reason\tin_mem_bytes\tin_mem_rows\n"
                        + "invalid\t" + reason + "\t0\t0\n");
    }

    // base (ts, sym, i) and the never-refreshed view FREEZE_VIEW_SQL over it.
    private LiveViewInstance createFreezeView() throws Exception {
        setCurrentMicros(MicrosTimestampDriver.floor(CLOCK_START));
        execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms IN MEMORY 60s START FROM NOW AS " + FREEZE_VIEW_SQL);
        final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
        Assert.assertNotNull(instance);
        return instance;
    }

    // createFreezeView refreshed past rows AA 1 and BB 2, so it holds a compiled factory, an in-memory tier and a
    // memory tracker.
    private LiveViewInstance createRefreshedFreezeView() throws Exception {
        final LiveViewInstance instance = createFreezeView();
        execute("INSERT INTO base VALUES ('2027-01-01T00:00:01.000000Z', 'AA', 1), ('2027-01-01T00:00:02.000000Z', 'BB', 2)");
        drainWalQueue();
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            driveRefreshToQuiescence(job);
        }
        Assert.assertFalse(instance.isInvalid());
        Assert.assertNotNull(instance.getCompiledFactory());
        Assert.assertNotNull(instance.getInMemoryTier());
        Assert.assertNotNull(instance.getMemoryTracker());
        return instance;
    }

    // Commits a late row 1us above every row of the day that holds the dataset's row a third of
    // the way in, under the row's own key, so that day's repair has more rows to replay than a
    // one-row replay budget lets one turn take. Each late row sorts between its row and the
    // next.
    private void commitLateRowsIntoAClosedDay(long[] tsv, int[] symIdx) throws SqlException {
        final long day = Math.floorDiv(tsv[tsv.length / 3], Micros.DAY_MICROS);
        int k = tsv.length / 3;
        while (k > 0 && Math.floorDiv(tsv[k - 1], Micros.DAY_MICROS) == day) {
            k--;
        }
        final StringSink sql = new StringSink();
        sql.put("INSERT INTO base VALUES ");
        boolean isFirst = true;
        for (; k + 1 < tsv.length && Math.floorDiv(tsv[k], Micros.DAY_MICROS) == day; k++) {
            if (tsv[k + 1] - tsv[k] > 1) {
                sql.put(isFirst ? "(" : ", (").put(tsv[k] + 1).put("::timestamp, ")
                        .put(symIdx[k] < 0 ? "null" : "'" + SYMBOLS[symIdx[k]] + "'").put(", 1, 1.0)");
                isFirst = false;
            }
        }
        Assert.assertFalse("the day must hold a row to correct", isFirst);
        execute(sql);
    }

    // One base commit refreshed 1.2s after the last, past the 1s checkpoint cadence.
    private void commitAndRefresh(LiveViewRefreshJob job, String values) throws Exception {
        execute("INSERT INTO base (ts, sym, x) VALUES " + values);
        drainWalQueue();
        setCurrentMicros(currentMicros + 1_200_000);
        drainJob(job);
        drainWalQueue();
    }

    private void assertInitialTierCursorClosed(boolean hasInjectedFailure) throws Exception {
        setCurrentMicros(MicrosTimestampDriver.floor(CLOCK_START));
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_IN_MEMORY_BUFFER_GROWTH_BYTES, 0);
        execute("CREATE TABLE base (ts TIMESTAMP, i LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("""
                CREATE LIVE VIEW lv FLUSH EVERY 100ms IN MEMORY 60s START FROM NOW AS
                SELECT ts, i, count(*) OVER (
                    PARTITION BY 0 ORDER BY ts ROWS BETWEEN 1_000_000 PRECEDING AND CURRENT ROW
                ) AS rn FROM base
                """);
        execute("""
                INSERT INTO base VALUES
                    ('2027-01-01T00:00:00.000000Z', 1),
                    ('2027-01-01T00:00:02.000000Z', 3)
                """);
        try (LiveViewRefreshJob warmupJob = new LiveViewRefreshJob(0, engine, 1)) {
            drainWalQueue();
            setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
            drainJob(warmupJob);
            drainWalQueue();

            final LiveViewInMemoryTier tier = engine.getLiveViewRegistry().getViewInstance("lv").getInMemoryTier();
            Assert.assertNotNull(tier);
            final int initialIdx = tier.getPublishedIdx();
            final AtomicBoolean releasedBeforeFactoryClose = new AtomicBoolean();
            final AtomicBoolean isRunning = new AtomicBoolean(true);
            final AtomicLong refreshTicks = new AtomicLong();
            final AtomicLong swapsObserved = new AtomicLong();
            final AtomicLong inPlacePublishesObserved = new AtomicLong();
            final ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
            final RuntimeException injectedFailure = new RuntimeException("injected refresh failure");
            execute("INSERT INTO base VALUES ('2027-01-01T00:00:01.000000Z', 2)");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1) {
                private int runs;

                @Override
                public boolean run() {
                    if (runs++ == 0) {
                        Assert.assertFalse("the driver must pin the original slot before refreshing", isTierSlotWritable(tier, initialIdx));
                        if (hasInjectedFailure) {
                            throw injectedFailure;
                        }
                        return super.run();
                    }
                    Assert.assertEquals(1, swapsObserved.get());
                    Assert.assertTrue("the driver must release the pin before its next pass", isTierSlotWritable(tier, initialIdx));
                    isRunning.set(false);
                    return false;
                }
            }) {
                final Thread driver = newTierSwapRefreshThread(
                        job, tier, engine.verifyTableName("base"), new CyclicBarrier(1), isRunning, refreshTicks,
                        swapsObserved, inPlacePublishesObserved, errors, CLOCK_ADVANCE_MICROS,
                        () -> releasedBeforeFactoryClose.set(isTierSlotWritable(tier, initialIdx))
                );
                try {
                    driver.start();
                    TestUtils.joinThreads(driver);
                } finally {
                    isRunning.set(false);
                    TestUtils.joinThreads(driver);
                }
            }
            if (hasInjectedFailure) {
                Assert.assertSame(injectedFailure, errors.poll());
                Assert.assertEquals(0, refreshTicks.get());
                Assert.assertEquals(0, swapsObserved.get());
            }
            Assert.assertEquals(0, inPlacePublishesObserved.get());
            if (!errors.isEmpty()) {
                throw new AssertionError("refresh driver failed", errors.peek());
            }
            Assert.assertTrue("the driver must release its cursor before closing the factory", releasedBeforeFactoryClose.get());
            driveRefreshToQuiescence(warmupJob);
        }
        assertQuery("SELECT * FROM lv")
                .noLeakCheck() // The caller owns the memory-leak scope and the live-view registry.
                .timestamp("ts")
                .expectSize()
                .returns("""
                        ts\ti\trn
                        2027-01-01T00:00:00.000000Z\t1\t1
                        2027-01-01T00:00:01.000000Z\t2\t2
                        2027-01-01T00:00:02.000000Z\t3\t3
                        """);
        assertNoRefreshFaults("lv");
    }

    // Whether the published slot's symbol horizon passes the committed symbol count of the view's
    // table, which lvReader reads: the test the rewind makes of a pinned slot before it refuses.
    // Called on the refresh driver's thread, the only thread that stamps a horizon.
    private static boolean isPublishedSlotPastCommittedSymbols(LiveViewInstance instance, TableReader lvReader) {
        final LiveViewInMemoryTier tier = instance.getInMemoryTier();
        if (tier == null) {
            return false;
        }
        lvReader.reload();
        final LiveViewSymbolCache cache = tier.getSymbolCache();
        final LiveViewInMemoryBuffer slot = tier.getSlot(tier.getPublishedIdx());
        for (int i = 0, n = cache.symbolColumnCount(); i < n; i++) {
            final int col = cache.symbolColumnIndexAt(i);
            if (slot.newSymbolMaxId(col) > lvReader.getSymbolMapReader(col).getSymbolCount()) {
                return true;
            }
        }
        return false;
    }

    private static boolean isTierSlotWritable(LiveViewInMemoryTier tier, int slotIdx) {
        if (tier.tryAcquireWrite(slotIdx) == null) {
            return false;
        }
        tier.releaseWriteWithoutPublish(slotIdx);
        return true;
    }

    // Builds a thread that awaits the barrier and then invalidates the base's live views, at a point it draws:
    // as soon as DROP LIVE VIEW marks the view dropped, or after a random number of pauses. It invalidates them
    // through a base UPDATE, which invalidates them once a WAL apply, the refresh driver's, applies it to a row,
    // or through the base-table writer directly. Draws its knobs from rnd and logs them, so a seed reproduces
    // the run.
    private Thread newBaseInvalidatorThread(
            Rnd rnd,
            LiveViewInstance instance,
            TableToken baseToken,
            CyclicBarrier barrier,
            ConcurrentLinkedQueue<Throwable> errors
    ) {
        final boolean isUpdate = rnd.nextBoolean();
        final boolean isAtDropMark = rnd.nextBoolean();
        final int spins = rnd.nextInt(100_000);
        LOG.info().$("LV concurrency base invalidator: update=").$(isUpdate)
                .$(", atDropMark=").$(isAtDropMark)
                .$(", spins=").$(spins).$();
        return new Thread(() -> {
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(AllowAllSecurityContext.INSTANCE)) {
                barrier.await();
                if (isAtDropMark) {
                    // The main thread fires the drop right after the barrier; only a broken drop waits this out.
                    awaitDropped(instance, 60_000);
                } else {
                    for (int spin = spins; spin > 0; spin--) {
                        Os.pause();
                    }
                }
                if (isUpdate) {
                    execute("UPDATE base SET x = x + 1", context);
                } else {
                    engine.invalidateLiveViewsForBaseTable(baseToken, "invalidated during the drop");
                }
            } catch (Throwable th) {
                errors.add(th);
            } finally {
                clearWorkerThreadLocals();
            }
        }, "lv-base-invalidator");
    }

    // Like newPacedWriterThread, but for the var-size base table (ts, vs STRING,
    // vv VARCHAR): writer w ingests the round-robin slice fromIndex+w, fromIndex+w+numWriters,
    // ... one batch per refresh tick. Each row's var-length values are derived from its
    // (unique) timestamp - vs is the decimal ts, vv is 'v' + the decimal ts - so a reader
    // can decode them back and detect a torn var-length read. The cross-writer commit
    // interleaving is what produces O3, which drives the in-mem tier rebuild against the
    // live readers; the pacing is what keeps the writers from finishing inside the driver's
    // first tick and leaving the readers nothing to race.
    private Thread newPacedVarSizeWriterThread(
            int writerId,
            int numWriters,
            int fromIndex,
            int rowCount,
            int batch,
            long[] tsv,
            TableToken baseToken,
            CyclicBarrier barrier,
            AtomicLong refreshTicks,
            ConcurrentLinkedQueue<Throwable> errors
    ) {
        return new Thread(() -> {
            final StringSink strSink = new StringSink();
            final Utf8StringSink vcSink = new Utf8StringSink();
            try (WalWriter walWriter = engine.getWalWriter(baseToken)) {
                barrier.await(REFRESH_TICK_WAIT_NANOS, TimeUnit.NANOSECONDS);
                int sinceCommit = 0;
                for (int k = fromIndex + writerId; k < rowCount && errors.isEmpty(); k += numWriters) {
                    appendVarSizeRow(walWriter, tsv[k], strSink, vcSink);
                    if (++sinceCommit >= batch) {
                        walWriter.commit();
                        sinceCommit = 0;
                        awaitRefreshTick(refreshTicks, errors);
                    }
                }
                if (errors.isEmpty()) {
                    walWriter.commit();
                }
            } catch (Throwable th) {
                errors.add(th);
                barrier.reset();
            } finally {
                clearWorkerThreadLocals();
            }
        }, "lv-paced-varsize-writer-" + writerId);
    }

    // Like newWriterThread, but the writer waits for the refresh driver to complete a tick
    // after each commit, so its slice trickles in one batch per refresh cycle instead of
    // all inside the driver's first one. That is what gives the readers many publishes to
    // race rather than one; see runParallelFilterTierSwapSoak. The wait is bounded so a
    // driver that dies (or never starts) fails the run through the errors queue rather
    // than hanging it.
    private Thread newPacedWriterThread(
            int writerId,
            int numWriters,
            int fromIndex,
            int rowCount,
            int batch,
            long[] tsv,
            int[] symIdx,
            long[] iv,
            double[] xv,
            TableToken baseToken,
            CyclicBarrier barrier,
            AtomicLong refreshTicks,
            ConcurrentLinkedQueue<Throwable> errors
    ) {
        return new Thread(() -> {
            try (WalWriter walWriter = engine.getWalWriter(baseToken)) {
                barrier.await(REFRESH_TICK_WAIT_NANOS, TimeUnit.NANOSECONDS);
                int sinceCommit = 0;
                for (int k = fromIndex + writerId; k < rowCount && errors.isEmpty(); k += numWriters) {
                    appendRow(walWriter, tsv[k], symIdx[k], iv[k], xv[k]);
                    if (++sinceCommit >= batch) {
                        walWriter.commit();
                        sinceCommit = 0;
                        awaitRefreshTick(refreshTicks, errors);
                    }
                }
                if (errors.isEmpty()) {
                    walWriter.commit();
                }
            } catch (Throwable th) {
                errors.add(th);
                barrier.reset();
            } finally {
                clearWorkerThreadLocals();
            }
        }, "lv-paced-writer-" + writerId);
    }

    // The late half of a stream-and-late pair (see newPacedStreamWriterThread): it commits the
    // rows isLate marks, in ascending ts order, each once the stream has committed a row lagRows
    // past it or has finished, one row per commit and one commit per refresh tick. Each row then
    // lands below the stream's head, and a lag past a day jump puts it in a closed anchor day.
    // It stops early once isStopRequested is set.
    private Thread newPacedLateWriterThread(
            boolean[] isLate,
            int lagRows,
            long[] tsv,
            int[] symIdx,
            ObjList<String> symbols,
            long[] iv,
            double[] xv,
            TableToken baseToken,
            CyclicBarrier barrier,
            AtomicInteger streamedTo,
            AtomicBoolean isStreamDone,
            AtomicBoolean isStopRequested,
            AtomicLong refreshTicks,
            ConcurrentLinkedQueue<Throwable> errors
    ) {
        return new Thread(() -> {
            try (WalWriter walWriter = engine.getWalWriter(baseToken)) {
                barrier.await(REFRESH_TICK_WAIT_NANOS, TimeUnit.NANOSECONDS);
                for (int k = 0, n = isLate.length; k < n && errors.isEmpty() && !isStopRequested.get(); k++) {
                    if (!isLate[k]) {
                        continue;
                    }
                    while (streamedTo.get() < k + lagRows && !isStreamDone.get() && errors.isEmpty()) {
                        awaitRefreshTick(refreshTicks, errors);
                    }
                    final int s = symIdx[k];
                    appendRow(walWriter, tsv[k], s < 0 ? null : symbols.getQuick(s), iv[k], xv[k]);
                    walWriter.commit();
                    awaitRefreshTick(refreshTicks, errors);
                }
            } catch (Throwable th) {
                errors.add(th);
                barrier.reset();
            } finally {
                clearWorkerThreadLocals();
            }
        }, "lv-paced-late-writer");
    }

    // The streaming half of a stream-and-late pair: it commits every row isLate does not mark,
    // in ascending ts order, batch rows a commit and commitsPerTick commits per refresh tick,
    // and raises streamedTo to each commit's last row. Its commits are all in order, so the
    // stream drains as an un-flushed lead between flushes, and the late rows are
    // newPacedLateWriterThread's alone. It stops early once isStopRequested is set, and raises
    // isStreamDone on exit, failed or not, so the late writer never waits on a stream that has
    // stopped.
    private Thread newPacedStreamWriterThread(
            boolean[] isLate,
            int batch,
            int commitsPerTick,
            long[] tsv,
            int[] symIdx,
            ObjList<String> symbols,
            long[] iv,
            double[] xv,
            TableToken baseToken,
            CyclicBarrier barrier,
            AtomicInteger streamedTo,
            AtomicBoolean isStreamDone,
            AtomicBoolean isStopRequested,
            AtomicLong refreshTicks,
            ConcurrentLinkedQueue<Throwable> errors
    ) {
        return new Thread(() -> {
            try (WalWriter walWriter = engine.getWalWriter(baseToken)) {
                barrier.await(REFRESH_TICK_WAIT_NANOS, TimeUnit.NANOSECONDS);
                int sinceCommit = 0;
                int commitsThisTick = 0;
                for (int k = 0, n = isLate.length; k < n && errors.isEmpty() && !isStopRequested.get(); k++) {
                    if (isLate[k]) {
                        continue;
                    }
                    final int s = symIdx[k];
                    appendRow(walWriter, tsv[k], s < 0 ? null : symbols.getQuick(s), iv[k], xv[k]);
                    if (++sinceCommit >= batch) {
                        walWriter.commit();
                        streamedTo.set(k);
                        sinceCommit = 0;
                        if (++commitsThisTick >= commitsPerTick) {
                            commitsThisTick = 0;
                            awaitRefreshTick(refreshTicks, errors);
                        }
                    }
                }
                if (errors.isEmpty()) {
                    walWriter.commit();
                }
            } catch (Throwable th) {
                errors.add(th);
                barrier.reset();
            } finally {
                isStreamDone.set(true);
                clearWorkerThreadLocals();
            }
        }, "lv-paced-stream-writer");
    }

    // A refresh worker on its own thread, the way a pool worker runs its LiveViewRefreshJob:
    // it awaits the barrier, then runs the job until the soak stops it, counting the turns that
    // reported work - the soak's evidence that this worker took part rather than spinning idle
    // beside the others.
    private Thread newRefreshWorkerThread(
            int workerId,
            LiveViewRefreshJob job,
            CyclicBarrier barrier,
            AtomicBoolean isRunning,
            AtomicLong workedTurns,
            ConcurrentLinkedQueue<Throwable> errors
    ) {
        return new Thread(() -> {
            try {
                barrier.await(REFRESH_TICK_WAIT_NANOS, TimeUnit.NANOSECONDS);
                while (isRunning.get() && errors.isEmpty()) {
                    if (job.run()) {
                        workedTurns.incrementAndGet();
                    } else {
                        Os.pause();
                    }
                }
            } catch (Throwable th) {
                errors.add(th);
                barrier.reset();
            } finally {
                clearWorkerThreadLocals();
            }
        }, REFRESH_WORKER_THREAD_NAME + workerId);
    }

    private Thread newTierSwapRefreshThread(
            LiveViewRefreshJob job,
            LiveViewInMemoryTier tier,
            TableToken baseToken,
            CyclicBarrier barrier,
            AtomicBoolean isRunning,
            AtomicLong refreshTicks,
            AtomicLong swapsObserved,
            AtomicLong inPlacePublishesObserved,
            ConcurrentLinkedQueue<Throwable> errors,
            long clockStepMicros,
            Runnable beforeFactoryClose
    ) {
        return new Thread(() -> {
            try (
                    SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine);
                    SqlCompiler compiler = engine.getSqlCompiler();
                    RecordCursorFactory factory = compiler.compile("SELECT * FROM lv", ctx).getRecordCursorFactory()
            ) {
                // Pin the pre-warmed slot before releasing the writers. A run can publish
                // twice (0 -> 1 -> 0), hiding both swaps from the index sample. This real
                // reader prevents the second swap until the driver observes the first.
                final RecordCursorFactory read = unwrapReadFactory(factory);
                RecordCursor initialCursor = read.getCursor(ctx);
                try {
                    Assert.assertTrue("the startup cursor must pin the tier", isTierRead(read, initialCursor));
                    int lastPublishedIdx = tier.getPublishedIdx();
                    long lastPublishedLvSeqTxn = tier.getSlot(lastPublishedIdx).lvSeqTxn();
                    barrier.await(REFRESH_TICK_WAIT_NANOS, TimeUnit.NANOSECONDS);
                    long clockedBaseSeqTxn = Numbers.LONG_NULL;
                    while (isRunning.get() && errors.isEmpty()) {
                        clockedBaseSeqTxn = advanceClockOnDrain(baseToken, clockedBaseSeqTxn, clockStepMicros);
                        drainWalQueue();
                        // Sample between passes: O3 can publish in place without changing the
                        // slot index. This driver owns every refresh, so it can read the stamp
                        // without a pin after job.run() returns.
                        for (int i = 0; i < REFRESH_PASSES_PER_TICK && job.run(); i++) {
                            final int publishedIdx = tier.getPublishedIdx();
                            final long publishedLvSeqTxn = tier.getSlot(publishedIdx).lvSeqTxn();
                            if (publishedIdx != lastPublishedIdx) {
                                swapsObserved.incrementAndGet();
                                // Close on the owning thread, outside job.run(). Subsequent
                                // churn stays uncoordinated; the counter remains a lower bound.
                                initialCursor = Misc.free(initialCursor);
                            } else if (publishedLvSeqTxn != lastPublishedLvSeqTxn) {
                                inPlacePublishesObserved.incrementAndGet();
                            }
                            lastPublishedIdx = publishedIdx;
                            lastPublishedLvSeqTxn = publishedLvSeqTxn;
                        }
                        refreshTicks.incrementAndGet();
                    }
                } finally {
                    Misc.free(initialCursor);
                    if (beforeFactoryClose != null) {
                        beforeFactoryClose.run();
                    }
                }
            } catch (Throwable th) {
                errors.add(th);
                barrier.reset();
            } finally {
                clearWorkerThreadLocals();
            }
        }, "lv-refresh-driver");
    }

    // Builds a writer thread that owns its own WalWriter and ingests a round-robin
    // slice of [fromIndex, rowCount): writer w gets fromIndex+w, fromIndex+w+numWriters,
    // ... The slices are disjoint and globally ts-ordered, so timestamps stay unique;
    // the cross-writer commit interleaving is what produces O3. The thread awaits the
    // barrier before its first write and clears thread-locals on exit for the leak check.
    private Thread newWriterThread(
            int writerId,
            int numWriters,
            int fromIndex,
            int rowCount,
            int batch,
            long[] tsv,
            int[] symIdx,
            long[] iv,
            double[] xv,
            TableToken baseToken,
            CyclicBarrier barrier,
            ConcurrentLinkedQueue<Throwable> errors
    ) {
        return new Thread(() -> {
            try (WalWriter walWriter = engine.getWalWriter(baseToken)) {
                barrier.await();
                int sinceCommit = 0;
                for (int k = fromIndex + writerId; k < rowCount; k += numWriters) {
                    appendRow(walWriter, tsv[k], symIdx[k], iv[k], xv[k]);
                    if (++sinceCommit >= batch) {
                        walWriter.commit();
                        sinceCommit = 0;
                    }
                }
                walWriter.commit();
            } catch (Throwable th) {
                errors.add(th);
            } finally {
                clearWorkerThreadLocals();
            }
        }, "lv-writer-" + writerId);
    }

    // driveRefreshToQuiescence over several refresh workers, the way a pool runs them: every pass
    // drains each job in turn, so a repair one worker parked is resumed by that worker. Fails if
    // the jobs still find work after REFRESH_QUIESCENCE_PASSES passes.
    private void driveRefreshToQuiescence(ObjList<LiveViewRefreshJob> jobs) {
        for (int i = 0; i < REFRESH_QUIESCENCE_PASSES; i++) {
            advanceClockToNextRefreshPass();
            drainWalQueue();
            boolean isProgressed = false;
            for (int j = 0, n = jobs.size(); j < n; j++) {
                isProgressed |= drainJob(jobs.getQuick(j));
            }
            drainWalQueue();
            if (!isProgressed && nextRefreshRetryMicros() == Numbers.LONG_NULL) {
                return;
            }
        }
        Assert.fail("live view refresh did not quiesce within " + REFRESH_QUIESCENCE_PASSES
                + " passes over " + jobs.size() + " refresh workers");
    }

    // Opens a fresh cursor over the anchored (ts, sym, i, s, c) view of the parked-repair and
    // symbol soaks and checks every row against the dataset the view derives from: timestamps
    // ascend, each names a dataset row, the key and value are that row's, and the count lies
    // between 1 and the count the whole dataset gives the row (dayCounts, see dailyKeyCounts).
    // A view mid-flight can lack rows, or hold a count a late row raises later, but never a row
    // the dataset lacks, a key or value off its base row, or a count past the whole dataset's:
    // a fold of the same rows twice shows there, and so does a symbol id that resolves to
    // another row's label. symIdx indexes symbols, or SYMBOLS when symbols is null.
    // <p>
    // A pauseAtRow of 0 or more sleeps pauseMillis before that row, holding the cursor's tier
    // pin across whatever the refresh worker does meanwhile. A read that routed through the tier
    // counts into routedReads, when given. whilePinned, when given, runs once the cursor is open,
    // before its first row. Returns the rows it checked.
    private long readAnchoredViewOnce(
            long[] tsv,
            int[] symIdx,
            @Nullable ObjList<String> symbols,
            long[] iv,
            long[] dayCounts,
            int pauseAtRow,
            int pauseMillis,
            @Nullable AtomicLong routedReads,
            @Nullable Runnable whilePinned
    ) throws Exception {
        try (
                SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine);
                SqlCompiler compiler = engine.getSqlCompiler();
                RecordCursorFactory factory = compiler.compile("SELECT * FROM lv", ctx).getRecordCursorFactory()
        ) {
            final RecordCursorFactory read = unwrapReadFactory(factory);
            try (RecordCursor cursor = read.getCursor(ctx)) {
                if (routedReads != null && isTierRead(read, cursor)) {
                    routedReads.incrementAndGet();
                }
                if (whilePinned != null) {
                    whilePinned.run();
                }
                final Record record = cursor.getRecord();
                long prevTs = Long.MIN_VALUE;
                long rows = 0;
                while (cursor.hasNext()) {
                    if (rows == pauseAtRow) {
                        Os.sleep(pauseMillis);
                    }
                    final long ts = record.getTimestamp(0);
                    if (ts <= prevTs) {
                        throw new AssertionError("ts not strictly ascending: prevTs=" + prevTs + ", ts=" + ts);
                    }
                    final int k = Arrays.binarySearch(tsv, ts);
                    if (k < 0) {
                        throw new AssertionError("the view holds a row the dataset lacks: ts=" + ts);
                    }
                    final CharSequence sym = record.getSymA(1);
                    final int s = symIdx[k];
                    final String expectedSym = s < 0 ? null : symbols != null ? symbols.getQuick(s) : SYMBOLS[s];
                    if (!Chars.equalsNullable(expectedSym, sym)) {
                        throw new AssertionError("sym off its base row: ts=" + ts + ", expected=" + expectedSym + ", actual=" + sym);
                    }
                    final long i = record.getLong(2);
                    if (i != iv[k]) {
                        throw new AssertionError("i off its base row: ts=" + ts + ", expected=" + iv[k] + ", actual=" + i);
                    }
                    final long c = record.getLong(4);
                    if (c < 1 || c > dayCounts[k]) {
                        throw new AssertionError("count outside [1, " + dayCounts[k] + "]: ts=" + ts + ", sym=" + sym + ", c=" + c);
                    }
                    prevTs = ts;
                    rows++;
                }
                return rows;
            }
        }
    }

    // Starts a reader that opens a cursor over the anchored view, which pins the published slot
    // of its in-mem tier, and returns once the cursor is open. The reader holds its pin until
    // release counts down, then checks its rows as readAnchoredViewOnce does.
    private Thread startSlotPinner(
            long[] tsv,
            int[] symIdx,
            ObjList<String> symbols,
            long[] iv,
            long[] dayCounts,
            CountDownLatch release,
            AtomicLong checkedRows,
            ConcurrentLinkedQueue<Throwable> errors
    ) {
        final CountDownLatch isOpen = new CountDownLatch(1);
        final Thread pinner = new Thread(() -> {
            try {
                checkedRows.addAndGet(readAnchoredViewOnce(
                        tsv, symIdx, symbols, iv, dayCounts, -1, 0, null,
                        () -> {
                            isOpen.countDown();
                            awaitLatch(release, "the driver must release the pinner");
                        }
                ));
            } catch (Throwable th) {
                errors.add(th);
            } finally {
                isOpen.countDown();
                clearWorkerThreadLocals();
            }
        }, "lv-symbol-pinner");
        pinner.start();
        awaitLatch(isOpen, "the pinner must open its cursor");
        return pinner;
    }

    // Opens a fresh cursor over the (ts, sym, i, v) sum() view and fully drains it, checking
    // every row against the dataset it derives from: timestamps strictly ascend, each names a
    // dataset row, and the row's sym label and i value are that row's. Called in a tight loop by
    // the reader threads while the view refreshes concurrently; the view is mid-flight, so the
    // row count and the aggregate are left to the final single-threaded oracle, but no
    // committed snapshot may hold a row the dataset lacks or a label or value off its base row.
    // A torn read or a corrupt tier slot surfaces as one of those, as an exception, or as a JVM
    // crash. Returns whether the read routed through the in-mem tier.
    private boolean readViewOnce(long[] tsv, int[] symIdx, long[] iv) throws Exception {
        try (
                SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine);
                SqlCompiler compiler = engine.getSqlCompiler();
                RecordCursorFactory factory = compiler.compile("SELECT * FROM lv", ctx).getRecordCursorFactory()
        ) {
            final RecordCursorFactory read = unwrapReadFactory(factory);
            try (RecordCursor cursor = read.getCursor(ctx)) {
                final Record record = cursor.getRecord();
                long prevTs = Long.MIN_VALUE;
                while (cursor.hasNext()) {
                    final long ts = record.getTimestamp(0);
                    if (ts <= prevTs) {
                        throw new AssertionError("ts not strictly ascending: prevTs=" + prevTs + ", ts=" + ts);
                    }
                    final int k = Arrays.binarySearch(tsv, ts);
                    if (k < 0) {
                        throw new AssertionError("the view holds a row the dataset lacks: ts=" + ts);
                    }
                    final CharSequence sym = record.getSymA(1);
                    final String expectedSym = symIdx[k] < 0 ? null : SYMBOLS[symIdx[k]];
                    if (!Chars.equalsNullable(expectedSym, sym)) {
                        throw new AssertionError("sym off its base row: ts=" + ts + ", expected=" + expectedSym + ", actual=" + sym);
                    }
                    final long i = record.getLong(2);
                    if (i != iv[k]) {
                        throw new AssertionError("i off its base row: ts=" + ts + ", expected=" + iv[k] + ", actual=" + i);
                    }
                    record.getLong(3); // v, the sum aggregate
                    prevTs = ts;
                }
                return isTierRead(read, cursor);
            }
        }
    }

    // Opens a fresh cursor over the SYMBOL-free row_number() view (columns ts, i, rn) and
    // drains it, asserting the per-snapshot invariant (see
    // assertRowNumberSnapshotInvariant). Unfiltered, so it reads through the record-cursor
    // path's seam routing (Mode B).
    // <p>
    // Returns whether this read routed through the in-mem tier rather than falling back to
    // disk-only, which the soak counts as its evidence that the readers actually reached the
    // tier while it ran, using the routing decision of this cursor.
    private boolean readRowNumberViewOnce() throws Exception {
        try (
                SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine);
                SqlCompiler compiler = engine.getSqlCompiler();
                RecordCursorFactory factory = compiler.compile("SELECT * FROM lv", ctx).getRecordCursorFactory()
        ) {
            final RecordCursorFactory read = unwrapReadFactory(factory);
            try (RecordCursor cursor = read.getCursor(ctx)) {
                assertRowNumberSnapshotInvariant(cursor);
                return isTierRead(read, cursor);
            }
        }
    }

    // The same snapshot read as readRowNumberViewOnce, but FILTERED, so it routes through
    // the page-frame path: the parallel filter runs over the tier's synthetic frame the
    // way it runs over a native partition. The context declares the filter pool's worker
    // count, which is what enables the parallel filter at all (see
    // SqlExecutionContextImpl's parallelFilterEnabled) and puts the reduce work on those
    // threads rather than on this one.
    // <p>
    // The predicate keeps every row, deliberately: it makes the read take the frame path
    // without weakening the invariant to a subset the assertion could not check. What a
    // filter DISCARDS over a tier frame is pinned deterministically elsewhere
    // (LiveViewInMemReadTest#testPageFrameFilteredReadServesLeadFromRam); what this needs
    // is for every slot row to reach a worker.
    // <p>
    // Returns whether this read's shape found the tier's frame rather than the base scan's,
    // which the soak counts. Batch observes its open segment. The legacy probe is a second cursor rather than
    // the filter's own - that one is private to the async factory - so it answers for the
    // instant just before the read, over the identical predicate. That is enough for what
    // the count is for: proving the soak was routing at all while it ran, rather than
    // spending itself against a tier the fence had shut it out of.
    private boolean readFilteredRowNumberViewOnce() throws Exception {
        try (
                SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine, FILTER_WORKER_COUNT);
                SqlCompiler compiler = engine.getSqlCompiler();
                RecordCursorFactory factory = compiler.compile(FILTERED_VIEW_SQL, ctx).getRecordCursorFactory()
        ) {
            final RecordCursorFactory read = unwrapReadFactory(factory);
            if (read instanceof BatchRecordCursorFactory batch) {
                try (RecordCursor cursor = factory.getCursor(ctx)) {
                    final boolean routed = batch.hasOpenLiveViewFrames();
                    assertRowNumberSnapshotInvariant(cursor);
                    return routed;
                }
            }
            final boolean routed;
            try (PageFrameCursor probe = read.getPageFrameCursor(ctx, ORDER_ASC)) {
                routed = probe instanceof LiveViewPageFrameCursor;
            }
            try (RecordCursor cursor = factory.getCursor(ctx)) {
                assertRowNumberSnapshotInvariant(cursor);
            }
            return routed;
        }
    }

    // The per-snapshot invariant of the SYMBOL-free row_number() view (columns ts, i, rn):
    // rows come back ts-ascending (the designated-timestamp total order) and rn is a
    // gapless 1..N sequence in that order. row_number() OVER () numbers rows in
    // ts-ascending scan order and the O3 replay re-sequences the whole table, so any
    // committed snapshot - served disk-only, through Mode B, or through the tier's page
    // frame - must satisfy it. A torn read, a seam duplicate/gap, or a stale pre-O3 row
    // re-stamped into the slot breaks it. The view is mid-flight, so the row count itself
    // is not asserted; the final single-threaded oracle validates the full contents after
    // quiescence.
    private static void assertRowNumberSnapshotInvariant(RecordCursor cursor) {
        final Record record = cursor.getRecord();
        long prevTs = Long.MIN_VALUE;
        long expectedRn = 1;
        while (cursor.hasNext()) {
            long ts = record.getLong(0);
            long rn = record.getLong(2);
            if (ts <= prevTs) {
                throw new AssertionError("ts not strictly ascending: prevTs=" + prevTs + ", ts=" + ts);
            }
            if (rn != expectedRn) {
                throw new AssertionError("rn not a gapless 1..N sequence: expected=" + expectedRn
                        + ", actual=" + rn + ", ts=" + ts);
            }
            prevTs = ts;
            expectedRn++;
        }
    }

    // Opens a fresh cursor over the var-size row_number() view (columns ts, vs
    // STRING, vv VARCHAR, rn) and drains it, asserting the per-snapshot invariant
    // that holds for every consistent LV-table version: rows come back
    // ts-ascending, rn is a gapless 1..N sequence, and the two var-length
    // passthroughs decode back to their ts-derived values (vs == the decimal ts,
    // vv == 'v' + the decimal ts). Reading vs/vv dereferences the tier's
    // var-length (data, aux) regions, so a torn read - a stale base pointer after a
    // realloc, a seam dup/gap, a use-after-free - surfaces as a value mismatch or a
    // crash. The view is mid-flight, so the row count itself is not asserted here;
    // the final single-threaded oracle validates the full contents after quiescence.
    // <p>
    // Returns whether this read routed through the in-mem tier, which the soak counts as
    // its evidence that the var-length reads actually dereferenced the tier's (data, aux)
    // regions while it ran.
    private boolean readVarSizeViewOnce() throws Exception {
        try (
                SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine);
                SqlCompiler compiler = engine.getSqlCompiler();
                RecordCursorFactory factory = compiler.compile("SELECT * FROM lv", ctx).getRecordCursorFactory()
        ) {
            final RecordCursorFactory read = unwrapReadFactory(factory);
            try (RecordCursor cursor = read.getCursor(ctx)) {
                final Record record = cursor.getRecord();
                long prevTs = Long.MIN_VALUE;
                long expectedRn = 1;
                while (cursor.hasNext()) {
                    final long ts = record.getLong(0);
                    final CharSequence vs = record.getStrA(1);
                    final Utf8Sequence vv = record.getVarcharA(2);
                    final long rn = record.getLong(3);
                    if (ts <= prevTs) {
                        throw new AssertionError("ts not strictly ascending: prevTs=" + prevTs + ", ts=" + ts);
                    }
                    if (rn != expectedRn) {
                        throw new AssertionError("rn not a gapless 1..N sequence: expected=" + expectedRn
                                + ", actual=" + rn + ", ts=" + ts);
                    }
                    long decoded;
                    try {
                        decoded = vs == null ? Long.MIN_VALUE : Numbers.parseLong(vs);
                    } catch (NumericException e) {
                        throw new AssertionError("vs STRING passthrough not numeric: ts=" + ts + ", vs=" + vs);
                    }
                    if (decoded != ts) {
                        throw new AssertionError("vs STRING passthrough mismatch: ts=" + ts + ", vs=" + vs);
                    }
                    if (vv == null || vv.size() == 0 || vv.byteAt(0) != 'v') {
                        throw new AssertionError("vv VARCHAR passthrough mismatch: ts=" + ts + ", vv=" + vv);
                    }
                    prevTs = ts;
                    expectedRn++;
                }
                return isTierRead(read, cursor);
            }
        }
    }

    // A checkpoint-agent thread cycles startCheckpoint/endCheckpoint on the view
    // (the DatabaseCheckpointAgent freeze handshake) while a refresh driver
    // maintains it and writers ingest. The freeze gate serialises against the
    // worker; the try/finally guarantees endCheckpoint so a freeze never leaks and
    // blocks the final quiescence drive. After all threads join and the refresh
    // quiesces single-threaded, the view equals the from-scratch recompute.
    // A teardown other than NONE invalidates or drops the view on a thread of its
    // own at a random agent cycle, while another thread holds the view's monitor on
    // and off as the view's state file writers do, and the agent and the driver run
    // on until the teardown is done; the view then ends invalid, or gone, with
    // nothing of it in memory.
    private void runCheckpointDuringRefresh(Rnd rnd, int numWriters, int rowCount, CheckpointSoakTeardown teardown) throws Exception {
        setCurrentMicros(MicrosTimestampDriver.floor(CLOCK_START));

        final int n = 1 + rnd.nextInt(8);
        final String viewSql = "SELECT " + projection(0, n) + " FROM base";
        final String createSql = "CREATE LIVE VIEW lv FLUSH EVERY 100ms IN MEMORY 60s START FROM NOW AS " + viewSql;

        execute("DROP LIVE VIEW IF EXISTS lv");
        execute("DROP TABLE IF EXISTS base");
        execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");

        final long[] tsv = new long[rowCount];
        final int[] symIdx = new int[rowCount];
        final long[] iv = new long[rowCount];
        final double[] xv = new double[rowCount];
        generateDataset(rnd, rowCount, tsv, symIdx, iv, xv);

        execute(createSql);

        LOG.info().$("LV concurrency checkpoint-during-refresh: writers=").$(numWriters)
                .$(", rows=").$(rowCount).$(", n=").$(n).$(", sql=").$(viewSql).$();

        final TableToken baseToken = engine.verifyTableName("base");
        final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
        Assert.assertNotNull(instance);
        final ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
        final LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1);
        final AtomicBoolean running = new AtomicBoolean(true);
        final boolean hasTeardown = teardown != CheckpointSoakTeardown.NONE;
        // Set once the teardown is done, so the agent and the driver run on until then.
        final AtomicBoolean isTornDown = new AtomicBoolean(!hasTeardown);
        final AtomicLong agentCycles = new AtomicLong();
        try {
            // numWriters writers + the refresh driver + the checkpoint agent (+ the
            // teardown and the monitor holder), released together so the freeze
            // lands while ingestion and refresh are both in flight.
            final CyclicBarrier barrier = new CyclicBarrier(numWriters + 2 + (hasTeardown ? 2 : 0));
            final Thread[] writers = new Thread[numWriters];
            for (int w = 0; w < numWriters; w++) {
                final int batch = 5 + rnd.nextInt(20);
                writers[w] = newWriterThread(w, numWriters, 0, rowCount, batch, tsv, symIdx, iv, xv, baseToken, barrier, errors);
            }
            final Thread teardownThread = hasTeardown
                    ? newCheckpointSoakTeardownThread(rnd, teardown, instance, baseToken, barrier, agentCycles, isTornDown, errors)
                    : null;
            final Thread monitorHolder = hasTeardown
                    ? newViewMonitorHolderThread(rnd, instance, barrier, running, isTornDown, errors)
                    : null;
            final Thread driver = new Thread(() -> {
                try {
                    barrier.await();
                    while (running.get() || !isTornDown.get()) {
                        setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                        drainWalQueue();
                        drainJob(job);
                    }
                } catch (Throwable th) {
                    errors.add(th);
                } finally {
                    clearWorkerThreadLocals();
                }
            }, "lv-refresh-driver");
            final Thread agent = new Thread(() -> {
                try {
                    barrier.await();
                    while (running.get() || !isTornDown.get()) {
                        // Mirror DatabaseCheckpointAgent: freeze, (the per-LV file
                        // copy would run here), unfreeze. The finally guarantees
                        // endCheckpoint regardless of how the freeze interleaves.
                        instance.startCheckpoint(SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
                        try {
                            Thread.yield();
                        } finally {
                            instance.endCheckpoint();
                        }
                        agentCycles.incrementAndGet();
                    }
                } catch (Throwable th) {
                    errors.add(th);
                } finally {
                    clearWorkerThreadLocals();
                }
            }, "lv-checkpoint-agent");

            for (Thread t : writers) {
                t.start();
            }
            driver.start();
            agent.start();
            if (teardownThread != null) {
                teardownThread.start();
                monitorHolder.start();
            }
            for (Thread t : writers) {
                t.join();
            }
            running.set(false);
            if (teardownThread != null) {
                teardownThread.join();
                monitorHolder.join();
            }
            driver.join();
            agent.join();

            if (!errors.isEmpty()) {
                throw new RuntimeException("worker thread failed", errors.peek());
            }

            // Quiesce single-threaded (no agent), then assert the oracle below.
            drainWalQueue();
            driveRefreshToQuiescence(job);
        } finally {
            Misc.free(job);
        }

        if (teardown == CheckpointSoakTeardown.INVALIDATION) {
            Assert.assertTrue(instance.isInvalid());
            TestUtils.assertEquals(CHECKPOINT_SOAK_INVALIDATION_REASON, instance.getInvalidationReason());
            assertRuntimeStateFreed(instance);
            assertInvalidWithNoInMemoryRows(CHECKPOINT_SOAK_INVALIDATION_REASON);
            execute("DROP LIVE VIEW lv");
            execute("DROP TABLE base");
            return;
        }
        if (teardown == CheckpointSoakTeardown.DROP) {
            Assert.assertTrue(instance.isDropped());
            assertRuntimeStateFreed(instance);
            Assert.assertNull(engine.getLiveViewRegistry().getViewInstance("lv"));
            Assert.assertNull(engine.getTableTokenIfExists("lv"));
            execute("DROP TABLE base");
            return;
        }

        TestUtils.assertSqlCursors(
                engine,
                sqlExecutionContext,
                "(" + viewSql + ") ORDER BY 1",
                "(lv) ORDER BY 1",
                LOG,
                true
        );
        assertNoRefreshFaults("lv");

        execute("DROP LIVE VIEW lv");
        execute("DROP TABLE base");
    }

    private void runCheckpointFreezeDuringLatchHeldRewrite() throws Exception {
        setCurrentMicros(MicrosTimestampDriver.floor(CLOCK_START));

        execute("DROP LIVE VIEW IF EXISTS lv");
        execute("DROP TABLE IF EXISTS base");
        execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms IN MEMORY 60s START FROM NOW AS "
                + "SELECT ts, sym, i, sum(i) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) AS v FROM base");

        // One committed base row so the view carries a real durable _lv.s to rewrite.
        final TableToken baseToken = engine.verifyTableName("base");
        try (WalWriter w = engine.getWalWriter(baseToken)) {
            appendRow(w, MicrosTimestampDriver.floor(DATA_START), 0, 1, 1.0);
            w.commit();
        }
        drainWalQueue();

        final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
        Assert.assertNotNull(instance);
        final TableToken lvToken = instance.getLiveViewToken();
        // Advance both floors so each rewrite runs its full body instead of
        // short-circuiting at the <= guard (the guard sits after the removed wait).
        final long advanceConsumed = instance.getStateReader().getLvConsumedSeqTxn() + 1;
        final long advanceApplied = instance.getStateReader().getLastProcessedSeqTxn() + 1;

        final ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
        final CountDownLatch latchHeld = new CountDownLatch(1);

        // Worker: mirrors refreshInstance - takes the refresh latch for the whole
        // turn, then (once the agent has armed the freeze mid-turn) runs the two
        // latch-held _lv.s rewrites. Before waitForUnfrozen() was dropped from them,
        // the first parked forever while still holding the latch.
        final Thread worker = new Thread(() -> {
            try (
                    BlockFileWriter bfw = new BlockFileWriter(configuration.getFilesFacade(), configuration.getCommitMode());
                    Path path = new Path()
            ) {
                Assert.assertTrue(instance.tryLockForRefresh());
                try {
                    latchHeld.countDown();
                    // Spin until the agent arms the freeze, so the rewrites below run
                    // strictly inside its window. It is the INTENT that is observable
                    // here: startCheckpoint publishes freezeInProgress only once it holds
                    // the refresh latch, which this thread is holding for the whole body.
                    final long deadline = System.currentTimeMillis() + 60_000;
                    while (!instance.isFreezeArmed()) {
                        if (System.currentTimeMillis() > deadline) {
                            throw new AssertionError("checkpoint freeze was never armed");
                        }
                        Thread.onSpinWait();
                    }
                    engine.advanceLiveViewConsumedSeqTxn(lvToken, advanceConsumed, bfw, path);
                    // The in-band reconcile caller runs under the refresh latch, so applyLiveViewData
                    // does not park on waitForUnfrozen().
                    engine.applyLiveViewData(lvToken, advanceApplied, bfw, path);
                } finally {
                    instance.unlockAfterRefresh();
                }
            } catch (Throwable th) {
                errors.add(th);
            } finally {
                clearWorkerThreadLocals();
            }
        }, "lv-worker");

        // Agent: mirrors DatabaseCheckpointAgent - once the worker holds the latch,
        // startCheckpoint arms the freeze intent and then waits for that same latch,
        // blocking until the worker releases it after its rewrites.
        final Thread agent = new Thread(() -> {
            try {
                latchHeld.await();
                instance.startCheckpoint(SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
                instance.endCheckpoint();
            } catch (Throwable th) {
                errors.add(th);
            } finally {
                clearWorkerThreadLocals();
            }
        }, "lv-checkpoint-agent");

        worker.start();
        agent.start();

        worker.join(60_000);
        if (worker.isAlive()) {
            // Release a leaked freeze so both threads can unwind before failing.
            // waitForUnfrozen deliberately ignores interrupts until this gate clears.
            instance.endCheckpoint();
            worker.join(60_000);
            agent.join(60_000);
            Assert.fail("advanceLiveViewConsumedSeqTxn deadlocked against a concurrent checkpoint freeze while holding the refresh latch");
        }
        agent.join(60_000);
        Assert.assertFalse("checkpoint agent thread did not finish", agent.isAlive());

        if (!errors.isEmpty()) {
            throw new RuntimeException("worker thread failed", errors.peek());
        }

        execute("DROP LIVE VIEW lv");
        execute("DROP TABLE base");
    }

    private void runConcurrent(
            Rnd rnd,
            int variant,
            int numWriters,
            int rowCount,
            boolean inMemory,
            boolean concurrentRefresh
    ) throws Exception {
        // Reset the clock per run to the fixed CREATE moment so the one-year gap to
        // the data is restored even after a prior run advanced it.
        setCurrentMicros(MicrosTimestampDriver.floor(CLOCK_START));

        final int n = 1 + rnd.nextInt(8);
        final String viewSql = "SELECT " + projection(variant, n) + " FROM base";
        final String createSql = "CREATE LIVE VIEW lv FLUSH EVERY 100ms "
                + (inMemory ? "IN MEMORY 60s " : "")
                + "START FROM NOW AS " + viewSql;

        execute("DROP LIVE VIEW IF EXISTS lv");
        execute("DROP TABLE IF EXISTS base");
        execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");

        LOG.info().$("LV concurrency: variant=").$(variant).$(", writers=").$(numWriters)
                .$(", rows=").$(rowCount).$(", n=").$(n).$(", inMem=").$(inMemory)
                .$(", concurrentRefresh=").$(concurrentRefresh).$(", sql=").$(viewSql).$();

        // Generate the logical dataset: strictly-unique, strictly-increasing
        // timestamps; random symbols and values with occasional NULLs.
        final long[] tsv = new long[rowCount];
        final int[] symIdx = new int[rowCount];
        final long[] iv = new long[rowCount];
        final double[] xv = new double[rowCount];
        generateDataset(rnd, rowCount, tsv, symIdx, iv, xv);

        execute(createSql);

        final TableToken baseToken = engine.verifyTableName("base");
        final ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
        LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1);
        try {
            final int driverCount = concurrentRefresh ? 1 : 0;
            final CyclicBarrier barrier = new CyclicBarrier(numWriters + driverCount);
            final AtomicBoolean ingesting = new AtomicBoolean(true);

            // Each writer owns its own WalWriter and writes a round-robin slice of
            // the rows (writer w gets w, w+numWriters, ...). The slices are disjoint
            // and globally ts-ordered, so timestamps stay unique; the cross-writer
            // commit interleaving is what produces O3.
            final Thread[] writers = new Thread[numWriters];
            for (int w = 0; w < numWriters; w++) {
                final int batch = 5 + rnd.nextInt(20);
                writers[w] = newWriterThread(w, numWriters, 0, rowCount, batch, tsv, symIdx, iv, xv, baseToken, barrier, errors);
            }

            // Optional refresh-driver thread: applies the base WAL and runs the
            // refresh job while ingestion is in flight (steady-state production
            // timing). Only this thread touches the clock during the concurrent
            // phase; the final quiescence drive runs after it has joined.
            final LiveViewRefreshJob driverJob = job;
            final Thread driver = concurrentRefresh ? new Thread(() -> {
                try {
                    barrier.await();
                    while (ingesting.get()) {
                        setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                        drainWalQueue();
                        drainJob(driverJob);
                    }
                } catch (Throwable th) {
                    errors.add(th);
                } finally {
                    clearWorkerThreadLocals();
                }
            }, "lv-refresh-driver") : null;

            for (Thread t : writers) {
                t.start();
            }
            if (driver != null) {
                driver.start();
            }
            for (Thread t : writers) {
                t.join();
            }
            ingesting.set(false);
            if (driver != null) {
                driver.join();
            }

            if (!errors.isEmpty()) {
                throw new RuntimeException("worker thread failed", errors.peek());
            }

            // Quiesce single-threaded, then assert the differential oracle below.
            drainWalQueue();
            driveRefreshToQuiescence(job);
        } finally {
            Misc.free(job);
        }

        // The oracle: the live view must equal the window query recomputed over the
        // base table. ORDER BY 1 (the unique ts) gives both sides a total order;
        // genericStringMatch tolerates SYMBOL-vs-STRING on passthrough.
        TestUtils.assertSqlCursors(
                engine,
                sqlExecutionContext,
                "(" + viewSql + ") ORDER BY 1",
                "(lv) ORDER BY 1",
                LOG,
                true
        );
        assertNoRefreshFaults("lv");

        execute("DROP LIVE VIEW lv");
        execute("DROP TABLE base");
    }

    // CREATE LIVE VIEW ... SEED races concurrent base ingestion: the writers and
    // the CREATE start together off the barrier, so the view comes into being while
    // the suffix is still being written.
    private void runCreateDuringIngestion(Rnd rnd, int numWriters, int rowCount) throws Exception {
        setCurrentMicros(MicrosTimestampDriver.floor(CLOCK_START));

        final int n = 1 + rnd.nextInt(8);
        final String viewSql = "SELECT " + projection(0, n) + " FROM base";
        final String createSql = "CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + viewSql;

        execute("DROP LIVE VIEW IF EXISTS lv");
        execute("DROP TABLE IF EXISTS base");
        execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");

        final long[] tsv = new long[rowCount];
        final int[] symIdx = new int[rowCount];
        final long[] iv = new long[rowCount];
        final double[] xv = new double[rowCount];
        generateDataset(rnd, rowCount, tsv, symIdx, iv, xv);

        // Pre-commit the earliest rows [0, preCount) single-threaded, BEFORE CREATE, so
        // the SEED floor sits at the global-min timestamp (tsv[0]). Every row the
        // writers ingest concurrently with CREATE is then above the floor, so even an O3
        // commit is never rejected as sub-floor (Finding 3) - the seed sweep and
        // forward refresh between them cover the full row set exactly once, so the view
        // still equals the recompute. The suffix [preCount, rowCount) races CREATE.
        final int preCount = 1 + rnd.nextInt(8);
        final TableToken baseToken = engine.verifyTableName("base");

        LOG.info().$("LV concurrency CREATE-during-ingestion: writers=").$(numWriters)
                .$(", rows=").$(rowCount).$(", n=").$(n).$(", preCount=").$(preCount)
                .$(", sql=").$(viewSql).$();

        try (WalWriter walWriter = engine.getWalWriter(baseToken)) {
            for (int k = 0; k < preCount; k++) {
                appendRow(walWriter, tsv[k], symIdx[k], iv[k], xv[k]);
            }
            walWriter.commit();
        }
        drainWalQueue();

        final ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
        LiveViewRefreshJob job = null;
        try {
            // numWriters writers + this (main) thread, released together, so CREATE and
            // the suffix ingestion start at the same instant.
            final CyclicBarrier barrier = new CyclicBarrier(numWriters + 1);
            final Thread[] writers = new Thread[numWriters];
            for (int w = 0; w < numWriters; w++) {
                final int batch = 5 + rnd.nextInt(20);
                writers[w] = newWriterThread(w, numWriters, preCount, rowCount, batch, tsv, symIdx, iv, xv, baseToken, barrier, errors);
            }
            for (Thread t : writers) {
                t.start();
            }
            barrier.await();
            execute(createSql); // races the concurrent suffix ingestion
            for (Thread t : writers) {
                t.join();
            }
            if (!errors.isEmpty()) {
                throw new RuntimeException("worker thread failed", errors.peek());
            }

            // Quiesce single-threaded: finish the seed sweep, then drain forward.
            job = new LiveViewRefreshJob(0, engine, 1);
            drainWalQueue();
            driveSeedToCompletion(job, "lv");
            driveRefreshToQuiescence(job);
        } finally {
            Misc.free(job);
        }

        TestUtils.assertSqlCursors(
                engine,
                sqlExecutionContext,
                "(" + viewSql + ") ORDER BY 1",
                "(lv) ORDER BY 1",
                LOG,
                true
        );
        assertNoRefreshFaults("lv");

        execute("DROP LIVE VIEW lv");
        execute("DROP TABLE base");
    }

    // Drives a live-view refresh whose commit mint is refused by an armed demote
    // witness, then asserts the view is not invalidated and recovers once the demote
    // clears. See testDemoteRefusedMintDoesNotInvalidateView for the full rationale.
    private void runDemoteRefusedMintDoesNotInvalidate() throws Exception {
        setCurrentMicros(MicrosTimestampDriver.floor(CLOCK_START));

        execute("DROP LIVE VIEW IF EXISTS lv");
        execute("DROP TABLE IF EXISTS base");
        execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
        // A coupled (non-IN-MEMORY) view: incrementalRefresh commits the LV WAL block
        // directly through fencedLiveViewCommit on the same tick, so a single drive
        // deterministically reaches the mint - no deferred FLUSH cadence to wait on.
        final String viewSql = "SELECT ts, sym, sum(i) OVER (PARTITION BY sym ORDER BY ts "
                + "ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) AS v FROM base";
        execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM NOW AS " + viewSql);

        final TableToken baseToken = engine.verifyTableName("base");
        final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
        Assert.assertNotNull(instance);

        // A healthy first cycle so the view is active before the demote window opens.
        try (WalWriter w = engine.getWalWriter(baseToken)) {
            appendRow(w, MicrosTimestampDriver.floor(DATA_START), 0, 1, 1.0);
            w.commit();
        }
        final LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1);
        try {
            drainWalQueue();
            driveRefreshToQuiescence(job);
            Assert.assertFalse("view must be valid before the demote", instance.getStateReader().isInvalid());

            // More base rows so the next refresh has a real LV WAL block to mint.
            try (WalWriter w = engine.getWalWriter(baseToken)) {
                appendRow(w, MicrosTimestampDriver.floor(DATA_START) + 1_000_000, 0, 2, 2.0);
                appendRow(w, MicrosTimestampDriver.floor(DATA_START) + 2_000_000, 1, 3, 3.0);
                w.commit();
            }
            drainWalQueue();

            // Arm the demote witness: throw the read-only authorization error at the mint
            // point, exactly where a role flip would make the fence's re-check refuse.
            final AtomicInteger refusals = new AtomicInteger(0);
            CairoEngine.setRoleSwitchMintObserver(() -> {
                refusals.incrementAndGet();
                throw CairoException.authorization().put(CairoException.READ_ONLY_ACCESS_MESSAGE);
            });
            try {
                // Every mint attempt while the witness is armed is refused. The refresh
                // must absorb each refusal as retry-later and leave the view valid.
                for (int i = 0; i < 8; i++) {
                    setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                    drainWalQueue();
                    drainJob(job);
                    drainWalQueue();
                    Assert.assertFalse(
                            "a demote-refused mint must not invalidate the view",
                            instance.getStateReader().isInvalid()
                    );
                }
                Assert.assertTrue("the fenced mint must have been refused at least once", refusals.get() > 0);
            } finally {
                CairoEngine.setRoleSwitchMintObserver(null);
            }

            // Unlike every other test here, this one *expects* faults - it throws the read-only
            // authorization error at the mint point on purpose. Pin them exactly: each refused mint
            // must be absorbed as one refresh fault and no more. The read-only gate is the branch of
            // handleRefreshFailure that deliberately never touches the flush-retry budget, so the
            // fault counter is the only place a refusal is observable at all.
            final long faultsUnderDemote = instance.getRefreshFaultCount();
            Assert.assertEquals(
                    "each refused mint must land as exactly one refresh fault",
                    refusals.get(),
                    faultsUnderDemote
            );

            // The demote cleared: the same view resumes forward and converges.
            driveRefreshToQuiescence(job);
            Assert.assertFalse("view must remain valid after recovery", instance.getStateReader().isInvalid());
            Assert.assertEquals(
                    "once the demote is lifted the view must refresh incrementally, without faulting",
                    faultsUnderDemote,
                    instance.getRefreshFaultCount()
            );
        } finally {
            Misc.free(job);
        }

        TestUtils.assertSqlCursors(
                engine,
                sqlExecutionContext,
                "(" + viewSql + ") ORDER BY 1, 2",
                "(lv) ORDER BY 1, 2",
                LOG,
                true
        );

        execute("DROP LIVE VIEW lv");
        execute("DROP TABLE base");
    }

    // DROP LIVE VIEW races a refresh driver that is still driving the SEED
    // sweep while writers ingest the suffix. The earliest rows are pre-committed so
    // the sweep has real history to chew through when the drop lands mid-sweep. The
    // contract is a clean teardown of the seed state (sweep cursor, rolling
    // sealed seed boundaries, in-mem tier): registry empty, base intact, no leak. A thread
    // that invalidates the base's views races the drop as well, and no invalidation writes
    // the state file of the view once the drop marked it dropped.
    private void runDropDuringSeed(
            Rnd rnd,
            int numWriters,
            int rowCount,
            InvalidationAfterDropCount invalidationsAfterDrop
    ) throws Exception {
        setCurrentMicros(MicrosTimestampDriver.floor(CLOCK_START));

        final int n = 1 + rnd.nextInt(8);
        final String viewSql = "SELECT " + projection(0, n) + " FROM base";
        final String createSql = "CREATE LIVE VIEW lv FLUSH EVERY 100ms IN MEMORY 60s START FROM BEGINNING AS " + viewSql;

        execute("DROP LIVE VIEW IF EXISTS lv");
        execute("DROP TABLE IF EXISTS base");
        execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");

        final long[] tsv = new long[rowCount];
        final int[] symIdx = new int[rowCount];
        final long[] iv = new long[rowCount];
        final double[] xv = new double[rowCount];
        generateDataset(rnd, rowCount, tsv, symIdx, iv, xv);

        // Pre-commit the earliest half so SEED captures a non-trivial history
        // (the sweep is still running when the DROP lands). The remaining suffix is
        // ingested concurrently with the drop.
        final int preCount = Math.max(1, rowCount / 2);
        final TableToken baseToken = engine.verifyTableName("base");
        try (WalWriter walWriter = engine.getWalWriter(baseToken)) {
            for (int k = 0; k < preCount; k++) {
                appendRow(walWriter, tsv[k], symIdx[k], iv[k], xv[k]);
            }
            walWriter.commit();
        }
        drainWalQueue();

        execute(createSql);
        invalidationsAfterDrop.of(engine.getLiveViewRegistry().getViewInstance("lv"));

        LOG.info().$("LV concurrency DROP-during-seed: writers=").$(numWriters)
                .$(", rows=").$(rowCount).$(", n=").$(n).$(", preCount=").$(preCount)
                .$(", sql=").$(viewSql).$();

        final ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
        final LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1);
        final AtomicBoolean refreshing = new AtomicBoolean(true);
        try {
            // numWriters writers + the refresh driver + the base invalidator + this (main)
            // thread, released together, so by the time the main thread fires the DROP the
            // writers are ingesting and the driver is driving the seed sweep.
            final CyclicBarrier barrier = new CyclicBarrier(numWriters + 3);
            final Thread[] writers = new Thread[numWriters];
            for (int w = 0; w < numWriters; w++) {
                final int batch = 5 + rnd.nextInt(20);
                writers[w] = newWriterThread(w, numWriters, preCount, rowCount, batch, tsv, symIdx, iv, xv, baseToken, barrier, errors);
            }
            final Thread invalidator = newBaseInvalidatorThread(rnd, engine.getLiveViewRegistry().getViewInstance("lv"), baseToken, barrier, errors);
            final Thread driver = new Thread(() -> {
                try {
                    barrier.await();
                    while (refreshing.get()) {
                        setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                        drainWalQueue();
                        drainJob(job); // drives both the seed sweep and forward refresh
                    }
                } catch (Throwable th) {
                    errors.add(th);
                } finally {
                    clearWorkerThreadLocals();
                }
            }, "lv-refresh-driver");

            for (Thread t : writers) {
                t.start();
            }
            driver.start();
            invalidator.start();
            barrier.await();
            execute("DROP LIVE VIEW lv"); // races the in-flight seed + ingestion

            for (Thread t : writers) {
                t.join();
            }
            invalidator.join();
            refreshing.set(false);
            driver.join();

            if (!errors.isEmpty()) {
                throw new RuntimeException("worker thread failed", errors.peek());
            }
        } finally {
            Misc.free(job);
        }

        // Clean teardown: the view is gone from the registry and the base table
        // survived intact. No leak - assertMemoryLeak wraps the whole run.
        Assert.assertFalse(engine.getLiveViewRegistry().hasView("lv"));
        Assert.assertEquals("an invalidation must not write over a drop", 0, invalidationsAfterDrop.getStateFileOpens());
        drainWalQueue();
        assertQuery("SELECT count(*) FROM base").noRandomAccess().expectSize().returns("count\n" + rowCount + "\n");

        execute("DROP TABLE base");
    }

    // DROP LIVE VIEW races a refresh-driver thread that keeps pumping the refresh job
    // while writers ingest. The refresh job swallows per-view failures
    // (handleRefreshFailure), so a torn-down view never throws into the driver - the
    // contract under test is a clean teardown, not a thrown error. A thread that
    // invalidates the base's views races the drop as well, and no invalidation writes
    // the state file of the view once the drop marked it dropped.
    private void runDropDuringRefresh(
            Rnd rnd,
            int numWriters,
            int rowCount,
            InvalidationAfterDropCount invalidationsAfterDrop
    ) throws Exception {
        setCurrentMicros(MicrosTimestampDriver.floor(CLOCK_START));

        final int n = 1 + rnd.nextInt(8);
        final String viewSql = "SELECT " + projection(0, n) + " FROM base";
        // IN MEMORY so the drop tears down the in-mem tier (slot buffers, double
        // buffer) under the race, not just the on-disk path.
        final String createSql = "CREATE LIVE VIEW lv FLUSH EVERY 100ms IN MEMORY 60s START FROM NOW AS " + viewSql;

        execute("DROP LIVE VIEW IF EXISTS lv");
        execute("DROP TABLE IF EXISTS base");
        execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");

        final long[] tsv = new long[rowCount];
        final int[] symIdx = new int[rowCount];
        final long[] iv = new long[rowCount];
        final double[] xv = new double[rowCount];
        generateDataset(rnd, rowCount, tsv, symIdx, iv, xv);

        execute(createSql);
        invalidationsAfterDrop.of(engine.getLiveViewRegistry().getViewInstance("lv"));

        LOG.info().$("LV concurrency DROP-during-refresh: writers=").$(numWriters)
                .$(", rows=").$(rowCount).$(", n=").$(n).$(", sql=").$(viewSql).$();

        final TableToken baseToken = engine.verifyTableName("base");
        final ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
        final LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1);
        final AtomicBoolean refreshing = new AtomicBoolean(true);
        try {
            // numWriters writers + the refresh driver + the base invalidator + this (main)
            // thread, released together, so by the time the main thread fires the DROP the
            // writers are ingesting and the driver is turning the refresh job - the drop
            // lands mid-flight.
            final CyclicBarrier barrier = new CyclicBarrier(numWriters + 3);
            final Thread[] writers = new Thread[numWriters];
            for (int w = 0; w < numWriters; w++) {
                final int batch = 5 + rnd.nextInt(20);
                writers[w] = newWriterThread(w, numWriters, 0, rowCount, batch, tsv, symIdx, iv, xv, baseToken, barrier, errors);
            }
            final Thread invalidator = newBaseInvalidatorThread(rnd, engine.getLiveViewRegistry().getViewInstance("lv"), baseToken, barrier, errors);
            final Thread driver = new Thread(() -> {
                try {
                    barrier.await();
                    while (refreshing.get()) {
                        setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                        drainWalQueue();
                        drainJob(job);
                    }
                } catch (Throwable th) {
                    errors.add(th);
                } finally {
                    clearWorkerThreadLocals();
                }
            }, "lv-refresh-driver");

            for (Thread t : writers) {
                t.start();
            }
            driver.start();
            invalidator.start();
            barrier.await();
            execute("DROP LIVE VIEW lv"); // races the in-flight refresh

            for (Thread t : writers) {
                t.join();
            }
            invalidator.join();
            refreshing.set(false);
            driver.join();

            if (!errors.isEmpty()) {
                throw new RuntimeException("worker thread failed", errors.peek());
            }
        } finally {
            Misc.free(job);
        }

        // Clean teardown: the view is gone from the registry and the base table
        // survived intact (the view drop leaves its row set untouched). No leak -
        // assertMemoryLeak wraps the whole run.
        Assert.assertFalse(engine.getLiveViewRegistry().hasView("lv"));
        Assert.assertEquals("an invalidation must not write over a drop", 0, invalidationsAfterDrop.getStateFileOpens());
        drainWalQueue();
        assertQuery("SELECT count(*) FROM base").noRandomAccess().expectSize().returns("count\n" + rowCount + "\n");

        execute("DROP TABLE base");
    }

    // Two live views with different shapes over the same base, maintained by a
    // single refresh driver while writers ingest concurrently. One base commit
    // fans out to both views; each carries its own per-view refresh latch, so the
    // driver advances them independently under the cross-writer O3 stream. After
    // quiescence both views equal their from-scratch recomputes.
    private void runMultiViewConcurrent(Rnd rnd, int numWriters, int rowCount) throws Exception {
        setCurrentMicros(MicrosTimestampDriver.floor(CLOCK_START));

        final int n = 1 + rnd.nextInt(8);
        final String view1Sql = "SELECT " + projection(0, n) + " FROM base"; // sum
        final String view2Sql = "SELECT " + projection(1, n) + " FROM base"; // row_number

        execute("DROP LIVE VIEW IF EXISTS lv1");
        execute("DROP LIVE VIEW IF EXISTS lv2");
        execute("DROP TABLE IF EXISTS base");
        execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");

        final long[] tsv = new long[rowCount];
        final int[] symIdx = new int[rowCount];
        final long[] iv = new long[rowCount];
        final double[] xv = new double[rowCount];
        generateDataset(rnd, rowCount, tsv, symIdx, iv, xv);

        execute("CREATE LIVE VIEW lv1 FLUSH EVERY 100ms IN MEMORY 60s START FROM NOW AS " + view1Sql);
        execute("CREATE LIVE VIEW lv2 FLUSH EVERY 100ms IN MEMORY 60s START FROM NOW AS " + view2Sql);

        LOG.info().$("LV concurrency multi-view: writers=").$(numWriters)
                .$(", rows=").$(rowCount).$(", n=").$(n).$();

        final TableToken baseToken = engine.verifyTableName("base");
        final ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
        final LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1);
        final AtomicBoolean ingesting = new AtomicBoolean(true);
        try {
            final CyclicBarrier barrier = new CyclicBarrier(numWriters + 1);
            final Thread[] writers = new Thread[numWriters];
            for (int w = 0; w < numWriters; w++) {
                final int batch = 5 + rnd.nextInt(20);
                writers[w] = newWriterThread(w, numWriters, 0, rowCount, batch, tsv, symIdx, iv, xv, baseToken, barrier, errors);
            }
            final Thread driver = new Thread(() -> {
                try {
                    barrier.await();
                    while (ingesting.get()) {
                        setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                        drainWalQueue();
                        drainJob(job);
                    }
                } catch (Throwable th) {
                    errors.add(th);
                } finally {
                    clearWorkerThreadLocals();
                }
            }, "lv-refresh-driver");

            for (Thread t : writers) {
                t.start();
            }
            driver.start();
            for (Thread t : writers) {
                t.join();
            }
            ingesting.set(false);
            driver.join();

            if (!errors.isEmpty()) {
                throw new RuntimeException("worker thread failed", errors.peek());
            }

            drainWalQueue();
            driveRefreshToQuiescence(job);
        } finally {
            Misc.free(job);
        }

        TestUtils.assertSqlCursors(engine, sqlExecutionContext, "(" + view1Sql + ") ORDER BY 1", "(lv1) ORDER BY 1", LOG, true);
        assertNoRefreshFaults("lv1");
        TestUtils.assertSqlCursors(engine, sqlExecutionContext, "(" + view2Sql + ") ORDER BY 1", "(lv2) ORDER BY 1", LOG, true);
        assertNoRefreshFaults("lv2");

        execute("DROP LIVE VIEW lv1");
        execute("DROP LIVE VIEW lv2");
        execute("DROP TABLE base");
    }

    // Reader threads churn cursors over an IN MEMORY view while the refresh driver
    // appends via the fast-path CAS and writers ingest - the reader-churn risk.
    // The readers detect torn reads / tier-slot corruption by crashing or
    // throwing; the quiesced final state still matches the recompute.
    // <p>
    // leadMode: the driver advances the clock only a fraction of FLUSH EVERY per
    // tick, so most refreshes publish an un-flushed lead (the tier leads disk) and
    // flushes land only every few ticks - the readers churn against a live lead
    // (Mode A) with flushes underneath, instead of a strict disk subset (Mode B).
    // Runs several LiveViewRefreshJob workers on their own threads (as production
    // does, one per pool worker) against sustained multi-writer O3 ingestion, plus
    // reader threads that assert a per-snapshot prefix invariant. The refresh
    // workers contend the shared registry, task queue and per-view refresh latch -
    // the refresh-vs-refresh path a single driver can never reach. Every thread starts
    // on one barrier, and the writers pace to the apply driver's ticks, so they cannot
    // finish before the workers and readers get going. The soak asserts its own evidence
    // - two workers or more did work, the readers read the view through the tier - and
    // then, once the workers have driven the refresh to quiescence together, that the view
    // equals the from-scratch recompute.
    // closingFault, when not null, raises the engine's closing flag inside a refresh worker's turn once the readers
    // have read through the tier and the apply driver reaches a tick the run draws: see
    // testMultiRefreshWorkerShutdownSoak.
    private void runMultiRefreshWorkerSoak(
            Rnd rnd,
            int numWriters,
            int numRefreshWorkers,
            int numReaders,
            int rowCount,
            @Nullable ClosingAtRefreshTimestampRead closingFault
    ) throws Exception {
        setCurrentMicros(MicrosTimestampDriver.floor(CLOCK_START));

        // A SYMBOL-free row_number() IN MEMORY view: the reads route through the
        // in-mem tier (Mode B) so the multi-worker refresh churns the tier under the
        // readers, and the readers can assert the gapless-rn prefix invariant.
        final String viewSql = "SELECT ts, i, count(*) OVER (PARTITION BY 0 ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base";
        final String createSql = "CREATE LIVE VIEW lv FLUSH EVERY 100ms IN MEMORY 60s START FROM NOW AS " + viewSql;

        execute("DROP LIVE VIEW IF EXISTS lv");
        execute("DROP TABLE IF EXISTS base");
        execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");

        final long[] tsv = new long[rowCount];
        final int[] symIdx = new int[rowCount];
        final long[] iv = new long[rowCount];
        final double[] xv = new double[rowCount];
        generateDataset(rnd, rowCount, tsv, symIdx, iv, xv);
        // From the second tick, and no later than one every writer reaches with commits still to come. The driver
        // holds that tick until the readers have routed through the tier, and arms the fault ahead of it, so every
        // commit the writers still have comes after the arm.
        final int closingTick = closingFault != null ? 2 + rnd.nextInt(isReducedWindowsLoad ? 1 : 4) : -1;

        execute(createSql);

        LOG.info().$("LV concurrency multi-refresh-worker soak: writers=").$(numWriters)
                .$(", refreshWorkers=").$(numRefreshWorkers).$(", readers=").$(numReaders)
                .$(", rows=").$(rowCount).$(", sql=").$(viewSql).$();

        final TableToken baseToken = engine.verifyTableName("base");
        final ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();

        // One LiveViewRefreshJob per worker, created with a worker count of one, so every
        // job's idle scan walks the whole registry - more contention on the latch than the
        // sharded scan of a ServerMain pool, whose shape testMultiRefreshWorkerParkedRepairSoak
        // runs.
        final ObjList<LiveViewRefreshJob> jobs = new ObjList<>();
        final ObjList<AtomicLong> workedTurns = new ObjList<>();
        for (int w = 0; w < numRefreshWorkers; w++) {
            jobs.add(new LiveViewRefreshJob(w, engine, 1));
            workedTurns.add(new AtomicLong());
        }
        final AtomicBoolean isRunning = new AtomicBoolean(true);
        final AtomicLong refreshTicks = new AtomicLong();
        final AtomicLong reads = new AtomicLong();
        final AtomicLong routedReads = new AtomicLong();
        // The turns the shutdown cancelled, and each job's refresh latch attempts when the flag rose.
        final AtomicLong cancelledTurns = new AtomicLong();
        final long[] latchAttemptsAtTheFlag = new long[numRefreshWorkers];
        if (closingFault != null) {
            for (int w = 0; w < numRefreshWorkers; w++) {
                hooks(jobs.getQuick(w)).setRefreshFaultObserver(t -> {
                    if (t instanceof CairoException ce && ce.isCancellation()) {
                        cancelledTurns.incrementAndGet();
                    }
                });
            }
            closingFault.of(baseToken.getDirName(), () -> {
                for (int w = 0; w < numRefreshWorkers; w++) {
                    latchAttemptsAtTheFlag[w] = hooks(jobs.getQuick(w)).getRefreshLatchAttempts();
                }
            });
        }
        try {
            final CyclicBarrier barrier = new CyclicBarrier(numWriters + 1 + numRefreshWorkers + numReaders);
            final ObjList<Thread> threads = new ObjList<>();
            for (int w = 0; w < numWriters; w++) {
                final int batch = 5 + rnd.nextInt(20);
                threads.add(newPacedWriterThread(
                        w, numWriters, 0, rowCount, batch, tsv, symIdx, iv, xv, baseToken, barrier, refreshTicks, errors
                ));
            }
            final int writerThreadCount = threads.size();

            // A single driver applies the base (and LV) WAL and advances the clock so
            // FLUSH EVERY ticks come due, once per tick of the paced writers. Keeping the
            // clock and drainWalQueue on one thread isolates the refresh-vs-refresh
            // contention (the actual subject) from driving the shared wal-apply job across
            // many threads. Each tick then waits, bounded, until a worker has finished a turn
            // that did work. A turn slower than the tick, as on a slow Windows runner, would
            // otherwise always find a newer commit when it ends, re-enqueue its own notification
            // and dequeue it again within the same run(), so one worker would take every turn of
            // the soak and the others would only ever lose the latch.
            threads.add(new Thread(() -> {
                try {
                    barrier.await(REFRESH_TICK_WAIT_NANOS, TimeUnit.NANOSECONDS);
                    while (isRunning.get() && errors.isEmpty()) {
                        final long workedTurnsBefore = sumWorkedTurns(workedTurns);
                        Os.sleep(1);
                        setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                        drainWalQueue();
                        if (closingFault != null && refreshTicks.get() + 1 == closingTick) {
                            // A worked turn can be one that drained nothing - the restore attempt, or a
                            // notification whose turn lost the latch - so by this tick no turn may have
                            // published the tier yet. The paced writers wait for this tick, so no commit
                            // lands while the driver holds it, and the clock keeps moving, so a turn the
                            // apply lag or the retry back-off deferred still runs. Past the bound the
                            // fault arms anyway, and the routing assert below reports the run.
                            final long holdDeadlineNanos = System.nanoTime() + ROUTED_READ_WAIT_NANOS;
                            while (routedReads.get() == 0
                                    && errors.isEmpty()
                                    && System.nanoTime() < holdDeadlineNanos) {
                                Os.sleep(1);
                                setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                                drainWalQueue();
                            }
                            closingFault.arm();
                        }
                        refreshTicks.incrementAndGet();
                        final long turnDeadlineNanos = System.nanoTime() + TURN_WAIT_NANOS;
                        // A closing engine starts no turn, so there is none to wait for.
                        while (sumWorkedTurns(workedTurns) == workedTurnsBefore
                                && !engine.isClosing()
                                && isRunning.get()
                                && errors.isEmpty()
                                && System.nanoTime() < turnDeadlineNanos) {
                            Os.sleep(1);
                            drainWalQueue();
                        }
                    }
                } catch (Throwable th) {
                    errors.add(th);
                    barrier.reset();
                } finally {
                    clearWorkerThreadLocals();
                }
            }, "lv-apply-driver"));

            // The refresh workers: each pumps its OWN job; all contend the same
            // registry, task queue and per-view latch.
            for (int w = 0; w < numRefreshWorkers; w++) {
                threads.add(newRefreshWorkerThread(w, jobs.getQuick(w), barrier, isRunning, workedTurns.getQuick(w), errors));
            }

            // Readers assert the prefix invariant on every snapshot (ts ascending, rn
            // gapless 1..N), so a torn slot or a seam dup/gap from two workers racing
            // the publish surfaces as a value mismatch, not merely a crash.
            for (int r = 0; r < numReaders; r++) {
                threads.add(new Thread(() -> {
                    try {
                        barrier.await(REFRESH_TICK_WAIT_NANOS, TimeUnit.NANOSECONDS);
                        while (isRunning.get() && errors.isEmpty()) {
                            if (readRowNumberViewOnce()) {
                                routedReads.incrementAndGet();
                            }
                            reads.incrementAndGet();
                        }
                    } catch (Throwable th) {
                        errors.add(th);
                        barrier.reset();
                    } finally {
                        clearWorkerThreadLocals();
                    }
                }, "lv-reader-" + r));
            }

            for (int i = 0, n = threads.size(); i < n; i++) {
                threads.getQuick(i).start();
            }
            for (int i = 0; i < writerThreadCount; i++) {
                threads.getQuick(i).join();
            }
            if (closingFault != null) {
                // The turn in flight at the arm can be past its last read of the base, and the writers can
                // make their last commits while it finishes: a worker that loses the latch to it still
                // reports work, so the driver's ticks go on. The workers and the driver keep running until
                // a turn reads a commit made after the arm, and the flag rises in it.
                final long closingDeadlineNanos = System.nanoTime() + REFRESH_TICK_WAIT_NANOS;
                while (!engine.isClosing() && errors.isEmpty() && System.nanoTime() < closingDeadlineNanos) {
                    Os.sleep(1);
                }
            }
            isRunning.set(false);
            for (int i = writerThreadCount, n = threads.size(); i < n; i++) {
                threads.getQuick(i).join();
            }

            if (!errors.isEmpty()) {
                throw new RuntimeException("worker thread failed", errors.peek());
            }

            // The soak's own evidence, from the concurrent phase alone: without it a run in
            // which one worker took every turn, or no reader opened the view, passes having
            // raced nothing.
            int workersThatWorked = 0;
            final StringSink turns = new StringSink();
            for (int w = 0; w < numRefreshWorkers; w++) {
                final long workerTurns = workedTurns.getQuick(w).get();
                if (workerTurns > 0) {
                    workersThatWorked++;
                }
                turns.put(w == 0 ? "" : ",").put(workerTurns);
            }
            LOG.info().$("LV concurrency multi-refresh-worker soak done: refreshTicks=").$(refreshTicks.get())
                    .$(", workedTurns=[").$(turns).$("], reads=").$(reads.get())
                    .$(", routedReads=").$(routedReads.get()).$();
            Assert.assertTrue("at least two refresh workers must have done work mid-soak", workersThatWorked >= 2);
            Assert.assertTrue("the readers must have read the view mid-soak", reads.get() > 0);
            Assert.assertTrue("the readers must have routed through the tier mid-soak", routedReads.get() > 0);

            if (closingFault == null) {
                // Quiesce through every worker, then assert the oracle below.
                drainWalQueue();
                driveRefreshToQuiescence(jobs);
            } else {
                Assert.assertTrue("the shutdown must have risen inside a refresh worker's turn", engine.isClosing());
                LOG.info().$("LV concurrency multi-refresh-worker shutdown: closingTick=").$(closingTick)
                        .$(", cancelledTurns=").$(cancelledTurns.get()).$();
                Assert.assertTrue("the shutdown must have cancelled the turn it rose in", cancelledTurns.get() > 0);
                // Past the flag, a worker reaches the refresh latch at most once more: with a call that read the flag
                // down ahead of the latch before it rose, which the read under the latch refuses.
                for (int w = 0; w < numRefreshWorkers; w++) {
                    Assert.assertTrue(
                            "refresh worker " + w + " kept starting turns on a closing engine",
                            hooks(jobs.getQuick(w)).getRefreshLatchAttempts() <= latchAttemptsAtTheFlag[w] + 1
                    );
                }
            }
        } finally {
            Misc.freeObjList(jobs);
        }
        if (closingFault != null) {
            // What a process stop leaves: the flag goes down with the process, and the views come back from what
            // is durable, never from what a cancelled turn left in RAM.
            engine.setClosing(false);
            restartLiveViewsAndRecover();
        }

        TestUtils.assertSqlCursors(
                engine,
                sqlExecutionContext,
                "(" + viewSql + ") ORDER BY 1",
                "(lv) ORDER BY 1",
                LOG,
                true
        );
        assertNoRefreshFaults("lv");

        execute("DROP LIVE VIEW lv");
        execute("DROP TABLE base");
    }

    // The parked-repair soak (see testMultiRefreshWorkerParkedRepairSoak). Several refresh
    // workers, sharded by workerCount as ServerMain shards them, run on their own threads over
    // an anchored PARTITION BY sym view whose key the base indexes, under the repair knobs
    // drawn for the run with a one-row replay budget, segment yield, the per-segment loop and
    // keyed replay on, so a correction to a closed anchor segment parks its repair after every
    // row. Paced writers commit one batch per apply-driver tick, and the round-robin slices
    // make the slower writer's batches late, reaching back over the day jumps. Readers check
    // every row they see against the dataset: the row exists, its key and value are the base
    // row's, and its count stays within the count the whole dataset gives it. Every thread
    // starts on one barrier.
    // <p>
    // Then the soak reads its own evidence from the concurrent phase alone - segment replays
    // parked, parked repairs resumed, workers that did work, rows the readers checked - before
    // the workers drive the view to quiescence together, each resuming the repairs it parked,
    // and the view must equal the recompute. Without that evidence a run whose workers never
    // parked or never contended passes having tested nothing.
    private void runMultiRefreshWorkerRepairSoak(Rnd rnd, int numWriters, int numRefreshWorkers, int numReaders, int rowCount) throws Exception {
        setCurrentMicros(MicrosTimestampDriver.floor(CLOCK_START));
        final LiveViewFuzzKnobs knobs = LiveViewFuzzKnobs.randomize(rnd);
        knobs.replayMaxRows = 1;
        knobs.isSegmentYield = true;
        knobs.isPerSegment = true;
        knobs.isKeyedReplay = true;
        knobs.apply(AbstractLiveViewTest::setProperty);
        final StringSink knobLog = new StringSink();
        knobs.toSink(knobLog);
        final boolean isInMemory = rnd.nextBoolean();

        final String viewSql = """
                SELECT ts, sym, i, sum(i) OVER w AS s, count() OVER w AS c FROM base
                WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')""";
        // ANCHOR DAILY '00:00' resets at every UTC midnight, and the timestamps only move
        // forward, so a reset per anchor value is a partition per day.
        final String oracleSql = """
                SELECT ts, sym, i,
                    sum(i) OVER (PARTITION BY sym, timestamp_floor('1d', ts) ORDER BY ts) AS s,
                    count() OVER (PARTITION BY sym, timestamp_floor('1d', ts) ORDER BY ts) AS c
                FROM base""";

        execute("DROP LIVE VIEW IF EXISTS lv");
        execute("DROP TABLE IF EXISTS base");
        execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL INDEX, i LONG, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");

        final long[] tsv = new long[rowCount];
        final int[] symIdx = new int[rowCount];
        final long[] iv = new long[rowCount];
        final double[] xv = new double[rowCount];
        generateDataset(rnd, rowCount, tsv, symIdx, iv, xv);
        final long[] dayCounts = dailyKeyCounts(tsv, symIdx, SYMBOLS.length);

        execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms " + (isInMemory ? "IN MEMORY 60s " : "") + "START FROM NOW AS " + viewSql);

        LOG.info().$("LV concurrency parked-repair soak: writers=").$(numWriters)
                .$(", refreshWorkers=").$(numRefreshWorkers).$(", readers=").$(numReaders)
                .$(", rows=").$(rowCount).$(", inMem=").$(isInMemory)
                .$(", knobs=[").$(knobLog).$("]").$();

        final TableToken baseToken = engine.verifyTableName("base");
        final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
        Assert.assertNotNull(instance);
        final ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
        final ObjList<LiveViewRefreshJob> jobs = new ObjList<>();
        final ObjList<AtomicLong> workedTurns = new ObjList<>();
        for (int w = 0; w < numRefreshWorkers; w++) {
            jobs.add(new LiveViewRefreshJob(w, numRefreshWorkers, engine, 1));
            workedTurns.add(new AtomicLong());
        }
        final AtomicBoolean isRunning = new AtomicBoolean(true);
        final AtomicLong refreshTicks = new AtomicLong();
        final AtomicLong checkedRows = new AtomicLong();
        try {
            final CyclicBarrier barrier = new CyclicBarrier(numWriters + 1 + numRefreshWorkers + numReaders);
            final ObjList<Thread> threads = new ObjList<>();
            for (int w = 0; w < numWriters; w++) {
                // Small batches: a paced writer commits one per tick, so the batch size is how
                // many commits, and so how many repairs, the run gets.
                final int batch = 2 + rnd.nextInt(7);
                threads.add(newPacedWriterThread(
                        w, numWriters, 0, rowCount, batch, tsv, symIdx, iv, xv, baseToken, barrier, refreshTicks, errors
                ));
            }
            final int writerThreadCount = threads.size();
            // Applies the base WAL and moves the clock past FLUSH EVERY once per tick, the tick
            // the writers pace off. The sleep leaves the workers a turn or several on every
            // commit, so repairs park and resume between commits rather than after the last.
            threads.add(new Thread(() -> {
                try {
                    barrier.await(REFRESH_TICK_WAIT_NANOS, TimeUnit.NANOSECONDS);
                    while (isRunning.get() && errors.isEmpty()) {
                        Os.sleep(1);
                        setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                        drainWalQueue();
                        refreshTicks.incrementAndGet();
                    }
                } catch (Throwable th) {
                    errors.add(th);
                    barrier.reset();
                } finally {
                    clearWorkerThreadLocals();
                }
            }, "lv-apply-driver"));
            for (int w = 0; w < numRefreshWorkers; w++) {
                threads.add(newRefreshWorkerThread(w, jobs.getQuick(w), barrier, isRunning, workedTurns.getQuick(w), errors));
            }
            for (int r = 0; r < numReaders; r++) {
                threads.add(new Thread(() -> {
                    try {
                        barrier.await(REFRESH_TICK_WAIT_NANOS, TimeUnit.NANOSECONDS);
                        while (isRunning.get() && errors.isEmpty()) {
                            checkedRows.addAndGet(readAnchoredViewOnce(tsv, symIdx, null, iv, dayCounts, -1, 0, null, null));
                        }
                    } catch (Throwable th) {
                        errors.add(th);
                        barrier.reset();
                    } finally {
                        clearWorkerThreadLocals();
                    }
                }, "lv-reader-" + r));
            }

            for (int i = 0, n = threads.size(); i < n; i++) {
                threads.getQuick(i).start();
            }
            for (int i = 0; i < writerThreadCount; i++) {
                threads.getQuick(i).join();
            }
            isRunning.set(false);
            for (int i = writerThreadCount, n = threads.size(); i < n; i++) {
                threads.getQuick(i).join();
            }
            if (!errors.isEmpty()) {
                throw new RuntimeException("worker thread failed", errors.peek());
            }

            // The concurrent phase's evidence, read before the quiescence below adds to it.
            // Each job's stats are written by its own thread only, which has joined.
            long segmentYields = 0;
            int workersThatWorked = 0;
            final StringSink turns = new StringSink();
            for (int w = 0; w < numRefreshWorkers; w++) {
                segmentYields += jobs.getQuick(w).getStatsForTest().get(LiveViewRefreshStats.SEGMENT_YIELD_COUNT);
                final long workerTurns = workedTurns.getQuick(w).get();
                if (workerTurns > 0) {
                    workersThatWorked++;
                }
                turns.put(w == 0 ? "" : ",").put(workerTurns);
            }
            final long repairResumes = instance.getCheckpointRepairResumes();
            LOG.info().$("LV concurrency parked-repair soak done: refreshTicks=").$(refreshTicks.get())
                    .$(", segmentYields=").$(segmentYields).$(", repairResumes=").$(repairResumes)
                    .$(", workedTurns=[").$(turns).$("], checkedRows=").$(checkedRows.get()).$();
            Assert.assertTrue("segment replays must have parked on the turn budget mid-soak", segmentYields > 0);
            Assert.assertTrue("parked repairs must have resumed mid-soak", repairResumes > 0);
            Assert.assertTrue("at least two refresh workers must have done work mid-soak", workersThatWorked >= 2);
            Assert.assertTrue("the readers must have checked rows mid-soak", checkedRows.get() > 0);

            drainWalQueue();
            driveRefreshToQuiescence(jobs);

            // The hand-off on its own, which the soak reaches only by chance: a repair parked by
            // a worker whose shard does not hold the view. The view's own worker meets it on its
            // idle scan and must back off, and nothing but the parker's own list brings the
            // parker back to it once no commit notifies anyone.
            final int shardOwner = Math.floorMod(instance.getLiveViewToken().getTableId(), numRefreshWorkers);
            final LiveViewRefreshJob parker = jobs.getQuick((shardOwner + 1) % numRefreshWorkers);
            commitLateRowsIntoAClosedDay(tsv, symIdx);
            drainWalQueue();
            for (int i = 0; i < REFRESH_QUIESCENCE_PASSES && instance.getSuspendedRepair() == null; i++) {
                parker.run();
            }
            final LiveViewCheckpointRepairSession parked = instance.getSuspendedRepair();
            Assert.assertNotNull("the late rows must park a repair on the worker that dequeued them", parked);
            Assert.assertSame(parker, parked.getOwner());
            final long resumesBeforeShardOwner = instance.getCheckpointRepairResumes();
            advanceClockToNextRefreshPass();
            drainJob(jobs.getQuick(shardOwner));
            Assert.assertSame("the view's own worker must leave the parked session where it found it", parked, instance.getSuspendedRepair());
            Assert.assertSame("the view's own worker must not take the repair over", parker, parked.getOwner());
            Assert.assertEquals(
                    "the view's own worker must not continue another worker's replay",
                    resumesBeforeShardOwner,
                    instance.getCheckpointRepairResumes()
            );
            driveRefreshToQuiescence(jobs);
            Assert.assertNull("the parker must have finished its repair", instance.getSuspendedRepair());
        } finally {
            Misc.freeObjList(jobs);
        }

        final String oracleRead = "(" + oracleSql + ") ORDER BY 1, 2";
        TestUtils.assertSqlCursors(engine, sqlExecutionContext, oracleRead, "(lv) ORDER BY 1, 2", LOG, true);
        assertNoRefreshFaults("lv");

        // A restart over what the workers left. The restore must come back on the timeline
        // their seals and parked repairs published, and forward rows - in order, and one late
        // into a closed day - must fold onto the restored accumulators exactly as they would
        // onto the live ones: a root frozen from the wrong runtime shows only from here on.
        engine.getLiveViewRegistry().clear();
        engine.buildViewGraphs();
        // 2us above its row, so it misses every row commitLateRowsIntoAClosedDay added.
        int lateRow = rowCount / 2;
        while (tsv[lateRow + 1] - tsv[lateRow] < 3) {
            lateRow++;
        }
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            drainJob(job);
            assertRestoredFromTimeline("lv");
            driveRefreshToQuiescence(job);
            TestUtils.assertSqlCursors(engine, sqlExecutionContext, oracleRead, "(lv) ORDER BY 1, 2", LOG, true);
            final long nextTs = tsv[rowCount - 1] + 1_000_000;
            execute("INSERT INTO base VALUES "
                    + "(" + nextTs + "::timestamp, 'AA', 1, 1.0), "
                    + "(" + (nextTs + 1) + "::timestamp, 'BB', 2, 2.0), "
                    + "(" + (tsv[lateRow] + 2) + "::timestamp, '" + SYMBOLS[Math.max(0, symIdx[lateRow])] + "', 3, 3.0)");
            drainWalQueue();
            driveRefreshToQuiescence(job);
        }
        TestUtils.assertSqlCursors(engine, sqlExecutionContext, oracleRead, "(lv) ORDER BY 1, 2", LOG, true);
        assertNoRefreshFaults("lv");

        execute("DROP LIVE VIEW lv");
        execute("DROP TABLE base");
    }

    // Reader threads run a FILTERED read over an IN MEMORY view - the shape that routes
    // through LiveViewPageFrameCursor and hands the pinned slot's frame to the parallel
    // filter - while the refresh driver swaps tier slots and writers ingest.
    // <p>
    // Three things have to be arranged or the race does not happen at all, and none of them
    // announces itself: with any one missing the run still passes, having tested nothing.
    // <ul>
    //   <li><b>The writers pace themselves to the refresh driver</b>, one batch per tick.
    //   Left to run flat out they finish INSIDE the driver's first tick - at any row count,
    //   since the tick drains what they wrote - so the driver ticks exactly once, publishes
    //   nothing while the readers are alive, and the tier is still null when they all
    //   stop.</li>
    //   <li><b>The tier is pre-warmed</b>, so it is allocated, populated and stamped before
    //   the first reader opens. It only comes into being on the first publish, which is a
    //   tick the readers would otherwise spend reading a view that has no tier to route
    //   to.</li>
    //   <li><b>The growth budget is 0</b>, forcing normal publication onto the swap path.
    //   O3 restaging can still update the current slot in place. The driver pins a real
    //   startup cursor until it observes the first swap, preventing two swaps within
    //   one job.run() from hiding all progress from the sampler.</li>
    // </ul>
    // The readers assert the same per-snapshot invariant the other row_number() soaks do -
    // ts ascending, rn a gapless 1..N - which holds for the filtered output too because the
    // predicate keeps every row; what this adds is that the rows come back through filter
    // workers reading the slot's frame. The counters the run asserts on at the end are not
    // decoration: without them a soak that has quietly stopped routing, stopped swapping,
    // or stopped racing still passes, which is exactly the state the first draft was in.
    private void runParallelFilterTierSwapSoak(Rnd rnd, int numWriters, int numReaders, int rowCount) throws Exception {
        setCurrentMicros(MicrosTimestampDriver.floor(CLOCK_START));
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_IN_MEMORY_BUFFER_GROWTH_BYTES, 0);

        final String viewSql = "SELECT ts, i, count(*) OVER (PARTITION BY 0 ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base";
        final String createSql = "CREATE LIVE VIEW lv FLUSH EVERY 100ms IN MEMORY 60s START FROM NOW AS " + viewSql;

        execute("DROP LIVE VIEW IF EXISTS lv");
        execute("DROP TABLE IF EXISTS base");
        execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");

        final long[] tsv = new long[rowCount];
        final int[] symIdx = new int[rowCount];
        final long[] iv = new long[rowCount];
        final double[] xv = new double[rowCount];
        generateDataset(rnd, rowCount, tsv, symIdx, iv, xv);

        execute(createSql);

        LOG.info().$("LV concurrency parallel-filter tier-swap soak: writers=").$(numWriters)
                .$(", readers=").$(numReaders).$(", filterWorkers=").$(FILTER_WORKER_COUNT)
                .$(", rows=").$(rowCount).$(", sql=").$(viewSql).$();

        final TableToken baseToken = engine.verifyTableName("base");
        final ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
        final LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1);
        final AtomicBoolean running = new AtomicBoolean(true);
        // Refresh ticks completed by the driver. The writers pace off it, so it doubles as
        // the clock the whole soak runs on.
        final AtomicLong refreshTicks = new AtomicLong();
        // Reads that found the tier's frame at the instant they looked, and swaps the
        // driver caught between two of its own ticks. Both are the run's own evidence that
        // it raced what it says it raced.
        final AtomicLong routedReads = new AtomicLong();
        final AtomicLong swapsObserved = new AtomicLong();
        // Query jobs only: the writer jobs would put a second ApplyWal2TableJob against the
        // refresh driver's own drainWalQueue, and the filter's reduce queue is all this needs.
        final WorkerPool filterPool = new WorkerPool(() -> FILTER_WORKER_COUNT);
        WorkerPoolUtils.setupQueryJobs(filterPool, engine);
        filterPool.start(LOG);
        try {
            // Pre-warm, single-threaded: commit the leading slice and refresh it, so the
            // tier is live and stamped before any reader opens.
            final int preCount = Math.max(1, rowCount / 4);
            try (WalWriter walWriter = engine.getWalWriter(baseToken)) {
                for (int k = 0; k < preCount; k++) {
                    appendRow(walWriter, tsv[k], symIdx[k], iv[k], xv[k]);
                }
                walWriter.commit();
            }
            drainWalQueue();
            setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
            drainJob(job);
            drainWalQueue();

            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);
            final LiveViewInMemoryTier tier = instance.getInMemoryTier();
            Assert.assertNotNull("the pre-warm refresh must publish a tier for the readers to route to", tier);
            Assert.assertTrue("the pre-warmed tier must hold rows", tier.publishedRowCount() > 0);

            final CyclicBarrier barrier = new CyclicBarrier(numWriters + 1);
            final Thread[] writers = new Thread[numWriters];
            for (int w = 0; w < numWriters; w++) {
                // Small batches on purpose, and the one knob here that is not shared with
                // the other soaks: a paced writer commits once per batch and then waits out
                // a refresh tick, so the batch size IS how many publishes the run gets to
                // race. The other soaks' 5..24 leaves a handful.
                final int batch = 4 + rnd.nextInt(4);
                writers[w] = newPacedWriterThread(
                        w, numWriters, preCount, rowCount, batch, tsv, symIdx, iv, xv, baseToken, barrier, refreshTicks, errors
                );
            }
            // The clock step is a fraction of FLUSH EVERY, so a flush comes due only every
            // few commits and the refreshes in between leave an un-flushed lead resident -
            // which is what makes the frames the filter workers read carry slot rows disk
            // does not have.
            final Thread driver = newTierSwapRefreshThread(
                    job, tier, baseToken, barrier, running, refreshTicks, swapsObserved, new AtomicLong(), errors, CLOCK_ADVANCE_MICROS / 6, null
            );

            final Thread[] readers = new Thread[numReaders];
            for (int r = 0; r < numReaders; r++) {
                readers[r] = new Thread(() -> {
                    try {
                        while (running.get()) {
                            if (readFilteredRowNumberViewOnce()) {
                                routedReads.incrementAndGet();
                            }
                        }
                    } catch (Throwable th) {
                        errors.add(th);
                    } finally {
                        clearWorkerThreadLocals();
                    }
                }, "lv-filter-reader-" + r);
            }

            for (Thread t : writers) {
                t.start();
            }
            driver.start();
            for (Thread t : readers) {
                t.start();
            }
            for (Thread t : writers) {
                t.join();
            }
            running.set(false);
            driver.join();
            for (Thread t : readers) {
                t.join();
            }

            if (!errors.isEmpty()) {
                throw new RuntimeException("worker thread failed", errors.peek());
            }

            drainWalQueue();
            driveRefreshToQuiescence(job);

            LOG.info().$("LV concurrency parallel-filter tier-swap soak done: refreshTicks=").$(refreshTicks.get())
                    .$(", routedReads=").$(routedReads.get()).$(", swapsObserved=").$(swapsObserved.get()).$();
            // The soak's own evidence. A green run that raced nothing looks identical
            // without these: reads that never routed read disk frames, and a tier that
            // never swapped hands the workers a slot the writer was never trying to
            // reclaim.
            Assert.assertTrue(
                    "the readers must have routed through the tier's page frame mid-soak, not just after it",
                    routedReads.get() > 0
            );
            Assert.assertTrue(
                    "the refresh worker must have swapped tier slots under the readers",
                    swapsObserved.get() > 0
            );
        } finally {
            // Before the leak check, and before the assertions below reach for the tier: a
            // live filter worker still holds frames over it.
            filterPool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            Misc.free(job);
        }

        TestUtils.assertSqlCursors(
                engine,
                sqlExecutionContext,
                "(" + viewSql + ") ORDER BY 1",
                "(lv) ORDER BY 1",
                LOG,
                true
        );
        assertNoRefreshFaults("lv");

        // The plan is the other half of the guard: routedReads above proves the reads
        // reached the tier's frame, this proves the filter over it ran in PARALLEL. Neither
        // implies the other - a fork back to the interpreted cursor would still route, and
        // leave no worker to race.
        assertQuery(FILTERED_VIEW_SQL)
                .noLeakCheck()
                .withBatchPlanContaining("Table Scan", "in memory: true", "filter: rn > 0")
                .assertsPlanContaining("Async", "Filter", "LiveView", "inMemory: true");

        execute("DROP LIVE VIEW lv");
        execute("DROP TABLE base");
    }

    // Reader threads churn cursors over an IN MEMORY view while the refresh driver publishes
    // tier slots and paced writers ingest - the read/publish hand-off. Hardened the same way
    // runParallelFilterTierSwapSoak was, and for the same reason: left unpaced the writers
    // finish inside the driver's first tick at any row count, the driver publishes nothing
    // while the readers are alive, and the run races nothing while passing. So the writers
    // pace to the driver (one batch per tick), the tier is pre-warmed before any reader opens,
    // and the run asserts its own counters - publishes the driver caught under the readers, and
    // (for a tier-routing shape) reads that actually reached the tier mid-soak.
    private void runReaderChurnSoak(Rnd rnd, int numWriters, int numReaders, int rowCount, boolean modeB, boolean leadMode) throws Exception {
        setCurrentMicros(MicrosTimestampDriver.floor(CLOCK_START));
        // Growth budget 0 forces normal publication onto the swap path, but O3 restaging
        // can still rewrite the current slot. The driver's startup cursor makes the first
        // swap observable; subsequent passes count both swaps and in-place publications.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_IN_MEMORY_BUFFER_GROWTH_BYTES, 0);

        final int n = 1 + rnd.nextInt(8);
        // modeB: a SYMBOL-free row_number() view, so the read path routes through
        // the in-mem tier (Mode B seam routing) and the readers can assert the
        // gapless-rn invariant per snapshot. Otherwise: a sum() view with a SYMBOL
        // passthrough, whose reads route through the tier as well and resolve their
        // labels through its symbol table; the readers check every row's label and value
        // against the dataset (see readViewOnce) while the driver swaps under them.
        final String viewSql = modeB
                ? "SELECT ts, i, count(*) OVER (PARTITION BY 0 ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base"
                : "SELECT " + projection(0, n) + " FROM base";
        final String createSql = "CREATE LIVE VIEW lv FLUSH EVERY 100ms IN MEMORY 60s START FROM NOW AS " + viewSql;

        execute("DROP LIVE VIEW IF EXISTS lv");
        execute("DROP TABLE IF EXISTS base");
        execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");

        final long[] tsv = new long[rowCount];
        final int[] symIdx = new int[rowCount];
        final long[] iv = new long[rowCount];
        final double[] xv = new double[rowCount];
        generateDataset(rnd, rowCount, tsv, symIdx, iv, xv);

        execute(createSql);

        LOG.info().$("LV concurrency reader-churn soak: writers=").$(numWriters)
                .$(", readers=").$(numReaders).$(", rows=").$(rowCount).$(", n=").$(n)
                .$(", modeB=").$(modeB).$(", leadMode=").$(leadMode).$(", sql=").$(viewSql).$();

        final TableToken baseToken = engine.verifyTableName("base");
        final ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
        final LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1);
        final AtomicBoolean running = new AtomicBoolean(true);
        // Refresh ticks completed by the driver; the writers pace off it. And the run's own
        // evidence: reads that found the tier at the instant they looked, and publishes (swaps
        // and in-place) the driver caught between two of its own passes.
        final AtomicLong refreshTicks = new AtomicLong();
        final AtomicLong routedReads = new AtomicLong();
        final AtomicLong swapsObserved = new AtomicLong();
        final AtomicLong inPlacePublishesObserved = new AtomicLong();
        // In lead mode advance the clock by a fraction of FLUSH EVERY per commit so a flush comes
        // due only every few commits; the refreshes in between publish the un-flushed lead (Mode
        // A). Otherwise advance past FLUSH EVERY per commit so every refresh also flushes and
        // the tier stays a disk subset the read seams over (Mode B).
        final long clockStepMicros = leadMode ? CLOCK_ADVANCE_MICROS / 6 : CLOCK_ADVANCE_MICROS;
        try {
            // Pre-warm, single-threaded: commit the leading slice and refresh it, so the tier is
            // live and stamped before any reader opens. It only comes into being on the first
            // publish, which is a tick the readers would otherwise spend reading a view with no
            // tier to route to.
            final int preCount = Math.max(1, rowCount / 4);
            try (WalWriter walWriter = engine.getWalWriter(baseToken)) {
                for (int k = 0; k < preCount; k++) {
                    appendRow(walWriter, tsv[k], symIdx[k], iv[k], xv[k]);
                }
                walWriter.commit();
            }
            drainWalQueue();
            setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
            drainJob(job);
            drainWalQueue();

            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);
            final LiveViewInMemoryTier tier = instance.getInMemoryTier();
            Assert.assertNotNull("the pre-warm refresh must publish a tier for the readers to route to", tier);
            Assert.assertTrue("the pre-warmed tier must hold rows", tier.publishedRowCount() > 0);

            // numWriters paced writers + the refresh driver, released together. Readers spin
            // independently (no synchronized start needed) until running clears.
            final CyclicBarrier barrier = new CyclicBarrier(numWriters + 1);
            final Thread[] writers = new Thread[numWriters];
            for (int w = 0; w < numWriters; w++) {
                // Small batches, and the pacing means the batch size IS how many publishes the
                // run gets to race (one commit per tick); see runParallelFilterTierSwapSoak.
                final int batch = 4 + rnd.nextInt(4);
                writers[w] = newPacedWriterThread(
                        w, numWriters, preCount, rowCount, batch, tsv, symIdx, iv, xv, baseToken, barrier, refreshTicks, errors
                );
            }
            final Thread driver = newTierSwapRefreshThread(
                    job, tier, baseToken, barrier, running, refreshTicks, swapsObserved, inPlacePublishesObserved, errors, clockStepMicros, null
            );

            final Thread[] readers = new Thread[numReaders];
            for (int r = 0; r < numReaders; r++) {
                readers[r] = new Thread(() -> {
                    try {
                        while (running.get()) {
                            if (modeB ? readRowNumberViewOnce() : readViewOnce(tsv, symIdx, iv)) {
                                routedReads.incrementAndGet();
                            }
                        }
                    } catch (Throwable th) {
                        errors.add(th);
                    } finally {
                        clearWorkerThreadLocals();
                    }
                }, "lv-reader-" + r);
            }

            for (Thread t : writers) {
                t.start();
            }
            driver.start();
            for (Thread t : readers) {
                t.start();
            }
            for (Thread t : writers) {
                t.join();
            }
            running.set(false);
            driver.join();
            for (Thread t : readers) {
                t.join();
            }

            if (!errors.isEmpty()) {
                throw new RuntimeException("worker thread failed", errors.peek());
            }

            // Quiesce single-threaded, then assert the differential oracle below.
            drainWalQueue();
            driveRefreshToQuiescence(job);

            LOG.info().$("LV concurrency reader-churn soak done: modeB=").$(modeB).$(", leadMode=").$(leadMode)
                    .$(", refreshTicks=").$(refreshTicks.get()).$(", routedReads=").$(routedReads.get())
                    .$(", swapsObserved=").$(swapsObserved.get())
                    .$(", inPlacePublishesObserved=").$(inPlacePublishesObserved.get()).$();
            // The soak's own evidence. A green run that raced nothing looks identical without
            // these: a driver that never published under the readers, or reads that never
            // reached the tier.
            Assert.assertTrue(
                    "the refresh worker must have published into the tier under the churning readers",
                    swapsObserved.get() + inPlacePublishesObserved.get() > 0
            );
            Assert.assertTrue(
                    "the readers must have routed through the tier mid-soak, not just after it",
                    routedReads.get() > 0
            );
        } finally {
            Misc.free(job);
        }

        // The driveRefreshToQuiescence above flushed every lead, so the view is a
        // strict disk subset now - the standard ORDER BY 1 oracle is safe (no lead
        // to drop on a fence miss).
        TestUtils.assertSqlCursors(
                engine,
                sqlExecutionContext,
                "(" + viewSql + ") ORDER BY 1",
                "(lv) ORDER BY 1",
                LOG,
                true
        );
        assertNoRefreshFaults("lv");

        if (modeB && !leadMode) {
            // Guard against the soak silently passing on disk-only reads: confirm
            // the quiesced production read path actually routes through Mode B.
            assertModeBEngaged();
        }

        if (leadMode) {
            // Confirm Mode A is reachable for this view shape: rebuild a known
            // un-flushed lead and assert the cursor serves it and equals the
            // recompute. (The soak above already exercised live leads under the
            // readers; this pins it deterministically post-quiescence.)
            assertModeALeadEngaged(viewSql, tsv[rowCount - 1]);
        }

        execute("DROP LIVE VIEW lv");
        execute("DROP TABLE base");
    }

    // The SYMBOL soak (see testSymbolReadersAcrossMidDrainRecoveries). An IN MEMORY anchored
    // PARTITION BY sym view over two paced writers, an in-order stream and a late writer that
    // commits one row in forty behind it, whose rows keep bringing symbol values new to the
    // view, so most un-flushed leads intern ids the view's table has not committed. The
    // stream's in-order commits are what a mid-drain recovery needs after a fault: an
    // out-of-order repair commits the lead's values again instead of stranding them. The
    // refresh driver advances the clock a fraction of FLUSH EVERY per tick, so leads stay
    // resident across ticks, and every few ticks it arms a fault for that tick's turns: the
    // turn fails part-way, the recovery restores the runtime from the timeline and discards
    // the lead, and its tier rebuild tries to take the stranded ids back. A reader that pins
    // the slot listing those ids refuses the rewind. Readers check the label of every row
    // against the base row at its timestamp, and one read in four holds its cursor - and so
    // its tier pin - for a few milliseconds part-way through. Every thread starts on one
    // barrier.
    // <p>
    // Whether a reader's pin meets a recovery is down to timing, and some runs never arrange it.
    // Until a rewind was refused, each armed tick also arms the recovery's runtime restore,
    // which runs ahead of the tier rebuild and its rewind: when the published slot lists a
    // symbol id the view's table has not committed, the driver starts a reader that opens a
    // cursor there and holds its pin until the tick ends, then checks the rows it kept.
    // <p>
    // The driver stops the writers once SYMBOL_SOAK_REFUSALS rewinds were refused, or the
    // dataset runs out, so a run lasts as long as the race takes. The soak's evidence, from the
    // concurrent phase alone: faults fired, rewinds attempted and refused, reads routed through
    // the tier. The quiesced view must equal the recompute, with no refresh fault the soak did
    // not inject.
    private void runSymbolRecoverySoak(Rnd rnd, LiveViewMidDrainFault fault, int numReaders, int rowCount) throws Exception {
        setCurrentMicros(MicrosTimestampDriver.floor(CLOCK_START));
        // A root every few rows, so every mid-drain recovery finds one to restore from.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1 + rnd.nextInt(4));
        // Above every symbol value the run brings, for the base and for the view's table.
        setProperty(PropertyKey.CAIRO_DEFAULT_SYMBOL_CAPACITY, 4096);

        final String viewSql = """
                SELECT ts, sym, i, sum(i) OVER w AS s, count() OVER w AS c FROM base
                WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')""";
        final String oracleSql = """
                SELECT ts, sym, i,
                    sum(i) OVER (PARTITION BY sym, timestamp_floor('1d', ts) ORDER BY ts) AS s,
                    count() OVER (PARTITION BY sym, timestamp_floor('1d', ts) ORDER BY ts) AS c
                FROM base""";

        execute("DROP LIVE VIEW IF EXISTS lv");
        execute("DROP TABLE IF EXISTS base");
        execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
        fault.of(engine.verifyTableName("base").getDirName());

        final long[] tsv = new long[rowCount];
        final int[] symIdx = new int[rowCount];
        final long[] iv = new long[rowCount];
        final double[] xv = new double[rowCount];
        generateDataset(rnd, rowCount, tsv, symIdx, iv, xv);
        // Row k draws its key from the first 1 + k / 8 values, so a value new to the view turns
        // up every few rows, all the way through, and older values keep coming back. The values
        // stay below the tables' initial symbol capacity, set above: a capacity growth rewrites
        // the symbol column and bumps the table's metadata version, and a read that compiled
        // before the bump gets the stale-plan signal from getCursor. HTTP and PGWire recompile
        // on it; these readers do not, and that signal is not what this soak is about.
        final int symbolCount = 1 + rowCount / 8;
        final ObjList<String> symbols = new ObjList<>();
        for (int k = 0; k < rowCount; k++) {
            if (symIdx[k] > -1) {
                symIdx[k] = rnd.nextInt(1 + (symbolCount - 1) * k / rowCount);
            }
        }
        for (int s = 0; s < symbolCount; s++) {
            symbols.add("sym-" + s);
        }
        final long[] dayCounts = dailyKeyCounts(tsv, symIdx, symbols.size());
        // The late writer's rows, and how far behind the stream it commits each of them. A day
        // jump every 20 rows on average puts most of them in a closed anchor day.
        final boolean[] isLate = new boolean[rowCount];
        for (int k = 1; k < rowCount; k++) {
            isLate[k] = rnd.nextInt(40) == 0;
        }
        final int lagRows = 10 + rnd.nextInt(60);

        execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms IN MEMORY 60s START FROM NOW AS " + viewSql);
        LOG.info().$("LV concurrency symbol recovery soak: readers=").$(numReaders)
                .$(", rows=").$(rowCount).$(", symbols=").$(symbols.size()).$(", lagRows=").$(lagRows).$();

        final TableToken baseToken = engine.verifyTableName("base");
        final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
        Assert.assertNotNull(instance);
        final ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
        final LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1);
        final AtomicBoolean isRunning = new AtomicBoolean(true);
        final AtomicLong refreshTicks = new AtomicLong();
        final AtomicLong firedFaults = new AtomicLong();
        final AtomicLong checkedRows = new AtomicLong();
        final AtomicLong routedReads = new AtomicLong();
        final AtomicLong pinnedLeads = new AtomicLong();
        final long driverSeed = rnd.nextLong();
        try {
            final CyclicBarrier barrier = new CyclicBarrier(2 + 1 + numReaders);
            final ObjList<Thread> threads = new ObjList<>();
            final AtomicInteger streamedTo = new AtomicInteger(-1);
            final AtomicBoolean isStreamDone = new AtomicBoolean();
            // The driver stops the writers once readers have refused enough rewinds, so a run
            // lasts as long as the race takes to happen, up to the whole dataset.
            final AtomicBoolean isStopRequested = new AtomicBoolean();
            // Two or three commits a tick: the first drains on a turn of its own, and the task
            // queued behind it drains the rest together, which is a turn that feeds a commit
            // before it reads the next one.
            threads.add(newPacedStreamWriterThread(
                    isLate, 2 + rnd.nextInt(7), 2 + rnd.nextInt(2), tsv, symIdx, symbols, iv, xv, baseToken, barrier,
                    streamedTo, isStreamDone, isStopRequested, refreshTicks, errors
            ));
            threads.add(newPacedLateWriterThread(
                    isLate, lagRows, tsv, symIdx, symbols, iv, xv, baseToken, barrier, streamedTo, isStreamDone,
                    isStopRequested, refreshTicks, errors
            ));
            final int writerThreadCount = threads.size();
            threads.add(new Thread(() -> {
                final Rnd driverRnd = new Rnd(driverSeed, driverSeed >>> 1);
                try (TableReader lvReader = engine.getReader(instance.getLiveViewToken())) {
                    barrier.await(REFRESH_TICK_WAIT_NANOS, TimeUnit.NANOSECONDS);
                    final AtomicReference<Thread> pinner = new AtomicReference<>();
                    long clockedBaseSeqTxn = Numbers.LONG_NULL;
                    while (isRunning.get() && errors.isEmpty()) {
                        clockedBaseSeqTxn = advanceClockOnDrain(baseToken, clockedBaseSeqTxn, CLOCK_ADVANCE_MICROS / 6);
                        drainWalQueue();
                        // Armed for these turns alone: the base's own apply and the final oracle
                        // read the same files, and must never meet the fault. Either fault
                        // discards the lead the earlier ticks drained, with the interned values
                        // no flush committed, once the failing turn has fed rows of its own. The
                        // WAL read fault fails a later WAL read of the drain, after it fed the
                        // commits before it. The applied scan fault fails the out-of-order
                        // repair's read of the applied base, after the hand-off dropped the lead.
                        // Each recovery restores the runtime from the timeline, which commits
                        // nothing, and its tier rebuild tries the rewind.
                        final boolean isArmed = driverRnd.nextInt(3) == 0;
                        final CountDownLatch pinRelease = new CountDownLatch(1);
                        if (isArmed) {
                            if (driverRnd.nextInt(4) != 0) {
                                fault.arm(1 + driverRnd.nextInt(3));
                            } else {
                                fault.armAppliedScan();
                            }
                            if (job.getStatsForTest().get(LiveViewRefreshStats.SYMBOL_REWIND_REFUSAL_COUNT) == 0) {
                                fault.armRuntimeRestore(() -> {
                                    if (isPublishedSlotPastCommittedSymbols(instance, lvReader)) {
                                        pinnedLeads.incrementAndGet();
                                        pinner.set(startSlotPinner(tsv, symIdx, symbols, iv, dayCounts, pinRelease, checkedRows, errors));
                                    }
                                });
                            }
                        }
                        try {
                            drainJob(job);
                        } finally {
                            pinRelease.countDown();
                            final Thread pinnerThread = pinner.getAndSet(null);
                            if (pinnerThread != null) {
                                TestUtils.joinThreads(pinnerThread);
                            }
                        }
                        if (isArmed) {
                            if (fault.hasFired() || fault.hasAppliedScanFired()) {
                                firedFaults.incrementAndGet();
                            }
                            fault.disarmAll();
                        }
                        drainWalQueue();
                        // The driver is the job's own thread, so it reads the job's stats.
                        if (job.getStatsForTest().get(LiveViewRefreshStats.SYMBOL_REWIND_REFUSAL_COUNT) >= SYMBOL_SOAK_REFUSALS) {
                            isStopRequested.set(true);
                        }
                        refreshTicks.incrementAndGet();
                    }
                } catch (Throwable th) {
                    errors.add(th);
                    barrier.reset();
                } finally {
                    fault.disarm();
                    clearWorkerThreadLocals();
                }
            }, "lv-refresh-driver"));
            for (int r = 0; r < numReaders; r++) {
                final long readerSeed = rnd.nextLong();
                threads.add(new Thread(() -> {
                    final Rnd readerRnd = new Rnd(readerSeed, readerSeed >>> 1);
                    try {
                        barrier.await(REFRESH_TICK_WAIT_NANOS, TimeUnit.NANOSECONDS);
                        while (isRunning.get() && errors.isEmpty()) {
                            // One read in four holds its pin part-way through, across the turns
                            // the driver runs meanwhile; the rest pin and release the tier as
                            // fast as they read.
                            final int pauseAtRow = readerRnd.nextInt(4) == 0 ? readerRnd.nextInt(64) : -1;
                            checkedRows.addAndGet(readAnchoredViewOnce(
                                    tsv, symIdx, symbols, iv, dayCounts, pauseAtRow, 1 + readerRnd.nextInt(3), routedReads, null
                            ));
                        }
                    } catch (Throwable th) {
                        errors.add(th);
                        barrier.reset();
                    } finally {
                        clearWorkerThreadLocals();
                    }
                }, "lv-symbol-reader-" + r));
            }

            for (int i = 0, n = threads.size(); i < n; i++) {
                threads.getQuick(i).start();
            }
            for (int i = 0; i < writerThreadCount; i++) {
                threads.getQuick(i).join();
            }
            isRunning.set(false);
            for (int i = writerThreadCount, n = threads.size(); i < n; i++) {
                threads.getQuick(i).join();
            }
            fault.disarmAll();
            if (!errors.isEmpty()) {
                throw new RuntimeException("worker thread failed", errors.peek());
            }

            // The soak's own evidence, from the concurrent phase alone. The job's stats are
            // written by the driver thread only, which has joined.
            final long rewindAttempts = job.getStatsForTest().get(LiveViewRefreshStats.SYMBOL_REWIND_ATTEMPT_COUNT);
            final long rewindRefusals = job.getStatsForTest().get(LiveViewRefreshStats.SYMBOL_REWIND_REFUSAL_COUNT);
            LOG.info().$("LV concurrency symbol recovery soak done: refreshTicks=").$(refreshTicks.get())
                    .$(", firedFaults=").$(firedFaults.get()).$(", refreshFaults=").$(instance.getRefreshFaultCount())
                    .$(", rewindAttempts=").$(rewindAttempts).$(", rewindRefusals=").$(rewindRefusals)
                    .$(", pinnedLeads=").$(pinnedLeads.get())
                    .$(", routedReads=").$(routedReads.get()).$(", checkedRows=").$(checkedRows.get()).$();
            Assert.assertTrue("mid-drain faults must have fired", firedFaults.get() > 0);
            Assert.assertTrue("recoveries must have tried to take stranded symbol ids back", rewindAttempts > 0);
            Assert.assertTrue("a reader's pin must have refused a symbol id rewind", rewindRefusals > 0);
            Assert.assertTrue("the readers must have routed through the tier mid-soak", routedReads.get() > 0);
            Assert.assertTrue("the readers must have checked rows mid-soak", checkedRows.get() > 0);

            drainWalQueue();
            driveRefreshToQuiescence(job);
        } finally {
            Misc.free(job);
        }

        Assert.assertFalse("the view must survive its recoveries: " + instance.getInvalidationReason(), instance.isInvalid());
        // A fault can also land in a read whose caller swallows it, so not every one fails a
        // turn; but no turn may fail on anything the soak did not inject.
        Assert.assertTrue(
                "every refresh fault must be one the soak injected [refreshFaults=" + instance.getRefreshFaultCount()
                        + ", firedFaults=" + firedFaults.get() + ']',
                instance.getRefreshFaultCount() <= firedFaults.get()
        );
        TestUtils.assertSqlCursors(engine, sqlExecutionContext, "(" + oracleSql + ") ORDER BY 1, 2", "(lv) ORDER BY 1, 2", LOG, true);

        execute("DROP LIVE VIEW lv");
        execute("DROP TABLE base");
    }

    // Reader threads churn cursors over an IN MEMORY view whose output carries
    // STRING + VARCHAR passthrough columns (plus row_number() so the reads route
    // through the in-mem tier, Mode B) while the refresh driver appends via the
    // fast-path CAS and writers ingest. This exercises the var-length tier read
    // path - the aux-region offset vector and the payload data region, both of
    // which realloc (and move their base address) on append - against the
    // lock-free read/publish hand-off. The readers assert a per-snapshot invariant
    // (ts ascending, rn gapless, vs/vv decoding back to their ts-derived values),
    // so a torn var-length read surfaces as a value mismatch; the quiesced final
    // state still matches the recompute.
    private void runVarSizeReaderChurnSoak(Rnd rnd, int numWriters, int numReaders, int rowCount) throws Exception {
        setCurrentMicros(MicrosTimestampDriver.floor(CLOCK_START));
        // See runReaderChurnSoak: force normal publication onto the swap path, moving the
        // data/aux regions that var-length readers dereference. The driver's startup cursor
        // makes the first swap observable; it also counts later in-place O3 publications.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_IN_MEMORY_BUFFER_GROWTH_BYTES, 0);

        final String viewSql = "SELECT ts, vs, vv, count(*) OVER (PARTITION BY 0 ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base";
        final String createSql = "CREATE LIVE VIEW lv FLUSH EVERY 100ms IN MEMORY 60s START FROM NOW AS " + viewSql;

        execute("DROP LIVE VIEW IF EXISTS lv");
        execute("DROP TABLE IF EXISTS base");
        execute("CREATE TABLE base (ts TIMESTAMP, vs STRING, vv VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");

        // Only the timestamps are used; vs/vv are derived from each row's ts by the
        // writer. Reuse the shared generator for the strictly-unique ts stream.
        final long[] tsv = new long[rowCount];
        final int[] symIdx = new int[rowCount];
        final long[] iv = new long[rowCount];
        final double[] xv = new double[rowCount];
        generateDataset(rnd, rowCount, tsv, symIdx, iv, xv);

        execute(createSql);

        LOG.info().$("LV concurrency var-size reader-churn soak: writers=").$(numWriters)
                .$(", readers=").$(numReaders).$(", rows=").$(rowCount).$(", sql=").$(viewSql).$();

        final TableToken baseToken = engine.verifyTableName("base");
        final ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
        final LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1);
        final AtomicBoolean running = new AtomicBoolean(true);
        // The writers pace off refreshTicks; routedReads and the two publish counters are the
        // run's own evidence that it raced the tier rather than spending itself against an
        // empty one.
        final AtomicLong refreshTicks = new AtomicLong();
        final AtomicLong routedReads = new AtomicLong();
        final AtomicLong swapsObserved = new AtomicLong();
        final AtomicLong inPlacePublishesObserved = new AtomicLong();
        try {
            // Pre-warm, single-threaded: commit the leading slice and refresh it, so the tier is
            // live and stamped before any reader opens.
            final int preCount = Math.max(1, rowCount / 4);
            try (WalWriter walWriter = engine.getWalWriter(baseToken)) {
                final StringSink strSink = new StringSink();
                final Utf8StringSink vcSink = new Utf8StringSink();
                for (int k = 0; k < preCount; k++) {
                    appendVarSizeRow(walWriter, tsv[k], strSink, vcSink);
                }
                walWriter.commit();
            }
            drainWalQueue();
            setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
            drainJob(job);
            drainWalQueue();

            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);
            final LiveViewInMemoryTier tier = instance.getInMemoryTier();
            Assert.assertNotNull("the pre-warm refresh must publish a tier for the readers to route to", tier);
            Assert.assertTrue("the pre-warmed tier must hold rows", tier.publishedRowCount() > 0);

            // numWriters paced writers + the refresh driver, released together. Readers
            // spin independently (no synchronized start needed) until running clears.
            final CyclicBarrier barrier = new CyclicBarrier(numWriters + 1);
            final Thread[] writers = new Thread[numWriters];
            for (int w = 0; w < numWriters; w++) {
                final int batch = 4 + rnd.nextInt(4);
                writers[w] = newPacedVarSizeWriterThread(
                        w, numWriters, preCount, rowCount, batch, tsv, baseToken, barrier, refreshTicks, errors
                );
            }
            final Thread driver = newTierSwapRefreshThread(
                    job, tier, baseToken, barrier, running, refreshTicks, swapsObserved, inPlacePublishesObserved, errors, CLOCK_ADVANCE_MICROS, null
            );

            final Thread[] readers = new Thread[numReaders];
            for (int r = 0; r < numReaders; r++) {
                readers[r] = new Thread(() -> {
                    try {
                        while (running.get()) {
                            if (readVarSizeViewOnce()) {
                                routedReads.incrementAndGet();
                            }
                        }
                    } catch (Throwable th) {
                        errors.add(th);
                    } finally {
                        clearWorkerThreadLocals();
                    }
                }, "lv-varsize-reader-" + r);
            }

            for (Thread t : writers) {
                t.start();
            }
            driver.start();
            for (Thread t : readers) {
                t.start();
            }
            for (Thread t : writers) {
                t.join();
            }
            running.set(false);
            driver.join();
            for (Thread t : readers) {
                t.join();
            }

            if (!errors.isEmpty()) {
                throw new RuntimeException("worker thread failed", errors.peek());
            }

            // Quiesce single-threaded, then assert the differential oracle below.
            drainWalQueue();
            driveRefreshToQuiescence(job);

            LOG.info().$("LV concurrency var-size reader-churn soak done: refreshTicks=").$(refreshTicks.get())
                    .$(", routedReads=").$(routedReads.get()).$(", swapsObserved=").$(swapsObserved.get())
                    .$(", inPlacePublishesObserved=").$(inPlacePublishesObserved.get()).$();
            Assert.assertTrue(
                    "the refresh worker must have published into the tier under the churning readers",
                    swapsObserved.get() + inPlacePublishesObserved.get() > 0
            );
            Assert.assertTrue(
                    "the readers must have routed through the tier's var-length regions mid-soak, not just after it",
                    routedReads.get() > 0
            );
        } finally {
            Misc.free(job);
        }

        TestUtils.assertSqlCursors(
                engine,
                sqlExecutionContext,
                "(" + viewSql + ") ORDER BY 1",
                "(lv) ORDER BY 1",
                LOG,
                true
        );
        assertNoRefreshFaults("lv");

        // Guard against the soak silently passing on disk-only reads: confirm the
        // quiesced production read path actually routes through Mode B.
        assertModeBEngaged();

        execute("DROP LIVE VIEW lv");
        execute("DROP TABLE base");
    }

    // Rebuilds a deterministic un-flushed lead on top of the quiesced (fully
    // flushed) state and asserts Mode A serves it: pins the flush clock to now and
    // refreshes a forward batch above the global max ts so it publishes into the
    // tier without crossing FLUSH EVERY, then opens the inner cursor and asserts it
    // routes through the tier, serves exactly the lead, and equals the recompute.
    private void assertModeALeadEngaged(String viewSql, long maxTs) throws Exception {
        final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
        Assert.assertNotNull(instance);
        instance.setLastFlushTimeUs(currentMicros);
        execute("INSERT INTO base (ts, sym, i, x) VALUES ("
                + (maxTs + 1) + "::timestamp, 'AA', 1, 1.0), ("
                + (maxTs + 2) + "::timestamp, 'AA', 2, 2.0)");
        drainWalQueue();
        try (LiveViewRefreshJob leadJob = new LiveViewRefreshJob(0, engine, 1)) {
            drainJob(leadJob); // refresh only -> lead in RAM (clock not advanced past FLUSH EVERY)
        }

        final long leadRows = instance.getLeadRowCount();
        Assert.assertTrue("a non-empty lead must be resident", leadRows > 0);

        try (
                SqlCompiler compiler = engine.getSqlCompiler();
                RecordCursorFactory factory = compiler.compile("SELECT * FROM lv", sqlExecutionContext).getRecordCursorFactory()
        ) {
            final RecordCursorFactory read = unwrapReadFactory(factory);
            try (
                    TableReader disk = engine.getReader(instance.getLiveViewToken());
                    RecordCursor cursor = read.getCursor(sqlExecutionContext)
            ) {
                Assert.assertTrue("Mode A lead read must route through the tier", isTierRead(read, cursor));
                long total = 0;
                while (cursor.hasNext()) {
                    total++;
                }
                Assert.assertEquals("the cursor must serve exactly the lead", leadRows, total - disk.size());
            }
        }

        // Direct SELECT * FROM lv (native ts order) equals the recompute, including
        // the lead - not the ORDER BY 1 wrapper, whose routing is not guaranteed
        // Mode A.
        StringSink lvOut = new StringSink();
        printSql("SELECT * FROM lv", lvOut);
        StringSink recompute = new StringSink();
        printSql(viewSql, recompute);
        Assert.assertEquals("Mode A lead read must equal the recompute", recompute.toString(), lvOut.toString());
    }

    private static boolean isTierRead(RecordCursorFactory read, RecordCursor cursor) {
        return read instanceof BatchRecordCursorFactory batch
                ? batch.hasOpenLiveViewFrames()
                : ((LiveViewRecordCursor) cursor).isRoutingEligible();
    }

    private static RecordCursorFactory unwrapReadFactory(RecordCursorFactory factory) {
        for (RecordCursorFactory read = factory; read != null; read = read.getBaseFactory()) {
            if (read instanceof LiveViewRecordCursorFactory || read instanceof BatchRecordCursorFactory) {
                return read;
            }
        }
        throw new AssertionError("expected a live view read");
    }

    // Confirms the SYMBOL-free row_number() view engages Mode B on the production
    // read path. Run single-threaded after quiescence, so the published slot is
    // stable and stamped with the latest applied seqTxn the fresh reader reports -
    // the fence holds and the cursor routes through the in-mem slot rather than
    // disk-only. Without this the reader-churn soak could pass even if every read
    // had fallen back to disk-only, leaving Mode B untested.
    private void assertModeBEngaged() throws Exception {
        try (
                SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine);
                SqlCompiler compiler = engine.getSqlCompiler();
                RecordCursorFactory factory = compiler.compile("SELECT * FROM lv", ctx).getRecordCursorFactory()
        ) {
            final RecordCursorFactory read = unwrapReadFactory(factory);
            try (RecordCursor cursor = read.getCursor(ctx)) {
                Assert.assertTrue("quiesced row_number() read must route through Mode B", isTierRead(read, cursor));
            }
        }
    }

    // How the checkpoint soak ends its view while the agent cycles: not at all, by an invalidation, or by DROP LIVE VIEW.
    private enum CheckpointSoakTeardown {
        DROP, INVALIDATION, NONE
    }

    // Where the invalidation's write of the view's state file fails in
    // assertCreateRollbackWaitsForAnInvalidationWritingTheStateFile: nowhere (NONE), at the open (OPEN), or, once the
    // open succeeded, at the growth of the file past its first page (GROWTH), which only a reason longer than a page
    // makes.
    private enum StateFileWriteFailure {
        GROWTH, NONE, OPEN
    }

    // Raises the engine's closing flag, once armed, at the next open of a file of the base's timestamp column that a
    // refresh worker makes to read base rows, and lets the open go ahead. A page-frame scan of the applied base makes
    // one as it opens a partition for its next frame, and the drain as it opens the WAL segment of the commit it
    // reads next. Both consult the refresh breaker before they hand out a row of what they opened, so the shutdown
    // lands inside the turn and cancels it. Every other open passes and leaves the fault armed. The inline apply of
    // the view's own WAL, for one, runs base O3 tasks that the base's concurrent apply put on the engine's shared
    // queue; they open base partitions on the worker's thread after the turn's last consult, so a turn the flag rose
    // in there would finish uncancelled. Runs the action of() names right after the flag rises, on that worker's
    // thread.
    private static final class ClosingAtRefreshTimestampRead extends TestFilesFacadeImpl {
        private final AtomicBoolean isArmed = new AtomicBoolean();
        private volatile String baseDir;
        private volatile Runnable onClosing;

        @Override
        public long openRO(LPSZ name) {
            final String dir = baseDir;
            if (isArmed.get()
                    && dir != null
                    && Thread.currentThread().getName().startsWith(REFRESH_WORKER_THREAD_NAME)
                    && Utf8s.containsAscii(name, dir)
                    && Utf8s.endsWithAscii(name, Files.SEPARATOR + "ts.d")
                    && isBaseRowRead()
                    && isArmed.compareAndSet(true, false)) {
                engine.setClosing(true);
                final Runnable action = onClosing;
                if (action != null) {
                    action.run();
                }
            }
            return super.openRO(name);
        }

        void arm() {
            isArmed.set(true);
        }

        void of(String baseDir, Runnable onClosing) {
            isArmed.set(false);
            this.onClosing = onClosing;
            this.baseDir = baseDir;
        }

        private static boolean isBaseRowRead() {
            final List<StackWalker.StackFrame> stack = StackWalker.getInstance().walk(frames -> frames.toList());
            for (int i = 0, n = stack.size(); i < n; i++) {
                final StackWalker.StackFrame frame = stack.get(i);
                if (isFrameOf(frame, PageFrameRecordCursorImpl.class, "hasNext")
                        || isFrameOf(frame, LiveViewFrameScan.class, "readBatch")
                        || isFrameOf(frame, LiveViewFrameScan.class, "open")) {
                    return true;
                }
                if (isFrameOf(frame, WalSegmentPageFrameCursor.class, "of")) {
                    // The anchored segment classification opens segments too, with no consult after it.
                    return i + 1 < n && isFrameOf(stack.get(i + 1), LiveViewRefreshJob.class, "drainBaseWal");
                }
            }
            return false;
        }

        private static boolean isFrameOf(StackWalker.StackFrame frame, Class<?> clazz, String methodName) {
            return clazz.getName().equals(frame.getClassName()) && methodName.equals(frame.getMethodName());
        }
    }

    // Pauses DROP LIVE VIEW, on the thread pause() names and once, at the first file call of its timeline retire:
    // the check for _checkpoints/_timeline, which comes after the drop marked the view dropped and fenced its
    // refresh, and before it unregisters and closes the view.
    private static final class DropPausedAtTimelineRetire extends TestFilesFacadeImpl {
        private final CountDownLatch paused = new CountDownLatch(1);
        private final AtomicReference<Thread> pausedThread = new AtomicReference<>();
        private final CountDownLatch resumed = new CountDownLatch(1);

        @Override
        public boolean exists(LPSZ path) {
            if (Utf8s.endsWithAscii(path, LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME + Files.SEPARATOR + LiveViewCheckpointLayout.TIMELINE_FILE_NAME)
                    && pausedThread.compareAndSet(Thread.currentThread(), null)) {
                paused.countDown();
                await(resumed, "the test never resumed the paused drop");
            }
            return super.exists(path);
        }

        void awaitPaused() {
            await(paused, "the drop never reached its timeline retire");
        }

        void pause(Thread thread) {
            pausedThread.set(thread);
        }

        void resume() {
            resumed.countDown();
        }

        private static void await(CountDownLatch latch, String failure) {
            try {
                Assert.assertTrue(failure, latch.await(THREAD_JOIN_MILLIS, TimeUnit.MILLISECONDS));
            } catch (InterruptedException e) {
                throw new AssertionError(e);
            }
        }
    }

    // Counts the opens for writing of one live view's state file that an invalidation, made by either of
    // CairoEngine's two invalidation writers, makes once the view is marked dropped: an invalidation that
    // writes over a DROP LIVE VIEW's teardown. A refresh turn the drop waits for may still write the file
    // after the mark, before the drop tears anything down, so the count leaves those opens out.
    private static final class InvalidationAfterDropCount extends TestFilesFacadeImpl {
        private final AtomicInteger stateFileOpens = new AtomicInteger();
        // The file name, with the view's directory and the separators ahead of it, of the watched state file.
        private volatile String watchedFileName;
        private volatile LiveViewInstance watchedInstance;

        @Override
        public long openRW(LPSZ name, int opts) {
            final String fileName = watchedFileName;
            if (fileName != null
                    && Utf8s.endsWithAscii(name, fileName)
                    && watchedInstance.isDropped()
                    && isInvalidation()) {
                stateFileOpens.incrementAndGet();
            }
            return super.openRW(name, opts);
        }

        int getStateFileOpens() {
            return stateFileOpens.get();
        }

        // Sets the instance before the name the open checks first.
        void of(LiveViewInstance instance) {
            watchedInstance = instance;
            watchedFileName = Files.SEPARATOR + instance.getLiveViewToken().getDirName() + Files.SEPARATOR + LiveViewState.LIVE_VIEW_STATE_FILE_NAME;
        }

        private static boolean isInvalidation() {
            return StackWalker.getInstance().walk(frames -> frames.anyMatch(
                    frame -> CairoEngine.class.getName().equals(frame.getClassName())
                            && ("invalidateLiveView".equals(frame.getMethodName())
                            || "invalidateLiveViewsForBaseTable0".equals(frame.getMethodName()))
            ));
        }
    }

    private static LiveViewRecordCursorFactory unwrapLvFactory(RecordCursorFactory factory) {
        while (factory != null && !(factory instanceof LiveViewRecordCursorFactory)) {
            factory = factory.getBaseFactory();
        }
        Assert.assertNotNull("expected LiveViewRecordCursorFactory in the plan", factory);
        return (LiveViewRecordCursorFactory) factory;
    }
}
