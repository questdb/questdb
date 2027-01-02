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

package io.questdb.test.griffin.batch;

import io.questdb.Metrics;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchDelivery;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.BufferPool;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.DriverSource;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.griffin.batch.OwnerTally;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.QueryBudget;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.griffin.batch.SegmentPreparation;
import io.questdb.griffin.batch.SegmentRows;
import io.questdb.griffin.batch.SegmentScheduler;
import io.questdb.griffin.batch.SegmentSpec;
import io.questdb.griffin.batch.SlicedInput;
import io.questdb.griffin.batch.expr.NativeProgramWriter;
import io.questdb.griffin.batch.join.RuntimeFilter;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.plan.RuntimeFilterSpec;
import io.questdb.griffin.batch.scan.MorselScan;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Deterministic regression tests for batch core runtime concurrency, budget admission,
 * slice sizing, gather owner accounting, buffer pool retention, execution memory pinning,
 * segment scheduler isolation, and driver segment rewind/reuse invariants.
 */
public class BatchRuntimeAuditFixTest extends AbstractCairoTest {

    @Test(timeout = 30_000)
    public void testBufferPoolDroppedMetricLocalCacheCapAndNativeOutputsTrackerSwitch() throws Exception {
        assertMemoryLeak(() -> {
            final BufferPool pool = new BufferPool();
            try (
                    MemoryTracker tracker1 = newLimitedTracker(0L);
                    MemoryTracker tracker2 = newLimitedTracker(0L)
            ) {
                // 1. BufferPool.recycle() isDropped path must decrement bufferCount, shelf.held, and HELD_BUFFERS.
                final PlanAnalysis metrics = PlanAnalysis.forMetrics();
                pool.openForTesting(tracker1, metrics);
                final NativeOutputs droppedOut = pool.takeOutputs(NativeOutputs.Kind.ROWS);
                droppedOut.open(null, tracker1);
                Assert.assertNotEquals(0L, droppedOut.getAddress());
                Assert.assertEquals(1, pool.getBufferCountForTesting());
                Assert.assertEquals(1, pool.getHeldOutputsCountForTesting(NativeOutputs.Kind.ROWS));
                Assert.assertEquals(1L, metrics.getMetric(PlanAnalysis.Metric.HELD_BUFFERS));

                final BufferOwner failingSource = new BufferOwner() {
                    @Override
                    public long getCapacity() {
                        return 0;
                    }

                    @Override
                    protected @Nullable Throwable free(@Nullable Throwable failure) {
                        throw new RuntimeException("clear-source-boom");
                    }

                    @Override
                    protected @Nullable MemoryTracker getMemoryTracker() {
                        return null;
                    }
                };
                // Give failingSource its initial writer ref, retain outputs once so OutputsAllocation.onRetain()
                // retains failingSource (isSourceHeld = true), then drop our caller ref so setSource(null)
                // during recycle() triggers failingSource.free() and exercises the isDropped path.
                failingSource.acquire();
                droppedOut.setSource(failingSource);
                droppedOut.allocation.retain();
                Assert.assertNull(failingSource.release(null));
                Assert.assertNull(droppedOut.allocation.release(null));
                final Throwable droppedFailure = droppedOut.allocation.release(null);
                Assert.assertNotNull(droppedFailure);
                Assert.assertEquals("clear-source-boom", droppedFailure.getMessage());
                Assert.assertEquals(0, pool.getBufferCountForTesting());
                Assert.assertEquals(0, pool.getHeldOutputsCountForTesting(NativeOutputs.Kind.ROWS));
                Assert.assertEquals(0L, metrics.getMetric(PlanAnalysis.Metric.HELD_BUFFERS));
                Assert.assertEquals(0L, tracker1.getUsed());
                Assert.assertNull(pool.release(null));

                // 2. LocalCache capacity cap accepts small BatchMapping / NativeOutputs (<= 1 MiB) and rejects oversized (> 1 MiB).
                pool.open((MemoryTracker) null);
                Assert.assertTrue(BufferPool.localCacheAcceptsMappingForTesting(pool, 1_024));
                Assert.assertFalse(BufferPool.localCacheAcceptsMappingForTesting(pool, 300_000));
                assertLocalCacheOutputsCap(pool);
                Assert.assertNull(pool.release(null));

                // 3. NativeOutputs.open(null, tracker2) switches trackers cleanly when memory == null.
                pool.open(tracker1);
                final NativeOutputs out = pool.takeOutputs(NativeOutputs.Kind.ROWS);
                out.open(null, tracker1);
                final long addr1 = out.getAddress();
                Assert.assertNotEquals(0L, addr1);
                Assert.assertTrue(tracker1.getUsed() > 0L);
                Assert.assertEquals(0L, tracker2.getUsed());

                out.open(null, tracker2);
                Assert.assertEquals(0L, tracker1.getUsed());
                final long addr2 = out.getAddress();
                Assert.assertNotEquals(0L, addr2);
                Assert.assertTrue(tracker2.getUsed() > 0L);

                Assert.assertNull(out.allocation.release(null));
                Assert.assertNull(pool.release(null));
                Assert.assertEquals(0L, tracker1.getUsed());
                Assert.assertEquals(0L, tracker2.getUsed());
            }
        });
    }

    @Test(timeout = 60_000)
    public void testDriverSegmentRewindReuseAndQueryTaskGroupActiveRunnersStopBarrier() throws Exception {
        assertOnWorkers(3, (engine, compiler, context) -> {
            // 1. QueryTaskGroup activeRunners teardown barrier: stop() must not return while a worker is inside tryRun().
            final GenericRecordMetadata metadata = newSingleLongMetadata();
            final CountDownLatch enteredNext = new CountDownLatch(1);
            final CountDownLatch allowWorkerExit = new CountDownLatch(1);
            final AtomicBoolean isStopObservedActive = new AtomicBoolean();
            final AtomicBoolean isWorkerExited = new AtomicBoolean();

            final SegmentInput blockingInput = new SegmentInput() {
                private final AtomicBoolean isClaimed = new AtomicBoolean();

                @Override
                public void beginOpen(BatchOpen open) {
                    isClaimed.set(false);
                }

                @Override
                public long calculateSize() {
                    return -1;
                }

                @Override
                public long reportedSize() {
                    return -1;
                }

                @Override
                public void close() {
                }

                @Override
                public void stop() {
                }

                @Override
                public DriverSource newDriverSource(int driver) {
                    return new DriverSource() {
                        @Override
                        public void beginOpen(BatchOpen open) {
                        }

                        @Override
                        public boolean claimNext(int phase, int maxRows) {
                            return driver == 0 && phase == 0 && isClaimed.compareAndSet(false, true);
                        }

                        @Override
                        public void close() {
                        }

                        @Override
                        public @Nullable BatchView next() {
                            enteredNext.countDown();
                            try {
                                Assert.assertTrue(allowWorkerExit.await(20, TimeUnit.SECONDS));
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                            } finally {
                                isWorkerExited.set(true);
                            }
                            return null;
                        }

                        @Override
                        public @Nullable Throwable release(@Nullable Throwable failure) {
                            return failure;
                        }
                    };
                }

                @Override
                public @Nullable Throwable release(@Nullable Throwable failure) {
                    return failure;
                }
            };

            final ObjList<ObjList<BatchOperator>> stages = new ObjList<>(1);
            stages.add(new ObjList<>());
            final SegmentRows segRows = new SegmentRows(blockingInput, stages, BatchTestHooks.emptyChainTraits(), new SegmentSpec(), null);
            final DriverSegment segment = new DriverSegment(engine.getConfiguration(), segRows, metadata, BatchDelivery.RESULT, false);
            final BatchTestHooks hooks = engine.getBatchTestHooks();
            hooks.setSmallDataShared(true);
            hooks.setStopWaitObserver(() -> {
                if (segment.getActiveRunnersForTesting() > 0 && isStopObservedActive.compareAndSet(false, true)) {
                    allowWorkerExit.countDown();
                }
            });
            boolean isOpen = false;
            try {
                try (BatchOpen open = new BatchOpen(context)) {
                    segment.beginOpen(open);
                    isOpen = true;
                    open.finish();
                }
                BatchTestHooks.startSegmentDrivers(segment);
                Assert.assertTrue("worker did not enter DriverSource.next()", enteredNext.await(20, TimeUnit.SECONDS));
                Assert.assertTrue("expected active runner while worker is in tryRun()", segment.getActiveRunnersForTesting() > 0);
                // release() calls stopDrivers() then stopTasks(), which must wait until activeRunners reaches 0.
                CairoException.rethrowCleanupFailure(segment.release(null));
                isOpen = false;
                Assert.assertTrue("stopTasks() did not observe active runner before waiting", isStopObservedActive.get());
                Assert.assertTrue("release() returned before worker exited DriverSource.next()", isWorkerExited.get());
                Assert.assertEquals(0, segment.getActiveRunnersForTesting());
            } finally {
                allowWorkerExit.countDown();
                hooks.setStopWaitObserver(null);
                hooks.setSmallDataShared(false);
                if (isOpen) {
                    CairoException.rethrowCleanupFailure(segment.release(null));
                }
                Misc.free(segment);
            }

            // 2. DriverSegment rewind() and cross-execution reuse across count-only, GROUP BY, and negative LIMIT
            //    with interleaved wide VARCHAR and NULL rows.
            engine.execute(
                    """
                            CREATE TABLE t_audit AS (
                                SELECT
                                    (x % 17)::INT k,
                                    x v,
                                    CASE WHEN x % 3 = 0 THEN NULL ELSE rpad('v' || x, 256, 'a') END::VARCHAR s,
                                    timestamp_sequence('2025-01-01', 1_000_000L) ts
                                FROM long_sequence(4_096)
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """,
                    context
            );
            final QueryEngine prevEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                final ObjList<String> sqls = new ObjList<>(3);
                sqls.add("SELECT count() FROM t_audit");
                sqls.add("SELECT k, count() n, sum(v) s FROM t_audit GROUP BY k ORDER BY k");
                sqls.add("SELECT k, v, length(s) len FROM t_audit ORDER BY ts LIMIT -5");
                for (int q = 0, qn = sqls.size(); q < qn; q++) {
                    final String sql = sqls.getQuick(q);
                    final String expected = runQuery(compiler, context, QueryEngine.LEGACY, sql);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        for (int exec = 0; exec < 3; exec++) {
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                // Partial read followed by toTop() exercises DriverSegment.rewind()
                                // (restoring Mode.LEADING batch row limit and resetting framePageRequest).
                                Assert.assertTrue(cursor.hasNext());
                                cursor.toTop();
                                final StringSink actual = new StringSink();
                                CursorPrinter.println(cursor, factory.getMetadata(), actual);
                                TestUtils.assertEquals(expected, actual);
                            }
                        }
                    }
                }
            } finally {
                context.setQueryEngine(prevEngine);
            }
        });
    }

    @Test(timeout = 30_000)
    public void testExecutionMemoryLeavePinnedAccountingAndFailingDestroyIdleRoomClamp() throws Exception {
        assertMemoryLeak(() -> {
            // 1. leavePinned() must destroy Kept blocks (e.g. KeptLists using count()) BEFORE payForFound()
            //    so freed blocks leave zero phantom charge on the execution's MemoryTracker.
            final ExecutionMemory memory = new ExecutionMemory(null);
            memory.setNext();
            try (
                    MemoryTracker tracker1 = newLimitedTracker(0L);
                    MemoryTracker tracker2 = newLimitedTracker(2_048L)
            ) {
                final boolean[] blockDestroyed = {false};
                final boolean[] countedAllocated = {true};
                final ExecutionMemory.Kept countedBlock = new ExecutionMemory.Kept() {
                    @Override
                    public void destroy() {
                        if (countedAllocated[0]) {
                            countedAllocated[0] = false;
                            memory.count(-4_096L);
                            blockDestroyed[0] = true;
                            memory.remove(this);
                        }
                    }

                    @Override
                    public boolean isBlock() {
                        return true;
                    }

                    @Override
                    public void renew() {
                    }
                };
                // Execution 1 leaves 4_096 bytes of counted block memory idle for Execution 2.
                memory.begin(tracker1);
                memory.add(countedBlock);
                memory.count(4_096L);
                Assert.assertNull(memory.end(false, null));
                Assert.assertEquals(0L, tracker1.getUsed());
                Assert.assertFalse(blockDestroyed[0]);

                // Execution 2 finds 4_096 bytes (foundBytes = 4_096), allocates 512 pinned bytes on tracker2
                // (limit = 2_048), and ends with the pin held.
                memory.begin(tracker2);
                final long pinnedAddr = memory.calloc(512L);
                Assert.assertEquals(512L, tracker2.getUsed());
                final AtomicReference<ExecutionMemory.PinnedMemory> pinnedRef = new AtomicReference<>();
                final ExecutionMemory.Kept pinnedOutput = new ExecutionMemory.Kept() {
                    @Override
                    public void destroy() {
                    }

                    @Override
                    public boolean isPinned() {
                        return true;
                    }

                    @Override
                    public boolean leave(ExecutionMemory.PinnedMemory pinnedMemory) {
                        pinnedMemory.retain();
                        pinnedRef.set(pinnedMemory);
                        return true;
                    }

                    @Override
                    public void renew() {
                    }
                };
                memory.add(pinnedOutput);
                Assert.assertNull(memory.end(false, null));
                Assert.assertTrue("expected kept block to be destroyed in leavePinned()", blockDestroyed[0]);
                Assert.assertNotNull(pinnedRef.get());
                // Only the 512 pinned bytes must be charged to tracker2; zero phantom +4_096 from countedBlock.
                Assert.assertEquals(512L, tracker2.getUsed());

                // Unpin frees the pinned bytes and settles tracker2 cleanly to 0.
                final ExecutionMemory.PinnedMemory pm = pinnedRef.get();
                pm.free(pinnedAddr, 512L);
                pm.release();
                Assert.assertEquals(0L, tracker2.getUsed());
            } finally {
                memory.close();
            }

            // 2. Failing destroy() during end(true, null) must not drive root.idleRoom negative.
            final ExecutionMemory root = new ExecutionMemory(null);
            root.setNext();
            final ExecutionMemory child1 = new ExecutionMemory(root);
            final ExecutionMemory child2 = new ExecutionMemory(root);
            final long leakedSize = ExecutionMemory.MAX_IDLE_BYTES + 4_096L;
            long leakedAddr = 0;
            try {
                child1.begin(null);
                leakedAddr = child1.calloc(leakedSize);
                final AtomicBoolean isFailingDestroy = new AtomicBoolean(true);
                final long addrForDestroy = leakedAddr;
                final ExecutionMemory.Kept failingKept = new ExecutionMemory.Kept() {
                    @Override
                    public void destroy() {
                        if (isFailingDestroy.compareAndSet(true, false)) {
                            throw new RuntimeException("destroy-boom");
                        }
                    }

                    @Override
                    public void renew() {
                    }
                };
                child1.add(failingKept);
                final Throwable folded = child1.end(true, null);
                Assert.assertNotNull(folded);
                Assert.assertEquals("destroy-boom", folded.getMessage());

                // Subsequent sibling execution must still obtain idle room from root cleanly.
                child2.begin(null);
                final long retainedAddr = child2.calloc(256L);
                final long[] retainedSlot = {retainedAddr};
                final ExecutionMemory.Kept kept2 = new ExecutionMemory.Kept() {
                    @Override
                    public void destroy() {
                        if (retainedSlot[0] != 0) {
                            retainedSlot[0] = child2.free(retainedSlot[0], 256L);
                            child2.remove(this);
                        }
                    }

                    @Override
                    public void renew() {
                    }
                };
                child2.add(kept2);
                Assert.assertNull(child2.end(false, null));
                Assert.assertTrue("root idleRoom was poisoned by failing child destroy", child2.getIdleBytes() >= 256L);
                Assert.assertNull(child2.end(true, null));
                Assert.assertEquals(0L, retainedSlot[0]);

                // Free leakedAddr before closing child1 so memory leak checks pass cleanly.
                leakedAddr = child1.free(addrForDestroy, leakedSize);
            } finally {
                if (leakedAddr != 0) {
                    child1.free(leakedAddr, leakedSize);
                }
                child2.close();
                child1.close();
                root.close();
            }
        });
    }

    @Test(timeout = 30_000)
    public void testOwnerTallyCompactActiveEntriesAndZeroCapacityRetag() {
        final OwnerTally tally = new OwnerTally();
        final ObjList<BufferOwner> transientOwners = new ObjList<>(1_024);
        for (int i = 0; i < 1_024; i++) {
            final TestOwner owner = new TestOwner(16L);
            transientOwners.add(owner);
            Assert.assertEquals(16L, tally.add(owner, 1));
        }
        final TestOwner zeroOwner = new TestOwner(0L);
        final TestOwner heldOwner = new TestOwner(500L);
        heldOwner.isHeld = true;
        final TestOwner sharedOwner = new TestOwner(32L).share(0x1000L, 128L);

        Assert.assertEquals(0L, tally.add(zeroOwner, 1));
        Assert.assertEquals(0L, tally.add(heldOwner, 1));
        Assert.assertEquals(160L, tally.add(sharedOwner, 1));
        // 1_024 transient + zeroOwner + heldOwner + sharedOwner + 1 shared page (0x1000L) = 1_028 active entries.
        Assert.assertEquals(1_028, tally.getActiveEntryCount());
        Assert.assertTrue(tally.hasZeroCapacity());

        // Remove all 1,024 transient owners: active entry count must shrink to the 4 live entries
        // (zeroOwner, heldOwner, sharedOwner, and its shared page 0x1000L).
        tally.remove(transientOwners);
        Assert.assertEquals(4, tally.getActiveEntryCount());
        Assert.assertEquals(160L, tally.getCapacity());
        Assert.assertEquals(660L, tally.getTotalCapacity());
        Assert.assertEquals(500L, tally.getHeldBytes(1));

        // moveTag scans only live entries and retags normal, shared-page, held, and zero-capacity owners.
        Assert.assertEquals(160L, tally.moveTag(1, 2));
        Assert.assertEquals(500L, tally.moveTag(~1, ~2));
        Assert.assertEquals(0L, tally.getHeldBytes(1));
        Assert.assertEquals(500L, tally.getHeldBytes(2));

        final ObjList<BufferOwner> remaining = new ObjList<>(3);
        remaining.add(zeroOwner);
        remaining.add(heldOwner);
        remaining.add(sharedOwner);
        final LongList freed = tally.remove(remaining);
        final LongList expectedFreed = new LongList();
        expectedFreed.add(2L, 0L);
        expectedFreed.add(~2L, 500L);
        expectedFreed.add(2L, 32L);
        expectedFreed.add(2L, 128L);
        Assert.assertEquals(expectedFreed, freed);
        Assert.assertEquals(0, tally.getActiveEntryCount());
        Assert.assertEquals(0L, tally.getCapacity());
        Assert.assertEquals(0L, tally.getTotalCapacity());

        // Re-adding an earlier removed owner reuses its map slot and restores active tracking.
        final BufferOwner reused = transientOwners.getQuick(0);
        Assert.assertEquals(16L, tally.add(reused, 7));
        Assert.assertEquals(1, tally.getActiveEntryCount());
        Assert.assertEquals(16L, tally.moveTag(7, 8));

        // clear() resets active entries and zero-capacity state cleanly (as invoked on gather release).
        tally.clear();
        Assert.assertEquals(0, tally.getActiveEntryCount());
        Assert.assertFalse(tally.hasZeroCapacity());
        Assert.assertEquals(0L, tally.getCapacity());
        Assert.assertEquals(0L, tally.getTotalCapacity());
    }

    @Test(timeout = 30_000)
    public void testQueryBudgetDecodePageUnitDecayOverflowAndDecodeWaitCancel() throws Exception {
        assertMemoryLeak(() -> {
            // 1. decodePageUnit decays after an oversized row group releases, restoring multi-driver parallelism,
            //    while ignoring refused huge requests.
            try (MemoryTracker tracker = newLimitedTracker(2_000L)) {
                final QueryBudget budget = tracker.getBudget();
                final QueryBudget.Handle head = new QueryBudget.Handle(QueryBudget.Kind.DECODE_DRIVER);
                final QueryBudget.Handle d1 = new QueryBudget.Handle(QueryBudget.Kind.DECODE_DRIVER);
                final QueryBudget.Handle d2 = new QueryBudget.Handle(QueryBudget.Kind.DECODE_DRIVER);
                budget.register(head);
                budget.register(d1);
                budget.register(d2);
                try {
                    // Decode share is half of 2_000 = 1_000. Head takes oversized 900 -> decodePageUnit = 900.
                    Assert.assertTrue(budget.reserveDecodePages(head, 900L, true, false, true, null));
                    // Refused normal and huge requests must neither admit nor inflate decodePageUnit.
                    Assert.assertFalse(budget.reserveDecodePages(d1, 100L, false, false, true, null));
                    Assert.assertFalse(budget.reserveDecodePages(d2, 100_000L, false, false, true, null));
                    budget.releaseDecodePages(head, 900L);

                    // Subsequent small 100-byte reservations decay decodePageUnit: 900 -> 500 -> 300.
                    Assert.assertTrue(budget.reserveDecodePages(d1, 100L, false, false, true, null));
                    budget.releaseDecodePages(d1, 100L);
                    Assert.assertTrue(budget.reserveDecodePages(d1, 100L, false, false, true, null));

                    // With decodePageUnit decayed to 300, d2 (non-head, non-sole) now fits alongside d1:
                    // 100 (d1) + 100 (d2) + 300 (unit) = 500 <= 1_000.
                    Assert.assertTrue(
                            "expected second driver to be admitted after decodePageUnit decayed",
                            budget.reserveDecodePages(d2, 100L, false, false, true, null)
                    );
                    budget.releaseDecodePages(d2, 100L);
                    budget.releaseDecodePages(d1, 100L);
                } finally {
                    budget.unregister(d2);
                    budget.unregister(d1);
                    budget.unregister(head);
                }
            }

            // 2. canPoolBatches guards (writers + 1) * getBatchShare() against signed long overflow.
            try (MemoryTracker hugeTracker = newLimitedTracker(Long.MAX_VALUE / 2)) {
                final QueryBudget budget = hugeTracker.getBudget();
                final QueryBudget.Handle writers = new QueryBudget.Handle(QueryBudget.Kind.BATCH_WRITERS).withWriters(1);
                budget.register(writers);
                try {
                    Assert.assertTrue(budget.canPoolBatches(1_024L, Integer.MAX_VALUE));
                    Assert.assertFalse(budget.canPoolBatches(Long.MAX_VALUE, 2));
                } finally {
                    budget.unregister(writers);
                }
            }

            // 3. cancelDecodeCapacityWait clears only the decode-wait kind while preserving gather-ahead wait.
            try (MemoryTracker tracker = newLimitedTracker(4_000L)) {
                final QueryBudget budget = tracker.getBudget();
                final QueryBudget.Handle gather = new QueryBudget.Handle(QueryBudget.Kind.GATHER);
                final QueryBudget.Handle head = new QueryBudget.Handle(QueryBudget.Kind.DECODE_DRIVER);
                final QueryBudget.Handle driver = new QueryBudget.Handle(QueryBudget.Kind.DECODE_DRIVER);
                final AtomicInteger wakeCalls = new AtomicInteger();
                final QueryBudget.CapacityWaiter sharedWaiter = () -> {
                    wakeCalls.incrementAndGet();
                    return false;
                };
                budget.register(gather);
                budget.register(head);
                budget.register(driver);
                try {
                    // Fill gather-ahead share (1_000) and decode share (2_000) so sharedWaiter registers both kinds.
                    Assert.assertEquals(900L, budget.reserveGatherAhead(gather, 900L, 900L, 0L, null));
                    Assert.assertEquals(-1L, budget.reserveGatherAhead(gather, 500L, 500L, 0L, sharedWaiter));
                    Assert.assertTrue(budget.reserveDecodePages(head, 1_800L, true, false, true, null));
                    Assert.assertFalse(budget.reserveDecodePages(driver, 500L, false, false, true, sharedWaiter));
                    Assert.assertTrue(budget.hasDecodePageWaiters());

                    // Cancel only decode wait: hasDecodePageWaiters becomes false, gather-ahead waiter survives.
                    budget.cancelDecodeCapacityWait(sharedWaiter);
                    Assert.assertFalse(budget.hasDecodePageWaiters());

                    Assert.assertTrue(budget.changeGatherAhead(gather, -900L));
                    budget.wakeCapacityWaiters();
                    Assert.assertEquals(1, wakeCalls.get());

                    budget.releaseDecodePages(head, 1_800L);
                } finally {
                    budget.cancelCapacityWait(sharedWaiter);
                    budget.unregister(driver);
                    budget.unregister(head);
                    budget.unregister(gather);
                }
            }

            // 4. canAdmitDecodePages mirrors isWithinDecodeShare when isMeasured && wanted > decodePageUnit.
            try (MemoryTracker tracker = newLimitedTracker(2_000L)) {
                final QueryBudget budget = tracker.getBudget();
                final QueryBudget.Handle head = new QueryBudget.Handle(QueryBudget.Kind.DECODE_DRIVER);
                final QueryBudget.Handle waiter = new QueryBudget.Handle(QueryBudget.Kind.DECODE_DRIVER);
                budget.register(head);
                budget.register(waiter);
                try {
                    // Decode share is half of 2_000 = 1_000. Head takes 100 -> decodePageUnit = 100, decodePageBytes = 100.
                    Assert.assertTrue(budget.reserveDecodePages(head, 100L, true, false, true, null));
                    // For wanted = 500 (> decodePageUnit = 100), effective unit = 500 -> remaining = 1_000 - 500 - 100 = 400 < 500.
                    Assert.assertFalse(budget.canAdmitDecodePages(500L, true, true));
                    Assert.assertFalse(budget.reserveDecodePages(waiter, 500L, false, true, true, null));
                    // For wanted = 450, effective unit = 450 -> remaining = 1_000 - 450 - 100 = 450 >= 450 -> admitted.
                    Assert.assertTrue(budget.canAdmitDecodePages(450L, true, true));
                    Assert.assertTrue(budget.reserveDecodePages(waiter, 450L, false, true, true, null));
                    budget.releaseDecodePages(waiter, 450L);
                    budget.releaseDecodePages(head, 100L);
                } finally {
                    budget.unregister(waiter);
                    budget.unregister(head);
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testQueryBudgetWakeAndEvictExceptionResilienceAndCoalescedPass() throws Exception {
        assertMemoryLeak(() -> {
            try (MemoryTracker tracker = newLimitedTracker(16_000L)) {
                final QueryBudget budget = tracker.getBudget();
                final QueryBudget.Handle gather = new QueryBudget.Handle(QueryBudget.Kind.GATHER);
                final QueryBudget.Handle head = new QueryBudget.Handle(QueryBudget.Kind.DECODE_DRIVER);
                final QueryBudget.Handle driver = new QueryBudget.Handle(QueryBudget.Kind.DECODE_DRIVER);
                budget.register(gather);
                budget.register(head);
                budget.register(driver);

                final AtomicInteger w0Calls = new AtomicInteger();
                final AtomicInteger w1Calls = new AtomicInteger();
                final AtomicInteger w2Calls = new AtomicInteger();
                final QueryBudget.CapacityWaiter w0 = () -> {
                    if (w0Calls.incrementAndGet() == 1) {
                        // Request a coalesced pass while throwing on the first waiter.
                        budget.wakeCapacityWaiters();
                        throw new RuntimeException("w0-boom");
                    }
                    return true;
                };
                final QueryBudget.CapacityWaiter w1 = () -> w1Calls.incrementAndGet() < 2;
                final QueryBudget.CapacityWaiter w2 = () -> {
                    if (w2Calls.incrementAndGet() == 1) {
                        throw new IllegalStateException("w2-boom");
                    }
                    return false;
                };

                final AtomicInteger e0Calls = new AtomicInteger();
                final AtomicInteger e1Calls = new AtomicInteger();
                final AtomicInteger e2Calls = new AtomicInteger();
                final QueryBudget.Handle ev0 = new QueryBudget.Handle(QueryBudget.Kind.PAGE_EVICTOR, () -> {
                    if (e0Calls.incrementAndGet() == 1) {
                        budget.evictParkedPages();
                        throw new RuntimeException("e0-boom");
                    }
                });
                final QueryBudget.Handle ev1 = new QueryBudget.Handle(QueryBudget.Kind.PAGE_EVICTOR, e1Calls::incrementAndGet);
                final QueryBudget.Handle ev2 = new QueryBudget.Handle(QueryBudget.Kind.PAGE_EVICTOR, () -> {
                    if (e2Calls.incrementAndGet() == 1) {
                        throw new IllegalStateException("e2-boom");
                    }
                });
                budget.register(ev0);
                budget.register(ev1);
                budget.register(ev2);

                try {
                    // 1. wakeCapacityWaiters(): throwing w0 must not starve w1/w2 or drop coalesced pass.
                    Assert.assertEquals(3_500L, budget.reserveGatherAhead(gather, 3_500L, 3_500L, 0L, null));
                    Assert.assertEquals(-1L, budget.reserveGatherAhead(gather, 2_000L, 2_000L, 0L, w0));
                    Assert.assertEquals(-1L, budget.reserveGatherAhead(gather, 2_000L, 2_000L, 0L, w1));
                    Assert.assertEquals(-1L, budget.reserveGatherAhead(gather, 2_000L, 2_000L, 0L, w2));

                    try {
                        budget.wakeCapacityWaiters();
                        Assert.fail("expected folded exception from wakeCapacityWaiters()");
                    } catch (RuntimeException expected) {
                        Assert.assertEquals("w0-boom", expected.getMessage());
                        Assert.assertEquals(1, expected.getSuppressed().length);
                        Assert.assertEquals("w2-boom", expected.getSuppressed()[0].getMessage());
                    }
                    // Both initial and coalesced passes must have completed before isWaking cleared.
                    Assert.assertEquals(2, w0Calls.get());
                    Assert.assertEquals(2, w1Calls.get());
                    Assert.assertEquals(2, w2Calls.get());

                    // Subsequent wake still works (isWaking properly cleared).
                    budget.wakeCapacityWaiters();
                    Assert.assertEquals(3, w0Calls.get());
                    Assert.assertEquals(2, w1Calls.get());
                    Assert.assertEquals(2, w2Calls.get());

                    budget.cancelCapacityWait(w0);
                    budget.changeGatherAhead(gather, -3_500L);

                    // 2. evictParkedPages(): throwing ev0 must not starve ev1/ev2 or drop coalesced pass.
                    final QueryBudget.CapacityWaiter decodeWaiter = () -> true;
                    Assert.assertTrue(budget.reserveDecodePages(head, 7_000L, true, false, true, null));
                    Assert.assertFalse(budget.reserveDecodePages(driver, 2_000L, false, false, true, decodeWaiter));
                    Assert.assertTrue(budget.hasDecodePageWaiters());

                    try {
                        budget.evictParkedPages();
                        Assert.fail("expected folded exception from evictParkedPages()");
                    } catch (RuntimeException expected) {
                        Assert.assertEquals("e0-boom", expected.getMessage());
                        Assert.assertEquals(1, expected.getSuppressed().length);
                        Assert.assertEquals("e2-boom", expected.getSuppressed()[0].getMessage());
                    }
                    Assert.assertEquals(2, e0Calls.get());
                    Assert.assertEquals(2, e1Calls.get());
                    Assert.assertEquals(2, e2Calls.get());

                    // Subsequent eviction runs cleanly (isEvicting properly cleared).
                    budget.evictParkedPages();
                    Assert.assertEquals(3, e0Calls.get());
                    Assert.assertEquals(3, e1Calls.get());
                    Assert.assertEquals(3, e2Calls.get());

                    budget.cancelCapacityWait(decodeWaiter);
                    budget.releaseDecodePages(head, 7_000L);
                } finally {
                    budget.unregister(ev2);
                    budget.unregister(ev1);
                    budget.unregister(ev0);
                    budget.unregister(driver);
                    budget.unregister(head);
                    budget.unregister(gather);
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testReadSizesZeroByteSliceDecayAndSlicedInputZeroRowBatch() throws Exception {
        assertMemoryLeak(() -> {
            // 1. ReadSizes preserves remembered row width across zero-byte slices with 1/2 decay
            //    instead of jumping straight back to BATCH_ROW_COUNT.
            final SlicedInput sliced = new SlicedInput();
            sliced.open(null);
            final BatchView batch = new BatchView(1, BatchRuntime.BATCH_ROW_COUNT);
            try {
                batch.setRowCount(64);
                final long byteLimit = 100_000L;

                // Slice 1 (unsized first read): write 100 KB per row.
                final BatchView s1 = sliced.ofForTesting(batch, byteLimit, -1L, BatchRuntime.BATCH_ROW_COUNT);
                Assert.assertTrue(s1.getRowCount() > 0);
                sliced.addForTesting((long) s1.getRowCount() * 100_000L);
                Assert.assertTrue(sliced.nextForTesting(batch));

                // Slice 2 (sized to 100 KB/row -> 1 row): simulate NULL/filtered 0-byte output.
                final BatchView s2 = sliced.ofForTesting(batch, byteLimit, -1L, BatchRuntime.BATCH_ROW_COUNT);
                Assert.assertEquals(1, s2.getRowCount());
                Assert.assertEquals(1, sliced.getMaxRowsForTesting());
                sliced.addForTesting(0L);
                Assert.assertTrue(sliced.nextForTesting(batch));

                // Slice 3: lastRowBytes decays 100_000 -> 50_000, so maxRows = 2 (NOT 1024!).
                final BatchView s3 = sliced.ofForTesting(batch, byteLimit, -1L, BatchRuntime.BATCH_ROW_COUNT);
                Assert.assertEquals(2, s3.getRowCount());
                Assert.assertEquals(2, sliced.getMaxRowsForTesting());
                sliced.addForTesting(0L);
                Assert.assertTrue(sliced.nextForTesting(batch));

                // Slice 4: second zero-byte slice decays 50_000 -> 25_000, so maxRows = 4.
                final BatchView s4 = sliced.ofForTesting(batch, byteLimit, -1L, BatchRuntime.BATCH_ROW_COUNT);
                Assert.assertEquals(4, s4.getRowCount());
                Assert.assertEquals(4, sliced.getMaxRowsForTesting());

                // clear() forgets remembered width and resets maxRows default cleanly.
                sliced.clear();
                Assert.assertEquals(BatchRuntime.BATCH_ROW_COUNT, sliced.getMaxRowsForTesting());
            } finally {
                batch.close();
            }

            // 2. 0-row batch (e.g. rowError batch) must never poison SlicedInput.getMaxRows() or BatchView.pooledRowLimit to 0.
            final SlicedInput fresh = new SlicedInput();
            fresh.open(null);
            Assert.assertEquals(BatchRuntime.BATCH_ROW_COUNT, fresh.getMaxRowsForTesting());
            final BufferPool pool = new BufferPool();
            pool.open((MemoryTracker) null);
            final BatchView empty = new BatchView(1, BatchRuntime.BATCH_ROW_COUNT);
            final BatchView pooled = new BatchView(1, BatchRuntime.BATCH_ROW_COUNT, pool);
            try {
                empty.setRowCount(0);
                final BatchView out = fresh.ofForTesting(empty, 65_536L, -1L, BatchRuntime.BATCH_ROW_COUNT);
                Assert.assertSame(empty, out);
                Assert.assertEquals(BatchRuntime.BATCH_ROW_COUNT, fresh.getMaxRowsForTesting());

                pooled.limitPooledRowsForTesting(0);
                Assert.assertEquals(1, pooled.getPooledRowLimitForTesting());
                pooled.limitPooledRowsForTesting(-10);
                Assert.assertEquals(1, pooled.getPooledRowLimitForTesting());
            } finally {
                pooled.close();
                empty.close();
                Assert.assertNull(pool.release(null));
            }
        });
    }

    @Test(timeout = 30_000)
    public void testSegmentSchedulerConcurrentVisitedIsolationAndCleanupFailurePropagation() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Concurrent multi-thread DAG traversals on a shared SegmentScheduler use isolated fiber-local visited sets.
            final RuntimeFilter rf0 = new RuntimeFilter(RuntimeFilterSpec.forTesting("rf#audit0", ColumnType.INT), null);
            final RuntimeFilter rf1 = new RuntimeFilter(RuntimeFilterSpec.forTesting("rf#audit1", ColumnType.INT), null);
            final RuntimeFilter rf2 = new RuntimeFilter(RuntimeFilterSpec.forTesting("rf#audit2", ColumnType.INT), null);
            try {
                final SegmentScheduler sharedLeaf = new SegmentScheduler();
                sharedLeaf.add(new FilterNodePrep(rf0, rf2, null), 0);
                sharedLeaf.add(new FilterNodePrep(rf1, rf0, null), 1);

                final SegmentScheduler root = new SegmentScheduler();
                root.add(new FilterNodePrep(rf2, rf1, sharedLeaf), 0);
                root.add(new FilterNodePrep(null, rf0, sharedLeaf), 1);

                final int threads = 4;
                final int iterations = 500;
                final CyclicBarrier startBarrier = new CyclicBarrier(threads);
                final AtomicReference<Throwable> failure = new AtomicReference<>();
                final ObjList<Thread> workers = new ObjList<>(threads);
                for (int t = 0; t < threads; t++) {
                    final Thread worker = new Thread(() -> {
                        final ObjList<RuntimeFilter> produced = new ObjList<>(4);
                        final ObjList<RuntimeFilter> candidates = new ObjList<>(1);
                        candidates.add(rf0);
                        try {
                            startBarrier.await(20, TimeUnit.SECONDS);
                            for (int i = 0; i < iterations; i++) {
                                produced.clear();
                                root.collectUnbuiltProducedFiltersForTesting(produced);
                                // Diamond sharedLeaf must be visited once per traversal -> 3 distinct unbuilt filters.
                                Assert.assertEquals(3, produced.size());
                                Assert.assertTrue(root.hasUnreadyRuntimeFilterForTesting(candidates));
                            }
                        } catch (Throwable th) {
                            failure.compareAndSet(null, th);
                        }
                    }, "audit-sched-" + t);
                    workers.add(worker);
                    worker.start();
                }
                for (int t = 0; t < threads; t++) {
                    workers.getQuick(t).join(20_000);
                }
                if (failure.get() != null) {
                    throw new AssertionError("concurrent SegmentScheduler traversal failed", failure.get());
                }
            } finally {
                Misc.free(rf0);
                Misc.free(rf1);
                Misc.free(rf2);
            }

            // 2. Run.resume() stops sibling WAITING preparations via stopBefore() and propagates cleanup failures.
            final AtomicInteger waitClosed = new AtomicInteger();
            final AtomicInteger stopCalled = new AtomicInteger();
            final SegmentScheduler scheduler = new SegmentScheduler();
            scheduler.add(new SegmentPreparation() {
                @Override
                public boolean canOverlap() {
                    return true;
                }

                @Override
                public boolean isPassable() {
                    return true;
                }

                @Override
                public boolean prepare(Host host) {
                    final TaskWait.Sink sink = TaskWait.current();
                    Assert.assertNotNull(sink);
                    sink.accept(new TaskWait() {
                        @Override
                        public void arm(Runnable wake) {
                        }

                        @Override
                        public void close() {
                            waitClosed.incrementAndGet();
                        }

                        @Override
                        public int getReason() {
                            return FiberWaitCoordinator.REASON_NONE;
                        }
                    });
                    throw QueryPendingException.INSTANCE;
                }

                @Override
                public void stop() {
                    stopCalled.incrementAndGet();
                    throw new IllegalStateException("stop-cleanup-boom");
                }
            }, 0);
            scheduler.add(new SegmentPreparation() {
                @Override
                public boolean canOverlap() {
                    return true;
                }

                @Override
                public boolean prepare(Host host) {
                    throw new RuntimeException("primary-prep-boom");
                }
            }, 1);

            final SegmentPreparation.Host host = new SegmentPreparation.Host() {
                @Override
                public boolean canPrepareAhead() {
                    return false;
                }

                @Override
                public int getActiveDriverCount() {
                    return 1;
                }

                @Override
                public @Nullable MorselScan getDriverScan() {
                    return null;
                }

                @Override
                public void useOneDriver() {
                }

                @Override
                public void useOwner() {
                }
            };
            try {
                try (BatchOpen open = new BatchOpen(sqlExecutionContext)) {
                    BatchTestHooks.openSegmentScheduler(scheduler, open);
                    open.finish();
                }
                try {
                    BatchTestHooks.runSegmentScheduler(scheduler, host);
                    Assert.fail("expected primary failure from SegmentScheduler.run()");
                } catch (RuntimeException expected) {
                    Assert.assertEquals("primary-prep-boom", expected.getMessage());
                    Assert.assertEquals(1, waitClosed.get());
                    Assert.assertEquals(1, stopCalled.get());
                    Assert.assertEquals(1, expected.getSuppressed().length);
                    Assert.assertEquals("stop-cleanup-boom", expected.getSuppressed()[0].getMessage());
                }
            } finally {
                CairoException.rethrowCleanupFailure(BatchTestHooks.releaseSegmentScheduler(scheduler, null));
            }
        });
    }

    private static void assertLocalCacheOutputsCap(BufferPool pool) {
        final int smallRows = 1_024;
        final int largeRows = 200_000;
        final long dataBytes = (long) largeRows * Long.BYTES;
        final long allocator = Unsafe.getNativeAllocator(MemoryTag.NATIVE_DEFAULT, null);
        final long dataAddr = Unsafe.calloc(dataBytes, MemoryTag.NATIVE_DEFAULT);
        final long colDesc = Unsafe.calloc(NativeExpressions.COLUMN_DESC_SIZE, MemoryTag.NATIVE_DEFAULT);
        long program = 0;
        long state = 0;
        NativeOutputs smallRowsOut = null;
        NativeOutputs smallValuesOut = null;
        NativeOutputs largeValuesOut = null;
        try (NativeProgramWriter writer = new NativeProgramWriter()) {
            final ColumnView colView = new ColumnView();
            colView.of(ColumnView.LAYOUT_FIXED, dataAddr, dataBytes, 0, 0, null);
            colView.mapIdentity(0);
            colView.describe(colDesc, ColumnType.LONG);

            writer.argument(writer.column(0, ColumnType.LONG), ColumnType.LONG);
            writer.argument(writer.constant(ColumnType.LONG, 1L, 0), ColumnType.LONG);
            writer.root(writer.call("ADD_LONG", 0, ColumnType.LONG, 2));
            program = NativeExpressions.createProgram(allocator, writer.program(), writer.size());
            state = NativeExpressions.createState(program, allocator);

            smallRowsOut = pool.takeOutputs(NativeOutputs.Kind.ROWS);
            Assert.assertNotEquals(0L, smallRowsOut.getAddress());
            Assert.assertTrue(smallRowsOut.getCapacity() <= (1L << 20));
            final NativeOutputs rowsToTest = smallRowsOut;
            smallRowsOut = null;
            Assert.assertTrue(BufferPool.localCacheAcceptsOutputsForTesting(rowsToTest));

            smallValuesOut = pool.takeOutputs(NativeOutputs.Kind.VALUES);
            evaluateInto(state, smallValuesOut.getAddress(), colDesc, smallRows);
            Assert.assertTrue(smallValuesOut.getCapacity() > 0L && smallValuesOut.getCapacity() <= (1L << 20));
            final NativeOutputs smallValToTest = smallValuesOut;
            smallValuesOut = null;
            Assert.assertTrue(BufferPool.localCacheAcceptsOutputsForTesting(smallValToTest));

            largeValuesOut = pool.takeOutputs(NativeOutputs.Kind.VALUES);
            evaluateInto(state, largeValuesOut.getAddress(), colDesc, largeRows);
            Assert.assertTrue(largeValuesOut.getCapacity() > (1L << 20));
            final NativeOutputs largeValToTest = largeValuesOut;
            largeValuesOut = null;
            Assert.assertFalse(BufferPool.localCacheAcceptsOutputsForTesting(largeValToTest));
        } finally {
            if (largeValuesOut != null) {
                CairoException.rethrowCleanupFailure(largeValuesOut.allocation.release(null));
            }
            if (smallValuesOut != null) {
                CairoException.rethrowCleanupFailure(smallValuesOut.allocation.release(null));
            }
            if (smallRowsOut != null) {
                CairoException.rethrowCleanupFailure(smallRowsOut.allocation.release(null));
            }
            if (state != 0) {
                NativeExpressions.destroyState(state);
            }
            if (program != 0) {
                NativeExpressions.destroyProgram(program);
            }
            Unsafe.free(colDesc, NativeExpressions.COLUMN_DESC_SIZE, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(dataAddr, dataBytes, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private static void evaluateInto(long state, long outputsAddr, long colDesc, int rows) {
        NativeExpressions.open(state);
        long result = -1;
        while (result < 0) {
            result = NativeExpressions.evaluate(state, outputsAddr, colDesc, 1, rows, (int) ~result, true, 0);
        }
        Assert.assertEquals(rows, result);
    }

    private static void assertOnWorkers(int workers, WorkerAction action) throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("batch-runtime-audit", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, action::run, configuration, LOG);
        });
    }

    private static MemoryTracker newLimitedTracker(long limitBytes) {
        return new MemoryTracker() {
            {
                Unsafe.putLongVolatile(nativeAddress() + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET, limitBytes);
            }

            @Override
            public void close() {
                if (nativeAddress() != 0) {
                    destroyNativeBlock();
                }
            }

            @Override
            public long getQueryId() {
                return 0;
            }

            @Override
            public MemoryTrackerWorkload getWorkload() {
                return MemoryTrackerWorkload.QUERY;
            }
        };
    }

    private static GenericRecordMetadata newSingleLongMetadata() {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("x", ColumnType.LONG));
        return metadata;
    }

    private static String runQuery(SqlCompiler compiler, SqlExecutionContext context, QueryEngine engine, String sql) throws SqlException {
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(engine);
        try (
                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(context)
        ) {
            final StringSink sink = new StringSink();
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
            return sink.toString();
        } finally {
            context.setQueryEngine(prev);
        }
    }

    @FunctionalInterface
    private interface WorkerAction {
        void run(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context) throws Exception;
    }

    private static final class FilterNodePrep implements SegmentPreparation {
        private final @Nullable SegmentScheduler child;
        private final @Nullable RuntimeFilter consumed;
        private final @Nullable RuntimeFilter produced;

        private FilterNodePrep(
                @Nullable RuntimeFilter produced,
                @Nullable RuntimeFilter consumed,
                @Nullable SegmentScheduler child
        ) {
            this.produced = produced;
            this.consumed = consumed;
            this.child = child;
        }

        @Override
        public void collectUnbuiltProducedFilters(ObjList<RuntimeFilter> out) {
            if (produced != null && produced.isUnbuilt()) {
                out.add(produced);
            }
            if (child != null) {
                child.collectUnbuiltProducedFiltersForTesting(out);
            }
        }

        @Override
        public boolean hasUnreadyRuntimeFilter(ObjList<RuntimeFilter> candidates) {
            if (consumed != null && consumed.isUnbuilt() && RuntimeFilter.contains(candidates, consumed)) {
                return true;
            }
            return child != null && child.hasUnreadyRuntimeFilterForTesting(candidates);
        }

        @Override
        public boolean prepare(Host host) {
            return true;
        }
    }

    private static final class TestOwner extends BufferOwner {
        private final LongList pages = new LongList();
        private boolean isHeld;
        private final long own;

        private TestOwner(long own) {
            this.own = own;
        }

        @Override
        public long getCapacity() {
            long capacity = own;
            for (int i = 0, n = pages.size(); i < n; i += 2) {
                capacity += pages.getQuick(i + 1);
            }
            return capacity;
        }

        @Override
        protected @Nullable Throwable free(@Nullable Throwable failure) {
            return failure;
        }

        @Override
        protected @Nullable MemoryTracker getMemoryTracker() {
            return null;
        }

        @Override
        protected LongList getSharedPages() {
            return pages;
        }

        @Override
        protected boolean isHeldByDriver() {
            return isHeld;
        }

        private TestOwner share(long address, long capacity) {
            pages.add(address, capacity);
            return this;
        }
    }
}
