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

package io.questdb.griffin.batch;

import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableReaderSnapshot;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.agg.BatchAggregateCompiler;
import io.questdb.griffin.batch.expr.NativeExpression;
import io.questdb.griffin.batch.expr.NativeRun;
import io.questdb.griffin.batch.scan.DictionaryConjuncts;
import io.questdb.griffin.batch.scan.MorselSource;
import io.questdb.griffin.batch.scan.PhysicalScan;
import io.questdb.griffin.batch.scan.ReadPathPolicy;
import io.questdb.griffin.batch.scan.ScanTestHooks;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.griffin.batch.sort.PhysicalMerge;
import io.questdb.griffin.batch.window.LiveViewWindowKernels;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.FiberLocal;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.IntConsumer;
import java.util.function.IntSupplier;
import java.util.function.LongConsumer;

/**
 * The test hooks of the batch engine of one {@link io.questdb.cairo.CairoEngine}, which tests set to observe the work
 * of its generations and executions or to order it: each is null, or off, until a test sets it, and the test removes it
 * again. Code on a data path, a driver's page wait, the copies of retained rows and the pending injection, reads its
 * hook once as its execution opens, so such a hook applies to the executions that open after the test set it; the rest
 * read theirs at the event. The waits of an ordered gather read theirs as the gather opens for an execution as well.
 */
public final class BatchTestHooks {
    /**
     * The stage {@link PendingInjection#beforeStep} receives before a step of a cursor's open.
     */
    public static final int OPEN_STEP = Integer.MIN_VALUE;
    private static final FiberLocal<MetricsSlot> ACTIVE_METRICS = new FiberLocal<>(MetricsSlot::new);
    private static final AtomicInteger ACTIVE_METRICS_COUNT = new AtomicInteger();

    private volatile @Nullable CompileObserver compileObserver;
    private volatile @Nullable IntConsumer gatherWaitObserver;
    private volatile @Nullable LongConsumer groupBypassObserver;
    private volatile boolean isDictionaryFilterDeclined;
    private volatile boolean isGroupMergeFusionDeclined;
    private volatile boolean isGroupPushFusionDeclined;
    private volatile boolean isIntervalTemplateDeclined;
    private volatile boolean isLaneOrderReversed;
    private volatile boolean isParallelMergeDeclined;
    private volatile boolean isRuntimeFilterAdaptiveBypassDisabled;
    private volatile boolean isSmallDataShared;
    private volatile boolean isStageRunDeclined;
    private volatile boolean isStreamedWindowSplit;
    private volatile @Nullable MergeObserver mergeObserver;
    private volatile int morselRows = TableScan.MORSEL_ROW_LIMIT;
    private volatile @Nullable Runnable nativeStepObserver;
    private volatile @Nullable Runnable pageWaitObserver;
    private volatile @Nullable PendingInjection pendingInjection;
    private volatile int plannedDrivers;
    private volatile @Nullable Runnable readAheadObserver;
    private volatile int readerBatchLimit;
    private volatile @Nullable LongConsumer retainedCopyObserver;
    private volatile @Nullable LongConsumer runtimeFilterAdaptiveBypassObserver;
    private volatile int runtimeFilterSampleBatches;
    private volatile long runtimeFilterSampleRows;
    private volatile @Nullable Runnable sharedWorkWaitObserver;
    private volatile @Nullable Runnable stopWaitObserver;
    private volatile @Nullable IntConsumer textSlotZeroCopyObserver;
    private volatile long unpartitionedWindowParallelRows;

    @TestOnly
    public static void armReadyDriverWait(DriverSegment segment, int driverIndex, TaskWait wait) {
        final BatchDriver driver = segment.getDriverForTesting(driverIndex);
        driver.renewTask();
        final QueryTaskGroup.Task task = driver.getTask();
        if (!task.tryClaim(QueryTaskGroup.Task.IDLE)) {
            throw new AssertionError("expected IDLE -> RUNNING claim");
        }
        ((TaskWait.Sink) task).accept(wait);
        task.leave(QueryTaskGroup.Task.READY);
    }

    @TestOnly
    public static ChainTraits chainTraitsOf(ObjList<BatchOperator> operators, int stageCount) {
        return ChainTraits.ofOperators(operators, stageCount);
    }

    @TestOnly
    public static int claimDriverMorsel(DriverSegment segment, int driverIndex, int maxRows) {
        return segment.scheduler().claim(segment.getDriverForTesting(driverIndex), maxRows);
    }

    @TestOnly
    public static @Nullable MemoryTracker columnMemoryTracker(ColumnBuffer column) {
        return column.getMemoryTracker();
    }

    @TestOnly
    public static void completeScheduler(DriverSegment segment, int consumed, ObjList<BatchDriver> wakeups) {
        segment.scheduler().complete(consumed, wakeups);
    }

    @TestOnly
    public static ChainTraits emptyChainTraits() {
        return ChainTraits.ofOperators(new ObjList<>(), 0);
    }

    @TestOnly
    public static void endSchedulerInput(DriverSegment segment) {
        segment.scheduler().endInput();
    }

    @TestOnly
    public static void endSchedulerInput(DriverSegment segment, int ordinal) {
        segment.scheduler().endInput(ordinal);
    }

    @TestOnly
    public static @Nullable HeldWork enterHeldWork(@Nullable HeldWork next) {
        return HeldWork.enter(next);
    }

    @TestOnly
    public static void evictDriverInPlace(DriverSegment segment, int driverIndex) {
        segment.getDriverForTesting(driverIndex).evictParkedPagesInPlace(segment.getTask(driverIndex));
    }

    @TestOnly
    public static @Nullable TableReaderSnapshot extractFrameSnapshot(RecordCursorFactory factory) {
        final BatchRecordCursorFactory batchFactory = (BatchRecordCursorFactory) factory.getBaseFactory();
        return batchFactory.firstExecution.getPipeline().getFrameScan().getSnapshot();
    }

    @TestOnly
    public static BatchPipeline extractRootPipeline(RecordCursorFactory factory) {
        final BatchRecordCursorFactory batchFactory = (BatchRecordCursorFactory) factory.getBaseFactory();
        return batchFactory.firstExecution.getPipeline();
    }

    @TestOnly
    public static TableScan extractTableScan(RecordCursorFactory tableFactory) {
        final RecordCursorFactory base = tableFactory.getBaseFactory();
        if (!(base instanceof BatchRecordCursorFactory batchFactory)) {
            throw new AssertionError("expected BatchRecordCursorFactory, got " + base.getClass().getName());
        }
        final TableScan scan = batchFactory.firstExecution.getPipeline().getFrameScan();
        if (scan == null) {
            throw new AssertionError("expected TableScan from BatchRecordCursorFactory");
        }
        return scan;
    }

    @TestOnly
    public static void failScheduler(DriverSegment segment, int ordinal, Throwable failure) {
        segment.scheduler().fail(ordinal, failure);
    }

    @TestOnly
    public static long getBaseWindowBytes(BatchDriver driver) {
        return driver.getBaseWindowBytes();
    }

    @TestOnly
    public static long getDeliveryDecodeWindowBytes(DriverSegment segment) {
        return segment.getDelivery().decodeWindowBytes();
    }

    @TestOnly
    public static QueryBudget.Handle getDriverPageAccount(BatchDriver driver) {
        return driver.getPageAccount();
    }

    @TestOnly
    public static long getProgressVersion(DriverSegment segment) {
        return segment.getProgressVersionForTesting();
    }

    @TestOnly
    public static int getSegmentClaimWindow(DriverSegment segment) {
        return segment.getDelivery().claimWindow();
    }

    @TestOnly
    public static int getSegmentClaimedCount(DriverSegment segment) {
        return segment.coordinator().getClaimedCount();
    }

    @TestOnly
    public static int getSegmentLaunchedDriverCount(DriverSegment segment) {
        return segment.getLaunchedDriverCount();
    }

    @TestOnly
    public static int getSegmentMorselRowLimit(DriverSegment segment) {
        return segment.getMorselRowLimit();
    }

    @TestOnly
    public static long getWarmByteLimit(BatchDriver driver) {
        return ScanTestHooks.getWarmByteLimit(driver.getSource());
    }

    @TestOnly
    public static boolean hasHandedInput(DriverSegment segment) {
        return segment.hasHandedInput();
    }

    @TestOnly
    public static boolean hasHeldWork(HeldWork held) {
        return held.hasHeld();
    }

    @TestOnly
    public static boolean hasPreparations(DriverSegment segment) {
        return segment.hasPreparations();
    }

    @TestOnly
    public static boolean hasSegmentDefect(DriverSegment segment) {
        return segment.hasDefect();
    }

    @TestOnly
    public static boolean hasSegmentWorkers(DriverSegment segment) {
        return segment.hasWorkers();
    }

    @TestOnly
    public static boolean isClaimExhaustedOutcome(int outcome) {
        return outcome == MorselScheduler.EXHAUSTED;
    }

    @TestOnly
    public static boolean isClaimWaitOutcome(int outcome) {
        return outcome == MorselScheduler.WAIT;
    }

    @TestOnly
    public static boolean isDriverTaskBusy(DriverSegment segment, int driverIndex) {
        return segment.getDriverForTesting(driverIndex).getTask().isBusy();
    }

    @TestOnly
    public static boolean isDriverTaskCancelled(DriverSegment segment, int driverIndex) {
        return segment.getDriverForTesting(driverIndex).getTask().isCancelled();
    }

    @TestOnly
    public static boolean isDriverTaskEnded(DriverSegment segment, int driverIndex) {
        return segment.getDriverForTesting(driverIndex).getTask().hasEnded();
    }

    @TestOnly
    public static boolean isFanOutInput(SegmentInput input) {
        return input instanceof FanOutInput;
    }

    @TestOnly
    public static boolean isLeading(DriverSegment segment) {
        return segment.isLeading();
    }

    /**
     * Whether column {@code col} of {@code record} holds a LONG-wide value at the record's row, which
     * {@link Record#getLong} reads within its data: a test that reads a column of a batch's row as a LONG, such as the
     * row's id, checks it here, as a narrower or variable-size column would read past its values. A record of legacy's
     * holds its values as its own getters read them.
     */
    @TestOnly
    public static boolean isLongWide(Record record, int col) {
        return !(record instanceof BatchRecord batchRecord) || batchRecord.isFixedWidth(col, 3);
    }

    @TestOnly
    public static boolean isOrderedGather(DriverSegment segment) {
        return segment.getDelivery() instanceof OrderedGather;
    }

    @TestOnly
    public static boolean isPoolOpen(DriverSegment segment) {
        return segment.isPoolOpen();
    }

    @TestOnly
    public static boolean isReusableOpenClosed(RecordCursorFactory factory) {
        final BatchRecordCursorFactory batchFactory = (BatchRecordCursorFactory) factory.getBaseFactory();
        return batchFactory.firstExecution.getReusableOpenForTesting().isClosedForTesting();
    }

    @TestOnly
    public static boolean isSamplingFilterRows(BatchDriver driver) {
        return driver.getSource() instanceof MorselSource source && source.isSamplingFilterRows();
    }

    @TestOnly
    public static boolean isSegmentAlone(DriverSegment segment) {
        return segment.isAlone();
    }

    @TestOnly
    public static boolean isSingleFrame(DriverSegment segment) {
        return segment.isSingleFrame();
    }

    @TestOnly
    public static boolean isStageOutputsOpen(BatchDriver driver) {
        return driver.isStageOutputsOpen();
    }

    @TestOnly
    public static boolean isStoragesOpen(BatchDriver driver) {
        return ScanTestHooks.isStoragesOpen(driver.getSource());
    }

    @TestOnly
    public static @Nullable Throwable letGoHeldWork(HeldWork held, @Nullable Throwable failure) {
        return held.letGo(failure);
    }

    @TestOnly
    public static void markColumnFailedReopen(ColumnBuffer column) {
        column.allocation.markFailedReopen();
    }

    @TestOnly
    public static void markSegmentStopped(DriverSegment segment) {
        segment.markStoppedForTesting();
    }

    @TestOnly
    public static long[] morselSchedulerFieldOffsets() {
        return new long[]{
                Unsafe.getFieldOffset(MorselSchedulerReadMostly.class, "end"),
                Unsafe.getFieldOffset(MorselSchedulerReadMostly.class, "hasInputEnded"),
                Unsafe.getFieldOffset(MorselSchedulerClaimHot.class, "isClaiming"),
                Unsafe.getFieldOffset(MorselSchedulerClaimHot.class, "pendingClaim"),
                Unsafe.getFieldOffset(MorselScheduler.class, "next")
        };
    }

    @TestOnly
    public static BufferLocalCacheAccess newBufferLocalCache() {
        final BufferPool.LocalCache cache = new BufferPool.LocalCache();
        return new BufferLocalCacheAccess() {
            @Override
            public @Nullable Throwable flush(@Nullable Throwable failure) {
                return cache.flush(failure);
            }

            @Override
            public void open(@Nullable MemoryTracker tracker) {
                cache.open(tracker);
            }

            @Override
            public @Nullable Throwable releaseColumn(ColumnBuffer column, @Nullable Throwable failure) {
                return cache.releaseColumn(column.allocation, failure);
            }

            @Override
            public @Nullable Throwable releaseOutputs(NativeOutputs outputs, @Nullable Throwable failure) {
                return cache.releaseOutputs(outputs.allocation, failure);
            }

            @Override
            public @Nullable ColumnBuffer takeColumn(int type) {
                return cache.takeColumn(type);
            }
        };
    }

    @TestOnly
    public static BatchSource newFilteredCursorBatchSource(RecordCursorFactory factory, IntList columnIndexes, Function filter) {
        return new CursorBatchSource(factory, columnIndexes, filter);
    }

    @TestOnly
    public static SegmentDelivery newGatherForStandaloneScheduler(boolean isOrdered, int writers, long aheadBytes, SegmentRows segRows) {
        final MorselScheduler scheduler = new MorselScheduler();
        final SegmentDelivery gather = isOrdered
                ? new OrderedGather(scheduler, false, writers, aheadBytes)
                : new ReadyGather(scheduler, true, writers);
        if (isOrdered) {
            ((OrderedGather) gather).reset(null, null, null);
        } else {
            ((ReadyGather) gather).open(null, writers, null);
        }
        scheduler.reset(gather, segRows);
        return gather;
    }

    @TestOnly
    public static BatchSource newGuardedSource(BatchSource filtered, BatchSource unfiltered) {
        return new GuardedSource(filtered, unfiltered, null, false);
    }

    @TestOnly
    public static BatchOperator newHandOut(HandedOutRows rows, int driverIndex, int driverCount) {
        return new HandOut(rows, driverIndex, driverCount);
    }

    @TestOnly
    public static SegmentDelivery newHeadlessDelivery(
            DriverSegment segment,
            BooleanSupplier canClaimAhead,
            IntSupplier claimWindow,
            int writerCount
    ) {
        return new SegmentDelivery.Headless(segment.scheduler(), false) {
            @Override
            public boolean canClaimAhead() {
                return canClaimAhead.getAsBoolean();
            }

            @Override
            public int claimWindow() {
                return claimWindow.getAsInt();
            }

            @Override
            public int getBatchWriterCount() {
                return writerCount;
            }

            @Override
            public boolean isArrivalFailure() {
                return false;
            }

            @Override
            public boolean isEnded() {
                return false;
            }

            @Override
            public int publish(BatchLease lease) {
                return PUBLISH_ACCEPTED;
            }

            @Override
            public @Nullable Throwable release(@Nullable Throwable failure) {
                return failure;
            }

            @Override
            public void stop() {
            }

            @Override
            public @Nullable BatchLease take(ObjList<BatchDriver> wakeups) {
                return null;
            }
        };
    }

    @TestOnly
    public static SegmentDelivery newReadyGatherForSegment(DriverSegment segment, boolean isOrdered, int writers) {
        return new ReadyGather(segment.scheduler(), isOrdered, writers);
    }

    @TestOnly
    public static SharedRowsHarness newSharedRowsHarness(Runnable produceBody) {
        return new SharedRowsHarness(produceBody);
    }

    @TestOnly
    public static SideWorkAccess newSideWork(Runnable run, Runnable signal) {
        final SideWork work = new SideWork() {
            @Override
            void run() {
                run.run();
            }

            @Override
            void signal() {
                signal.run();
            }
        };
        return new SideWorkAccess() {
            @Override
            public @Nullable Throwable closeWait(@Nullable Throwable failure) {
                return work.closeWait(failure);
            }

            @Override
            public boolean isWaiting() {
                return work.isWaiting();
            }

            @Override
            public boolean proceed(boolean hasOtherWork) {
                return work.proceed(hasOtherWork);
            }

            @Override
            public void reset() {
                work.reset();
            }
        };
    }

    @TestOnly
    public static void openSchedulerPhases(DriverSegment segment, int phases, ObjList<BatchDriver> wakeups) {
        segment.scheduler().openPhases(phases, wakeups);
    }

    @TestOnly
    public static void openSegmentPhases(DriverSegment segment) {
        segment.openPhasesForTesting();
    }

    @TestOnly
    public static void openSegmentScheduler(SegmentScheduler scheduler, BatchOpen open) throws SqlException {
        scheduler.open(open);
    }

    @TestOnly
    public static BatchSource pipelineSource(BatchPipeline pipeline) {
        return pipeline.source;
    }

    @TestOnly
    public static void prepareDriverPageWait(BatchDriver driver, long bytes, boolean isMeasured) {
        driver.preparePageWait(bytes, isMeasured);
    }

    @TestOnly
    public static @Nullable Throwable releaseColumnAllocation(ColumnBuffer column, @Nullable Throwable failure) {
        return column.allocation.release(failure);
    }

    @TestOnly
    public static @Nullable Throwable releaseMappingAllocation(BatchMapping mapping, @Nullable Throwable failure) {
        return mapping.allocation.release(failure);
    }

    @TestOnly
    public static @Nullable Throwable releaseOutputsAllocation(NativeOutputs outputs, @Nullable Throwable failure) {
        return outputs.allocation.release(failure);
    }

    @TestOnly
    public static @Nullable Throwable releaseSegmentScheduler(SegmentScheduler scheduler, @Nullable Throwable failure) {
        return scheduler.release(failure);
    }

    @TestOnly
    public static void renewDriverTask(BatchDriver driver) {
        driver.renewTask();
    }

    @TestOnly
    public static void resetSegmentScheduler(DriverSegment segment, SegmentDelivery delivery, SegmentRows rows) {
        segment.scheduler().reset(delivery, rows);
    }

    @TestOnly
    public static void resumeBatchOpen(BatchOpen open, @Nullable TaskWait.Sink sink) throws SqlException {
        open.resume(sink);
    }

    @TestOnly
    public static void resumeSchedulerClaims(DriverSegment segment, int consumed, ObjList<BatchDriver> wakeups) {
        segment.scheduler().resumeClaims(consumed, wakeups);
    }

    @TestOnly
    public static void retainOutputsAllocation(NativeOutputs outputs) {
        outputs.allocation.retain();
    }

    @TestOnly
    public static void runSegmentOnOwner(DriverSegment segment) {
        segment.runOnOwner();
    }

    @TestOnly
    public static int runSegmentScheduler(SegmentScheduler scheduler, SegmentPreparation.Host host) {
        return scheduler.run(host);
    }

    @TestOnly
    public static int schedulerEnd(DriverSegment segment) {
        return segment.scheduler().end();
    }

    @TestOnly
    public static int schedulerFailedMorsel(DriverSegment segment) {
        return segment.scheduler().getFailedMorsel();
    }

    @TestOnly
    public static boolean schedulerNeedsMorsel(DriverSegment segment, int ordinal) {
        return segment.scheduler().needsMorsel(ordinal);
    }

    @TestOnly
    public static int schedulerPhase(DriverSegment segment) {
        return segment.scheduler().getPhase();
    }

    @TestOnly
    public static void schedulerThrowIfFailed(DriverSegment segment) {
        segment.scheduler().throwIfFailed();
    }

    @TestOnly
    public static SegmentInput segmentInput(DriverSegment segment) {
        return segment.getSegmentRowsForTesting().getInput();
    }

    @TestOnly
    public static void setLeaseOrdinal(BatchLease lease, int ordinal) {
        lease.setOrdinal(ordinal);
    }

    /**
     * Binds or clears a lightweight {@link PlanAnalysis} metrics collector on the current thread or fiber so subsequent
     * cursor opens record execution metrics without full EXPLAIN ANALYZE step timing.
     */
    @TestOnly
    public static @Nullable PlanAnalysis setMetrics(@Nullable PlanAnalysis metrics) {
        final MetricsSlot slot = ACTIVE_METRICS.get();
        final PlanAnalysis previous = slot.metrics;
        slot.metrics = metrics;
        if (metrics != null && previous == null) {
            ACTIVE_METRICS_COUNT.incrementAndGet();
        } else if (metrics == null && previous != null) {
            ACTIVE_METRICS_COUNT.decrementAndGet();
        }
        return previous;
    }

    @TestOnly
    public static long sliceNanos() {
        return QueryTaskGroup.SLICE_NANOS;
    }

    @TestOnly
    public static void startSegmentDrivers(DriverSegment segment) {
        segment.startDriversForTesting();
    }

    @TestOnly
    public static void stopScheduler(DriverSegment segment) {
        segment.scheduler().stop();
    }

    @TestOnly
    public static void stopSegmentScheduler(SegmentScheduler scheduler) {
        scheduler.stop();
    }

    @TestOnly
    public static @Nullable BatchLease takeFreeLease(BatchDriver driver) {
        return driver.takeFreeLeaseForTesting();
    }

    @TestOnly
    public static ColumnBuffer takePoolColumn(BufferPool pool, int type, int rows) {
        return pool.takeColumn(type, rows);
    }

    @TestOnly
    public static BatchMapping takePoolMapping(BufferPool pool, int rows) {
        return pool.takeMapping(rows);
    }

    @TestOnly
    public static boolean tryClaimDriverIdle(DriverSegment segment, int driverIndex) {
        return segment.getDriverForTesting(driverIndex).getTask().tryClaim(QueryTaskGroup.Task.IDLE);
    }

    @TestOnly
    public static boolean tryRunDriverTask(DriverSegment segment, int driverIndex, boolean isOwner) {
        return segment.getDriverForTesting(driverIndex).getTask().tryRun(isOwner);
    }

    @TestOnly
    public static void truncateOwnedRows(BatchView view, int count) {
        view.truncateOwnedRows(count);
    }

    @TestOnly
    public static void unbindSegment(DriverSegment segment) {
        segment.unbind();
    }

    @TestOnly
    public static void wakeDriver(BatchDriver driver) {
        driver.wakeIfParked();
    }

    @TestOnly
    public static boolean wakeDriverIfParked(DriverSegment segment, int driverIndex) {
        return segment.getTask(driverIndex).wakeIfParked();
    }

    @TestOnly
    public static void wakeDriverWithoutLaunch(DriverSegment segment, int driverIndex) {
        segment.getDriverForTesting(driverIndex).getTask().wakeWithoutLaunch();
    }

    static @Nullable PlanAnalysis activeMetrics() {
        return ACTIVE_METRICS_COUNT.get() > 0 ? ACTIVE_METRICS.get().metrics : null;
    }

    public @Nullable CompileObserver getCompileObserver() {
        return compileObserver;
    }

    public @Nullable LongConsumer getGroupBypassObserver() {
        return groupBypassObserver;
    }

    public @Nullable MergeObserver getMergeObserver() {
        return mergeObserver;
    }

    /**
     * The most rows of a morsel of a scan, see {@link SegmentInput#sizeMorsels}.
     */
    public int getMorselRows() {
        return morselRows;
    }

    public @Nullable Runnable getNativeStepObserver() {
        return nativeStepObserver;
    }

    public @Nullable Runnable getPageWaitObserver() {
        return pageWaitObserver;
    }

    public @Nullable PendingInjection getPendingInjection() {
        return pendingInjection;
    }

    public @Nullable Runnable getReadAheadObserver() {
        return readAheadObserver;
    }

    public @Nullable LongConsumer getRetainedCopyObserver() {
        return retainedCopyObserver;
    }

    public @Nullable LongConsumer getRuntimeFilterAdaptiveBypassObserver() {
        return runtimeFilterAdaptiveBypassObserver;
    }

    public int getRuntimeFilterSampleBatches() {
        return runtimeFilterSampleBatches;
    }

    public long getRuntimeFilterSampleRows() {
        return runtimeFilterSampleRows;
    }

    public @Nullable Runnable getSharedWorkWaitObserver() {
        return sharedWorkWaitObserver;
    }

    public @Nullable IntConsumer getTextSlotZeroCopyObserver() {
        return textSlotZeroCopyObserver;
    }

    public long getUnpartitionedWindowParallelRows() {
        return unpartitionedWindowParallelRows;
    }

    public boolean isDictionaryFilterDeclined() {
        return isDictionaryFilterDeclined;
    }

    public boolean isGroupMergeFusionDeclined() {
        return isGroupMergeFusionDeclined;
    }

    public boolean isGroupPushFusionDeclined() {
        return isGroupPushFusionDeclined;
    }

    public boolean isIntervalTemplateDeclined() {
        return isIntervalTemplateDeclined;
    }

    public boolean isLaneOrderReversed() {
        return isLaneOrderReversed;
    }

    public boolean isParallelMergeDeclined() {
        return isParallelMergeDeclined;
    }

    public boolean isRuntimeFilterAdaptiveBypassDisabled() {
        return isRuntimeFilterAdaptiveBypassDisabled;
    }

    public boolean isSmallDataShared() {
        return isSmallDataShared;
    }

    public boolean isStreamedWindowSplit() {
        return isStreamedWindowSplit;
    }

    /**
     * Told of each plan a generation generates, each physical node an execution instantiates and each scan it builds; null
     * removes it.
     */
    @TestOnly
    public void setCompileObserver(@Nullable CompileObserver observer) {
        compileObserver = observer;
    }

    /**
     * With {@code isDeclined}, the executions that open after evaluate every conjunct of a filter by row, where the
     * dictionaries of a Parquet file could decide it, see {@link DictionaryConjuncts}, so a test can compare the rows of
     * both.
     */
    @TestOnly
    public void setDictionaryFiltersDeclined(boolean isDeclined) {
        isDictionaryFilterDeclined = isDeclined;
    }

    /**
     * Receives, each time a driver parks in an ordered gather, how many of the gather's drivers are parked in it then:
     * for capacity ahead of the head, for their morsels to become the head, or for the head's batches to be read. While
     * the consumer reads nothing, a parked driver stays parked, so a test can hold its consumer until all have; null
     * removes it.
     */
    @TestOnly
    public void setGatherWaitObserver(@Nullable IntConsumer observer) {
        gatherWaitObserver = observer;
    }

    /**
     * With {@code isDeclined}, the generations that follow keep no template of the runtime intervals they extract, as
     * for bounds a template could not build again, so each later execution of a scan with runtime intervals extracts
     * them again, see {@link PhysicalScan#frames}. Every bound that SQL can state builds again from its template, so
     * only this hook reaches that path.
     */
    @TestOnly
    public void setIntervalTemplatesDeclined(boolean isDeclined) {
        isIntervalTemplateDeclined = isDeclined;
    }

    /**
     * With {@code isReversed}, the executions that instantiate after build the stages of the drivers of each segment
     * stage by stage, the last driver first, where they build them driver by driver, the first driver first: no
     * execution builds them so otherwise, so only this hook shows that no stage relies on the order the stages of a
     * segment are built in, see {@link ExecutionScope#shared}.
     */
    @TestOnly
    public void setLaneOrderReversed(boolean isReversed) {
        isLaneOrderReversed = isReversed;
    }

    /**
     * Called first by every task that merges the rows of the build of a join, or what the drivers of a FILL or a LATEST
     * ON found, which lets a test hold the merge of one build until another's starts and see how many tasks merge at
     * once; null removes it.
     */
    @TestOnly
    public void setMergeObserver(@Nullable MergeObserver observer) {
        mergeObserver = observer;
    }

    /**
     * The executions that open after cut their scans into morsels of {@code rows} rows at most, whole batches, so that
     * several drivers share a table of a few thousand rows, as with the PRAGMA verify_parallelism of DuckDB.
     */
    @TestOnly
    public void setMorselRows(int rows) {
        assert rows > 0 && rows % BatchRuntime.BATCH_ROW_COUNT == 0;
        morselRows = rows;
    }

    /**
     * Runs after the circuit-breaker check between bounded native group/aggregate steps so a test can
     * trigger cancellation deterministically mid-call without wall-clock sleeps; null removes it.
     */
    @TestOnly
    public void setNativeStepObserver(@Nullable Runnable observer) {
        nativeStepObserver = observer;
    }

    /**
     * Runs each time a driver parks to wait for the memory of the pages that other drivers hold, decompressed ones or
     * those of a row group as read, so a test can order a driver's work after another's wait; null removes it.
     */
    @TestOnly
    public void setPageWaitObserver(@Nullable Runnable observer) {
        pageWaitObserver = observer;
    }

    /**
     * With {@code isDeclined}, {@code BatchSetPlanner} declines range-partitioned parallel ordered merges and falls
     * back to serial {@link PhysicalMerge} over two independent branch scans.
     */
    @TestOnly
    public void setParallelMergeDeclined(boolean isDeclined) {
        isParallelMergeDeclined = isDeclined;
    }

    /**
     * Injects a wait at any position of every pipeline that runs under a task-wait sink, the positions a source, an
     * operator or a consumer can pause at: before the source read, before each stage and before the consumer takes the
     * output, and before each step of a cursor's open, see {@link ProgressWait#injectPending}. {@code injection} may
     * register a wait with the sink and throw {@link io.questdb.griffin.QueryPendingException}, which the pipeline or the open then resumes
     * from, or throw another exception, which fails the open at that step; null turns the hook off.
     */
    @TestOnly
    public void setPendingInjection(@Nullable PendingInjection injection) {
        pendingInjection = injection;
    }

    /**
     * The plans generated after count on {@code drivers} drivers for a parallel segment, whatever workers the engine has,
     * so that a test without workers reads the plan of a server; zero has them count the workers again. Such a plan is
     * for EXPLAIN alone.
     */
    @TestOnly
    public void setPlannedDrivers(int drivers) {
        plannedDrivers = drivers;
    }

    /**
     * Runs on a driver's thread each time a reader of explicit reads is about to look whether the reads of the window
     * it has just started to read ahead completed, so a test can let them complete first: the reader then serves the
     * window in the same call, and the window after it starts only in a later call. The reader reads the hook as its
     * execution opens; null removes it.
     */
    @TestOnly
    public void setReadAheadObserver(@Nullable Runnable observer) {
        readAheadObserver = observer;
    }

    /**
     * With a positive number, each reader that takes the batches of a shared result as they come, see {@link HandedOutRows},
     * ends its input with that batch of a driver, as a sink does that needs no later row: no statement shares rows with
     * such a sink yet. So the executions that open after return rows for a part of the shared ones; zero has them read all
     * again.
     */
    @TestOnly
    public void setReaderBatchLimit(int batches) {
        readerBatchLimit = batches;
    }

    /**
     * Receives the bytes of variable-size values each copy of the rows a sort, a window or a join retains takes, the
     * NULL entries a copy row keeps for the values its page references aside, so a test can tell the rows the
     * operators kept in place from those they copied; null removes it.
     */
    @TestOnly
    public void setRetainedCopyObserver(@Nullable LongConsumer observer) {
        retainedCopyObserver = observer;
    }

    /**
     * Controls adaptive selectivity bypass on {@code DynamicFilterOperator} for deterministic tests.
     * Passing {@code isDisabled = true} keeps probing active on every batch. Passing positive {@code sampleBatches}
     * or {@code sampleRows} overrides the default 16-batch / 32,768-row sampling window. {@code bypassObserver}
     * receives the number of adaptively bypassed batches each time a driver releases.
     */
    @TestOnly
    public void setRuntimeFilterAdaptiveBypass(
            boolean isDisabled,
            int sampleBatches,
            long sampleRows,
            @Nullable LongConsumer bypassObserver
    ) {
        isRuntimeFilterAdaptiveBypassDisabled = isDisabled;
        runtimeFilterSampleBatches = sampleBatches;
        runtimeFilterSampleRows = sampleRows;
        runtimeFilterAdaptiveBypassObserver = bypassObserver;
    }

    @TestOnly
    public void setGroupBypassObserver(@Nullable LongConsumer observer) {
        groupBypassObserver = observer;
    }

    /**
     * Runs when a driver is about to wait on {@code SharedWork} held by another driver, so a test can deterministically
     * order a concurrent morsel failure after the waiter has observed progress; null removes it.
     */
    @TestOnly
    public void setSharedWorkWaitObserver(@Nullable Runnable observer) {
        sharedWorkWaitObserver = observer;
    }

    /**
     * With {@code isShared}, the executions that open after run every driver of a segment however few rows it has, where
     * no more run than find a morsel otherwise, see {@link SegmentRows#getDriverLimit()}: a test of the drivers then
     * needs no more rows than its case.
     */
    @TestOnly
    public void setSmallDataShared(boolean isShared) {
        isSmallDataShared = isShared;
    }

    /**
     * With {@code isDeclined}, the executions that open after take each batch through their stages one after another,
     * where the Rust engine takes it through neighbouring ones in one call otherwise, see {@link NativeRun}: a test
     * compares the rows of both.
     */
    @TestOnly
    public void setStageRunsDeclined(boolean isDeclined) {
        isStageRunDeclined = isDeclined;
    }

    @TestOnly
    public void setGroupPushFusionDeclined(boolean isDeclined) {
        isGroupPushFusionDeclined = isDeclined;
    }

    @TestOnly
    public void setGroupMergeFusionDeclined(boolean isDeclined) {
        isGroupMergeFusionDeclined = isDeclined;
    }

    /**
     * Runs each time the stop of the tasks of an execution, a segment's drivers or the tasks of a partitioned operator,
     * finds a task that a run holds, before it waits for the run to leave, so a test can let a run go on only once the
     * stop has seen it: no other event tells a test that the stop reached the task; null removes it.
     */
    @TestOnly
    public void setStopWaitObserver(@Nullable Runnable observer) {
        stopWaitObserver = observer;
    }

    /**
     * With {@code isSplit}, the drivers of a {@code StreamedWindow} compute different partitions side by side as soon as
     * there are several. Else they do so once the states of the partitions no longer fit in a cache.
     */
    @TestOnly
    public void setStreamedWindowSplit(boolean isSplit) {
        isStreamedWindowSplit = isSplit;
    }

    /**
     * Tells tests whether a {@code NativeCursorReader} text slot (IN subquery) used the zero-copy path (1) or opened
     * a {@link ColumnBuffer} (0); null removes it.
     */
    @TestOnly
    public void setTextSlotZeroCopyObserver(@Nullable IntConsumer observer) {
        textSlotZeroCopyObserver = observer;
    }

    /**
     * Overrides the row threshold above which an unpartitioned streamed window switches to parallel
     * {@code StoredWindow} execution; {@code <= 0} restores the default thresholds.
     */
    @TestOnly
    public void setUnpartitionedWindowParallelRows(long rows) {
        unpartitionedWindowParallelRows = rows;
    }

    @Nullable IntConsumer getGatherWaitObserver() {
        return gatherWaitObserver;
    }

    int getPlannedDrivers() {
        return plannedDrivers;
    }

    int getReaderBatchLimit() {
        return readerBatchLimit;
    }

    @Nullable Runnable getStopWaitObserver() {
        return stopWaitObserver;
    }

    boolean isStageRunDeclined() {
        return isStageRunDeclined;
    }

    @TestOnly
    public interface BufferLocalCacheAccess {
        @Nullable Throwable flush(@Nullable Throwable failure);

        void open(@Nullable MemoryTracker tracker);

        @Nullable Throwable releaseColumn(ColumnBuffer column, @Nullable Throwable failure);

        @Nullable Throwable releaseOutputs(NativeOutputs outputs, @Nullable Throwable failure);

        @Nullable ColumnBuffer takeColumn(int type);
    }

    /**
     * Told of the work of generations: each plan generated, a sub-query's included, on the generating thread; and of
     * each physical node an execution instantiates, before it builds its object, and each scan it builds, on the
     * instantiating thread.
     */
    @TestOnly
    public interface CompileObserver {
        void onGenerate();

        /**
         * May throw, to fail the instantiation of an execution at that physical node.
         */
        default void onInstantiate() {
        }

        /**
         * Told of each aggregate call that the build of a GROUP BY, its grouping sets, a SAMPLE BY, their partial states
         * or a WINDOW JOIN step evaluates through its legacy function, as an aggregation whose calls do not all have
         * kernels does, see {@link BatchAggregateCompiler#isRouted}.
         */
        default void onLegacyAggregate() {
        }

        /**
         * Told of each window call that a live view refreshes through its legacy function, as a view whose calls do not
         * all have kernels does, see {@link LiveViewWindowKernels#isRouted}.
         */
        default void onLegacyWindow() {
        }

        /**
         * Told of each program of the Rust expression engine a plan creates, see {@link NativeExpression}.
         */
        default void onNativeProgram() {
        }

        /**
         * Told of each driver, or serial stage, that a build has compute the buckets of a SAMPLE BY.
         */
        default void onSampleByBucket() {
        }

        /**
         * Told of each scan of a table, or of the frames of a table function, that an execution builds, before it builds
         * it, with the path the scan reads in and the reason the policy chose it, see {@link ReadPathPolicy}.
         */
        default void onScanBuild(ReadPathPolicy.Path path, ReadPathPolicy.Reason reason) {
        }

        /**
         * Extended scan build hook that also reports whether direct I/O is enabled and the scan's alias or table name.
         */
        default void onScanBuild(ReadPathPolicy.Path path, ReadPathPolicy.Reason reason, boolean isDirectIo, @Nullable CharSequence scanName) {
            onScanBuild(path, reason);
        }
    }

    /**
     * What a test learns of each task that merges the rows of drivers, or computes a window over them, see
     * {@link #setMergeObserver}.
     */
    @TestOnly
    @FunctionalInterface
    public interface MergeObserver {
        /**
         * Called by task {@code task} of the {@code tasks} of a round: the rows of a join build have the columns
         * {@code build}, or those a FILL, a LATEST ON or a window puts out.
         */
        void onMerge(RecordMetadata build, int task, int tasks);
    }

    /**
     * A wait {@link #setPendingInjection} injects.
     */
    @TestOnly
    @FunctionalInterface
    public interface PendingInjection {
        /**
         * Called before {@code stage} of {@code pipeline} runs, before the source read at -1 and before the consumer
         * at the stage count; before a step of a cursor's open with a null pipeline and {@link #OPEN_STEP}.
         */
        void beforeStep(@Nullable StageChain pipeline, TaskWait.Sink sink, int stage);
    }

    @TestOnly
    public interface SharedReaderHandle extends QuietCloseable {
        void beginOpen(BatchOpen open) throws SqlException;

        void complete() throws SqlException;

        void finishRead();

        boolean isComplete();

        @Nullable Throwable release(@Nullable Throwable failure);

        void stop();
    }

    @TestOnly
    public interface SideWorkAccess {
        @Nullable Throwable closeWait(@Nullable Throwable failure);

        boolean isWaiting();

        boolean proceed(boolean hasOtherWork);

        void reset();
    }

    @TestOnly
    public static final class SharedRowsHarness {
        private final StubSharedRows rows;

        private SharedRowsHarness(Runnable produceBody) {
            this.rows = new StubSharedRows(produceBody);
        }

        public void completeWithWait(SharedReaderHandle reader, SqlExecutionContext context) {
            final StubSharedInput input = ((StubSharedReaderHandle) reader).input;
            final ProgressWait wait = rows.newReaderWait();
            wait.of(context);
            try {
                rows.complete(input, wait);
            } finally {
                wait.close();
            }
        }

        public @Nullable Throwable finish(SharedReaderHandle reader, @Nullable Throwable failure) {
            return rows.finish(((StubSharedReaderHandle) reader).input, failure);
        }

        public int getProducerStopCount() {
            return rows.producer.stopCount.get();
        }

        public int getReleaseRowsCount() {
            return rows.releaseRowsCount.get();
        }

        public boolean hasProducerHeldMonitor() {
            return rows.producer.isHeldMonitor.get();
        }

        public SharedReaderHandle newReader() {
            return new StubSharedReaderHandle(new StubSharedInput(rows));
        }

        public void stopIfIncomplete(SharedReaderHandle reader) {
            rows.stopIfIncomplete(((StubSharedReaderHandle) reader).input);
        }
    }

    private static final class MetricsSlot {
        private @Nullable PlanAnalysis metrics;
    }

    private static final class StubSharedInput extends SharedInput<StubSharedRows> {
        private StubSharedInput(StubSharedRows rows) {
            super(rows, new GenericRecordMetadata(), new IntList());
        }

        @Override
        public DriverSource newDriverSource(int driver) {
            throw new UnsupportedOperationException();
        }
    }

    private static final class StubSharedReaderHandle implements SharedReaderHandle {
        private final StubSharedInput input;

        private StubSharedReaderHandle(StubSharedInput input) {
            this.input = input;
        }

        @Override
        public void beginOpen(BatchOpen open) throws SqlException {
            input.beginOpen(open);
        }

        @Override
        public void close() {
            input.close();
        }

        @Override
        public void complete() {
            input.complete();
        }

        @Override
        public void finishRead() {
            input.finishRead();
        }

        @Override
        public boolean isComplete() {
            return input.isComplete();
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            return input.release(failure);
        }

        @Override
        public void stop() {
            input.stop();
        }
    }

    private static final class StubSharedProducer implements BatchSource {
        private final AtomicBoolean isHeldMonitor = new AtomicBoolean();
        private final SharedRows owner;
        private final AtomicInteger stopCount = new AtomicInteger();

        private StubSharedProducer(SharedRows owner) {
            this.owner = owner;
        }

        @Override
        public void beginOpen(BatchOpen open) {
        }

        @Override
        public void close() {
        }

        @Override
        public @Nullable BatchView next() {
            return null;
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            return failure;
        }

        @Override
        public void stop() {
            if (Thread.holdsLock(owner)) {
                isHeldMonitor.set(true);
            }
            stopCount.incrementAndGet();
        }
    }

    private static final class StubSharedRows extends SharedRows {
        private final Runnable produceBody;
        private final StubSharedProducer producer = new StubSharedProducer(this);
        private final AtomicInteger releaseRowsCount = new AtomicInteger();

        private StubSharedRows(Runnable produceBody) {
            this.produceBody = produceBody;
        }

        @Override
        BatchSource getProducer() {
            return producer;
        }

        @Override
        void produce() {
            produceBody.run();
        }

        @Override
        @Nullable Throwable releaseRows(@Nullable Throwable failure) {
            releaseRowsCount.incrementAndGet();
            return failure;
        }
    }
}
