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

import io.questdb.griffin.batch.join.FrameReader;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerWrapper;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.continuation.FiberCancellationSignal;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.mp.continuation.TaskWaitRegistration;
import io.questdb.std.FiberLocal;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.function.Consumer;

/**
 * Runs one copy of a segment's operators over the morsels it claims from its source and hands its output to the
 * delivery of the segment's execution, see {@link SegmentDelivery}: it claims a morsel, admits each unit of it, runs
 * the pipeline, publishes the batches and completes the morsel, and leaves the morsel on every exit, see
 * {@link #leaveMorsel}. A driver never blocks: when
 * it cannot proceed it saves its progress, registers where it waits, which parks it under that lock, and returns
 * without touching its state again. Its waker wakes it under the same lock, so a wakeup cannot fall between the check
 * and the park. One owner at a time runs it, a fiber or the consumer helping. A run goes on until the checking interval
 * has passed, checked after each step with no output and each batch delivered, so a selective filter costs no scheduler
 * round trip per batch, a driver whose consumer keeps up with it still gives its worker back to other queries, and a
 * run always makes progress before it yields.
 * Under a memory limit the decoded frames of its frame lookups stay with it as it goes straight on to its next morsel, see
 * {@link #keepFrames}, and a driver that has to wait for one lets go of them first: no one else can take them back, and
 * another driver may wait for their memory.
 */
public final class BatchDriver extends BatchDriverRhsPadding implements QueryBudget.CapacityWaiter, QuietCloseable {
    static final int ALONE_IDLE = 0;
    static final int ALONE_RUNNING = 1;
    static final int ALONE_STOPPED = 2;
    private static final FiberLocal<DriverScope> ACTIVE_DRIVER = new FiberLocal<>(DriverScope::new);
    private static final VarHandle ALONE_STATE;
    private static final VarHandle AWAITED_TASK;

    static {
        try {
            ALONE_STATE = MethodHandles.lookup().findVarHandle(BatchDriverHotFields.class, "aloneState", int.class);
            AWAITED_TASK = MethodHandles.lookup().findVarHandle(BatchDriverHotFields.class, "awaitedTask", QueryTaskGroup.Task.class);
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    // completeMorsel() wakes these drivers outside delivery and scheduler monitors
    private final ObjList<BatchDriver> completeWakeups = new ObjList<>(0);
    // the leases the driver may publish again, which consumers return from their threads
    private final ObjList<BatchLease> freeLeases = new ObjList<>(0);
    // the bytes of decoded frames each lookup of frameHolders reserved beside the pages of a decode, see admitFrames
    private final LongList frameHolderCaps = new LongList(0);
    // the frame lookups of the pipeline that hold decoded frames under the driver's frame pages, see admitFrames
    private final ObjList<FrameReader> frameHolders = new ObjList<>(0);
    private final BatchOpen.Step finishOpen = this::finishOpen;
    private final ObjList<BatchLease> leases = new ObjList<>(0);
    private final int driverIndex;
    // the local sinks of a segment whose operators may keep the consumer's state, or null
    private final @Nullable LocalSinks local;
    private final Consumer<BatchView> localOutput = this::acceptLocal;
    // the driver's registration in the budget of its query under a memory limit, which holds the decode pages it
    // reserved, those of its windows and those of its frames
    private final QueryBudget.Handle pageAccount;
    private final DriverPipeline pipeline;
    private final DriverSegment segment;
    private final DriverSource source;
    private volatile Task task;
    // the base window byte limit from delivery.decodeWindowBytes(), narrowed while large pages stay reserved
    private long baseWindowBytes;
    // the portion of framePageBytes currently assigned to lookups in frameHolders
    private long assignedFrameBytes;
    // the number of lookups in frameHolders admitted unmeasured that have not yet finished their first measureFrames
    private int unmeasuredFrameHolders;
    private SqlExecutionCircuitBreakerWrapper circuitBreaker;
    // the decompressed pages of the frames the lookups of the driver's pipeline decode in its morsel, see admitFrames
    private long framePageBytes;
    // the frame pages a lookup asked for that the delivery did not admit, which the driver waits for, and whether the
    // execution had measured them
    private long framePageRequest;
    private boolean isFramePageRequestMeasured;
    // whether the source has no more morsels, so the driver only merges what the drivers keep, see SegmentDelivery
    private boolean hasFinishedInput;
    // whether a release of capacity of the query woke the driver, which its next admission in its gather tells, see
    // OrderedGather.onCapacityReleased()
    private boolean isCapacityWoken;
    private boolean isMorselOpen;
    // whether this driver last parked while keeping decode pages and must check for eviction on wake
    private boolean isParkedWithPages;
    // whether stageOutputs.open() ran in this execution
    private boolean isStageOutputsOpen;
    // whether windowCopier.open() ran in this execution
    private boolean isWindowCopierOpen;
    // 2-way binary-tree child driver indices for O(log N) chained startup wake-ups, or -1 when none
    private int launchChild1 = -1;
    private int launchChild2 = -1;
    private MemoryTracker memoryTracker;
    private @Nullable PlanAnalysis metrics;
    private int ordinal;
    // the test hook of the execution's engine that runs each time the driver parks for the pages of others, or null
    private @Nullable Runnable pageWaitObserver;
    private BatchLease pending;
    // per-driver protocol encoder when parallel driver-side encoding is enabled, null otherwise
    private @Nullable DriverProtocolEncoder protocolEncoder;
    // the decompressed pages the driver reserved in its tracker for the windows of its morsel, see admitPages
    private long reservedPageBytes;
    // the lease the driver produces into, or gets for its next output
    private BatchLease spare;
    // the outputs of the pipeline's stages, or null before the driver first publishes batches to the segment's delivery
    private @Nullable StageOutputs stageOutputs;
    // copies small window-owned columns at BatchLease.accept so the driver frees window storage early, null as the outputs are
    private @Nullable WindowCopier windowCopier;

    /**
     * The driver {@code driverIndex} of {@code segment}, which runs {@code pipeline}, delivering to {@code local}, the
     * segment's local sinks, in an execution that chooses them. Takes the pipeline.
     */
    BatchDriver(DriverSegment segment, int driverIndex, DriverPipeline pipeline, @Nullable LocalSinks local) {
        this.segment = segment;
        this.pageAccount = new QueryBudget.Handle(QueryBudget.Kind.DECODE_DRIVER, segment);
        this.driverIndex = driverIndex;
        this.pipeline = pipeline;
        this.pipeline.setStopCheck(segment::isStopped);
        this.source = pipeline.getSource();
        this.local = local;
    }

    /**
     * Checks query cancellation or timeout in a thread-safe way between bounded native steps.
     * Worker threads use the active {@link BatchDriver}'s thread-local {@link SqlExecutionCircuitBreakerWrapper}
     * and live {@link DriverSegment#getStartTime()} (which refreshes across PGWire portal resume);
     * owner-thread callers outside a driver task fall back to {@code ownerFallback}.
     */
    public static void throwIfCancelled(@Nullable SqlExecutionCircuitBreaker ownerFallback) {
        final BatchDriver active = ACTIVE_DRIVER.get().current;
        if (active != null) {
            final int breakerState = active.circuitBreaker.getState(active.segment.getStartTime(), -1);
            if (breakerState != SqlExecutionCircuitBreaker.STATE_OK) {
                throw interruption(breakerState);
            }
        } else if (ownerFallback != null) {
            ownerFallback.statefulThrowExceptionIfTrippedNoThrottle();
        }
    }

    @Override
    public void close() {
        Throwable failure = Misc.freeBestEffort(null, pipeline);
        failure = Misc.freeObjListBestEffort(failure, leases);
        leases.clear();
        freeLeases.clear();
        pending = null;
        spare = null;
        failure = Misc.freeBestEffort(failure, stageOutputs);
        failure = Misc.freeBestEffort(failure, windowCopier);
        failure = Misc.freeBestEffort(failure, protocolEncoder);
        protocolEncoder = null;
        failure = Misc.freeBestEffort(failure, circuitBreaker);
        circuitBreaker = null;
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Takes back a lease its consumer has released: the lease lets go of the storage it read on the caller's thread.
     */
    void addFreeLease(BatchLease lease) {
        final Throwable failure = lease.releaseOwners(null);
        synchronized (freeLeases) {
            putFreeLease(lease);
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    int getDriverIndex() {
        return driverIndex;
    }

    void initCircuitBreaker(SqlExecutionContext executionContext) {
        if (circuitBreaker == null) {
            final CairoEngine engine = executionContext.getCairoEngine();
            circuitBreaker = new SqlExecutionCircuitBreakerWrapper(engine, engine.getConfiguration().getCircuitBreakerConfiguration());
        }
        circuitBreaker.init(executionContext.getCircuitBreaker());
    }

    void openOwnedOutputs(SqlExecutionContext executionContext, boolean isRetained) {
        pipeline.openOwnedOutputs(executionContext, isRetained);
    }

    void openTaskOutputs(SqlExecutionContext executionContext, @Nullable MemoryTracker tracker) {
        if (local == null || segment.isDirectStreamOverride()) {
            if (!isStageOutputsOpen) {
                if (stageOutputs == null) {
                    stageOutputs = new StageOutputs(segment.getPool(), pipeline.operators);
                }
                isStageOutputsOpen = true;
                stageOutputs.open(tracker);
            }
            if (!isWindowCopierOpen) {
                if (windowCopier == null) {
                    windowCopier = new WindowCopier(pipeline.getMemory());
                }
                isWindowCopierOpen = true;
                windowCopier.open(executionContext, segment.getMetadata(), segment.getPool());
            }
        }
    }

    long getBaseWindowBytes() {
        return baseWindowBytes;
    }

    boolean isStageOutputsOpen() {
        return isStageOutputsOpen;
    }

    void updateWindowByteLimit(long byteLimit) {
        this.baseWindowBytes = byteLimit;
        source.setWindowByteLimit(byteLimit);
    }

    long getEnoughRows() {
        return segment.getEnoughRows();
    }

    @TestOnly
    public boolean hasCircuitBreakerForTesting() {
        return circuitBreaker != null;
    }

    @TestOnly
    public boolean isWindowCopierOpenForTesting() {
        return isWindowCopierOpen;
    }

    @TestOnly
    public long getWindowDensifiedBytesForTesting() {
        return windowCopier != null ? windowCopier.getDensifiedBytes() : 0L;
    }

    @TestOnly
    @Nullable BatchLease takeFreeLeaseForTesting() {
        return pollFreeLease();
    }

    private BatchLease acquireLease() {
        if (spare != null) {
            final BatchLease lease = spare;
            spare = null;
            return lease;
        }
        final BatchLease lease = pollFreeLease();
        return lease != null ? lease : newLease();
    }

    /**
     * The driver's account of decode pages in the budget of its query, see {@link QueryBudget#reserveDecodePages}.
     */
    QueryBudget.Handle getPageAccount() {
        return pageAccount;
    }

    public DriverPipeline getPipeline() {
        return pipeline;
    }

    DriverSegment getSegment() {
        return segment;
    }

    /**
     * The source the driver reads its morsels from, whose windows a gather charges for the storage its leases publish.
     */
    DriverSource getSource() {
        return source;
    }

    QueryTaskGroup.Task getTask() {
        return task;
    }

    WindowCopier getWindowCopier() {
        return windowCopier;
    }

    boolean isParallelDelivery() {
        return !segment.isAlone() && segment.getActiveDriverCount() > 1;
    }

    boolean tryEncodeLease(BatchView result, BatchLease lease) {
        final ParallelEncodeContext ctx = segment.getDelivery().getParallelEncodeContext();
        if (ctx == null || !ctx.isActive()) {
            return false;
        }
        if (protocolEncoder == null) {
            protocolEncoder = new DriverProtocolEncoder();
        }
        return protocolEncoder.tryEncode(ctx, result, lease, memoryTracker);
    }

    boolean isRunning() {
        return task.isRunning();
    }

    boolean isWaiting() {
        return task.isWaiting();
    }

    void dispatchIfReady() {
        task.launchIfReady();
    }

    void makeReadyWithoutLaunch() {
        task.wakeWithoutLaunch();
    }

    /**
     * Opens the driver's pipeline as steps of {@code open}, the open of its segment's execution.
     */
    void beginOpen(BatchOpen open) throws SqlException {
        aloneState = ALONE_STOPPED;
        final SqlExecutionContext executionContext = open.getExecutionContext();
        final CairoEngine engine = executionContext.getCairoEngine();
        if (!segment.isAloneOpen()) {
            initCircuitBreaker(executionContext);
        }
        memoryTracker = executionContext.getMemoryTracker();
        metrics = PlanAnalysis.metricsOf(executionContext);
        pageWaitObserver = engine.getBatchTestHooks().getPageWaitObserver();
        if (memoryTracker != null && memoryTracker.hasLimit()) {
            memoryTracker.getBudget().register(pageAccount);
        }
        isStageOutputsOpen = false;
        isWindowCopierOpen = false;
        if (!segment.isDirectAlone()) {
            openTaskOutputs(executionContext, memoryTracker);
        }
        pipeline.beginOpen(open);
        open.then(finishOpen);
    }

    private void finishOpen(BatchOpen open) {
        baseWindowBytes = segment.getDelivery().decodeWindowBytes();
        source.setWindowByteLimit(baseWindowBytes);
        restart();
    }

    boolean checkCancelled() {
        final int breakerState = circuitBreaker.getState(segment.getStartTime(), -1);
        if (breakerState != SqlExecutionCircuitBreaker.STATE_OK) {
            failDriver(task.generation, interruption(breakerState));
            return true;
        }
        return false;
    }

    /**
     * Claims the next morsel of phase {@code phase} under the driver's task wait: a claim of a lane reads the serial
     * input, which may wait.
     */
    boolean claim(int phase, int maxRows) {
        final TaskWait.Sink previous = TaskWait.enter(task);
        try {
            return pipeline.claim(phase, maxRows);
        } finally {
            TaskWait.enter(previous);
        }
    }

    /**
     * Whether the driver holds decoded frames of its lookups, or pages reserved for them.
     */
    boolean hasFramePages() {
        return framePageBytes > 0;
    }

    /**
     * Whether the driver holds any decode-page reservation, either for windows/dictionaries or for lookup frames. A
     * parked driver must hold none when another driver waits on {@link QueryBudget} so it can never deadlock.
     */
    boolean hasPages() {
        return reservedPageBytes > 0 || framePageBytes > 0;
    }

    boolean hasFinishedInput() {
        return hasFinishedInput;
    }

    boolean hasPendingWait() {
        return task.wait != null;
    }

    /**
     * Admits the decoded frames of {@code lookup}, a frame lookup of the driver's pipeline that starts a step, under a
     * memory limit: its frames join the driver's reservation of decode pages, which the driver keeps for its next morsel
     * where it can, see {@link #keepFrames}. It reserves the pages a decode holds while it decodes, see
     * {@link FrameReader#getDecodePageBytes()}, and the bytes the decoded frames of a lookup of its table took at once
     * in this execution, see {@link FrameReader#getFrameBytes()}, and keeps decoded no more than those beside the frames
     * it reads, see {@link FrameReader#capFrames}; what they take past that its steps measure, see
     * {@link #measureFrames}. Every lookup of a morsel reserves through the delivery whenever its pages exceed the
     * driver's unassigned frame reservation or remain unmeasured, so multiple lookups on one driver (such as two-table
     * Parquet joins) stay bounded within the decode-page share: the head of an ordered gather always may, as does the
     * one driver of an execution, and, until a lookup of the table measured its frames, only those. False when the
     * delivery did not admit them: the lookup then returns with saved state, holding no frame, and the driver releases
     * its pages and waits for the combined frame reservation before it runs the step again, see
     * {@link #awaitFramePages}.
     */
    private boolean admitFrames(FrameReader lookup) {
        if (pageAccount.getBudget() == null || memoryTracker.getEffectiveLimit() == 0 || frameHolders.indexOf(lookup) >= 0) {
            return true;
        }
        final long pages = lookup.getDecodePageBytes();
        if (pages == 0) {
            // native frames decode nothing
            return true;
        }
        final long frames = lookup.getFrameBytes();
        final long bytes = pages + frames;
        final long needed = assignedFrameBytes + bytes;
        final boolean isLookupMeasured = frames > 0;
        final boolean isStepMeasured = isLookupMeasured && unmeasuredFrameHolders == 0;
        if (framePageBytes < needed || (!isStepMeasured && !pageAccount.isUnmeasured())) {
            final long target = Math.max(framePageBytes, needed);
            if (!segment.getDelivery().admitPages(ordinal, this, reservedPageBytes + target, isStepMeasured, false)) {
                framePageRequest = needed;
                isFramePageRequestMeasured = isStepMeasured;
                return false;
            }
            framePageBytes = target;
            updateWindowByteLimit();
        }
        assignedFrameBytes += bytes;
        frameHolders.add(lookup);
        if (isLookupMeasured) {
            frameHolderCaps.add(frames);
            lookup.capFrames(frames);
        } else {
            frameHolderCaps.add(-1L);
            unmeasuredFrameHolders++;
            // frames no lookup measured yet the step keeps as it reads them, so it decodes none twice, and measures them
            lookup.capFrames(Long.MAX_VALUE);
        }
        if (metrics != null) {
            metrics.maxMetric(PlanAnalysis.Metric.FRAME_PAGE_BYTES, framePageBytes);
        }
        return true;
    }

    /**
     * Admits the next unit of the claimed morsel through {@code delivery} before the driver produces it: the next
     * decode window, whose pages it reserves first, and which the delivery may shorten, or a morsel the source reads
     * without windows, whose operators write what they own for each of its rows. A source that has to read its input to
     * tell its next window waits for that with saved state, as the pipeline does, see {@link #step}.
     */
    private boolean admit(SegmentDelivery delivery) {
        if (pipeline.isReadingLateRows()) {
            // a morsel of rows the query holds already
            return true;
        }
        while (true) {
            if (!admitDictionaryPages(delivery)) {
                return false;
            }
            final int windowRows = source.pendingWindowRows();
            if (windowRows > 0) {
                final int admitted = delivery.admitWindow(ordinal, this, source, windowRows);
                if (admitted == SegmentDelivery.ADMIT_HOLDS_PAGES) {
                    letGoOfPages();
                    continue;
                }
                if (admitted != SegmentDelivery.ADMIT_OK) {
                    return false;
                }
                final int admittedRows = source.pendingWindowRows();
                return admittedRows <= 0 || admitPages(delivery, admittedRows);
            }
            if (isMorselOpen) {
                return true;
            }
            final int rows = source.claimedRows();
            if (rows == 0) {
                return true;
            }
            final int admitted = delivery.admitMorsel(ordinal, this, rows);
            if (admitted == SegmentDelivery.ADMIT_HOLDS_PAGES) {
                letGoOfPages();
                continue;
            }
            return admitted == SegmentDelivery.ADMIT_OK;
        }
    }

    /**
     * Reserves in the query's account the dictionary pages that a dictionary-filter test of the claimed morsel will
     * decompress, before the test runs, so parallel drivers under a memory limit do not decompress all dictionaries
     * concurrently.
     */
    private boolean admitDictionaryPages(SegmentDelivery delivery) {
        if (pageAccount.getBudget() == null || memoryTracker.getEffectiveLimit() == 0) {
            return true;
        }
        final long wanted = source.pendingDictionaryPageBytes();
        return wanted <= 0 || admitPageBytes(delivery, wanted);
    }

    /**
     * Reserves in the query's account the decompressed pages that the next window of {@code windowRows} rows holds while
     * it decodes, under a memory limit, through {@code delivery}: the head of an ordered gather always may, as does the
     * one driver of an execution, see {@link QueryBudget#reserveDecodePages}. A driver that may not lets go of the
     * pages it holds and parks until a release of capacity of the query or an advance of the gather's head.
     */
    private boolean admitPages(SegmentDelivery delivery, int windowRows) {
        if (pageAccount.getBudget() == null || memoryTracker.getEffectiveLimit() == 0) {
            return true;
        }
        return admitPageBytes(delivery, source.pendingPageBytes(windowRows));
    }

    private boolean admitPageBytes(SegmentDelivery delivery, long wanted) {
        final long held = reservedPageBytes;
        if (wanted <= held) {
            holdPages(wanted);
            return true;
        }
        if (framePageBytes > 0 || segment.isAlone()) {
            // the frames of the lookups stay with the driver until it leaves the morsel, so a driver that holds them
            // goes on as the head does rather than keep others waiting for its morsel, as does one that the consumer
            // runs, which has no task that could park
            memoryTracker.getBudget().reserveDecodePages(pageAccount, wanted + framePageBytes, true, true, !pageAccount.isUnmeasured(), null);
            holdPages(wanted);
            return true;
        }
        if (held > 0) {
            if (delivery.admitPages(ordinal, this, wanted, true, false)) {
                holdPages(wanted);
                return true;
            }
            // a driver parks with no pages, so drivers that hold pages and wait for one another let one of them go on
            letGoOfPages();
        }
        if (driverIndex == 0 && segment.hasDeferredPeers()) {
            if (delivery.admitPages(ordinal, this, wanted, true, false)) {
                holdPages(wanted);
                return true;
            }
            segment.endLeadAndLaunchDeferredPeers();
        }
        // Record page wait and snapshot the observer and budget BEFORE parking so the driver touches none of its
        // own fields after admitPages() parks it and makes it visible to wakeups on another worker.
        final Runnable observer = pageWaitObserver;
        final QueryBudget budget = pageAccount.getBudget();
        final PlanAnalysis activeMetrics = metrics;
        if (activeMetrics != null) {
            activeMetrics.addMetric(PlanAnalysis.Metric.PAGE_WAITS, 1);
        }
        if (delivery.admitPages(ordinal, this, wanted, true, true)) {
            if (activeMetrics != null) {
                activeMetrics.addMetric(PlanAnalysis.Metric.PAGE_WAITS, -1);
            }
            holdPages(wanted);
            return true;
        }
        if (budget != null) {
            budget.evictParkedPages();
        }
        if (observer != null) {
            observer.run();
        }
        return false;
    }

    /**
     * Waits for the frame pages a lookup of the pipeline asked for, see {@link #admitFrames}, after letting go of the
     * pages the driver holds, as a driver that waits for the pages of a window does: true when the delivery admits them
     * now, which the lookup takes as it starts its step again, false when the driver parked until a release of
     * capacity of the query or an advance of the gather's head.
     */
    private boolean awaitFramePages(SegmentDelivery delivery) {
        final long wanted = framePageRequest;
        framePageRequest = 0;
        letGoOfPages();
        if (driverIndex == 0 && segment.hasDeferredPeers()) {
            if (delivery.admitPages(ordinal, this, wanted, isFramePageRequestMeasured, false)) {
                framePageBytes = wanted;
                updateWindowByteLimit();
                return true;
            }
            segment.endLeadAndLaunchDeferredPeers();
        }
        final Runnable observer = pageWaitObserver;
        final QueryBudget budget = pageAccount.getBudget();
        final PlanAnalysis activeMetrics = metrics;
        if (activeMetrics != null) {
            activeMetrics.addMetric(PlanAnalysis.Metric.PAGE_WAITS, 1);
        }
        if (delivery.admitPages(ordinal, this, wanted, isFramePageRequestMeasured, true)) {
            if (activeMetrics != null) {
                activeMetrics.addMetric(PlanAnalysis.Metric.PAGE_WAITS, -1);
            }
            framePageBytes = wanted;
            updateWindowByteLimit();
            return true;
        }
        if (budget != null) {
            budget.evictParkedPages();
        }
        if (observer != null) {
            observer.run();
        }
        return false;
    }

    /**
     * Enters morsel {@code ordinal} of another segment, whose driver hands its rows to this one, see {@link HandedOutInput}:
     * the thread, the task and the waits of that driver serve this one as well.
     */
    void enterMorsel(int ordinal) {
        segment.coordinator().enter(ordinal);
        this.ordinal = ordinal;
        isMorselOpen = false;
        openMorsel();
    }

    /**
     * Leaves the morsel that the driver of another segment hands out, which failed with {@code failure}, and returns
     * whether that ends the execution of the segment, see {@link DriverSegment#failMorsel}.
     */
    boolean failMorsel(Throwable failure) {
        return segment.failMorsel(ordinal, segment.getGeneration(), dropMorsel(failure));
    }

    int getOrdinal() {
        return ordinal;
    }

    boolean isInMorsel() {
        return ordinal >= 0;
    }

    /**
     * Ends the morsel that the driver of another segment handed out, whose other rows the segment does not need.
     */
    void leaveHanded() {
        completeMorsel(segment.getDelivery(), segment.coordinator());
    }

    /**
     * Runs the stages to their next output, which the local sinks take, over what the driver of another segment handed
     * out.
     */
    DriverPipeline.Step produceHanded() {
        final DriverPipeline.Step progress = segment.getDelivery().produce(this);
        assert !pipeline.hasEnoughInput() : "a stage ends the input of a segment that collects its rows";
        if (progress == DriverPipeline.Step.END) {
            leaveHanded();
        }
        return progress;
    }

    /**
     * Releases decode pages for an idle lone driver stopped concurrently or on the consumer thread, without disturbing
     * an active {@link #nextAlone} call or half-opened driver. When {@link #nextAlone} is running, its exit check sees
     * {@code segment.isStopped()} and performs the release once it leaves.
     */
    @Nullable Throwable stopAlone(@Nullable Throwable failure) {
        if (pageAccount.getBudget() == null) {
            return failure;
        }
        if (!ALONE_STATE.compareAndSet(this, ALONE_IDLE, ALONE_STOPPED)) {
            return failure;
        }
        try {
            letGoOfPages();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        return failure;
    }

    /**
     * Records a failure of the driver in execution {@code generation} once it left its morsel, see {@link #dropMorsel}.
     */
    private void failDriver(long generation, Throwable failure) {
        segment.failDriver(generation, dropMorsel(failure));
    }

    /**
     * Ends the claimed morsel, whose rows the driver read as far as the segment needs them.
     */
    private boolean completeMorsel(SegmentDelivery delivery, MorselCoordinator scheduler) {
        if (source.isHeld()) {
            source.finishFrame();
        }
        final int completed = ordinal;
        if (metrics != null) {
            metrics.addMetric(PlanAnalysis.Metric.MORSELS, 1);
        }
        CairoException.rethrowCleanupFailure(leaveMorsel(null));
        if (!segment.isAlone() && scheduler.isInputEnded(-1)) {
            finishInput();
        }
        if (segment.isAlone() && !segment.isLeading()) {
            scheduler.complete();
            return false;
        }
        try {
            final int completeResult = delivery.complete(completed, completeWakeups);
            final int consumed = delivery.consumed();
            if (completeResult != SegmentDelivery.COMPLETE_NONE) {
                if (!segment.isAlone()) {
                    segment.maybeRampUpSmallLimitDrivers(consumed);
                }
                segment.signal();
            }
            if (scheduler.complete(consumed, completeWakeups)) {
                segment.signal();
            }
            for (int i = 0, n = completeWakeups.size(); i < n; i++) {
                completeWakeups.getQuick(i).wakeIfParked();
            }
            return completeResult == SegmentDelivery.COMPLETE_HEAD_READY;
        } finally {
            completeWakeups.clear();
        }
    }


    /**
     * Leaves the claimed morsel, however the driver leaves it: at its end, when it fails, or when the driver fails. It
     * lets go of the pages the morsel's windows hold and of their reservation, which wakes the drivers and exchanges that
     * wait for that capacity: a reservation that outlived its morsel would keep a driver that waits for pages parked
     * while the consumer waits for that driver's morsel. The frames of its lookups stay decoded under their reservation,
     * as the next morsel may read them again, see {@link #keepFrames}. A driver that fails ends, and lets go of the frames
     * and of what its source decoded at once. Returns {@code failure}, the failure of the morsel or the driver
     * if any, with the failure to let go of the pages folded in.
     */
    private @Nullable Throwable leaveMorsel(@Nullable Throwable failure) {
        long held = reservedPageBytes;
        reservedPageBytes = 0;
        try {
            if (failure == null && (memoryTracker == null || memoryTracker.getEffectiveLimit() == 0)) {
                source.forgetMorselPages();
            } else {
                source.forgetPages();
            }
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        if (failure != null) {
            held += framePageBytes;
            try {
                releaseFrames();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            try {
                if (source.isHeld()) {
                    source.finishFrame();
                }
                source.releaseSpareMemory();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        } else if (hasFramePages() && !segment.getDelivery().canKeepPages(-1, this)) {
            held += framePageBytes;
            try {
                releaseFrames();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        } else if (hasFramePages() && unmeasuredFrameHolders == 0 && pageAccount.isUnmeasured() && memoryTracker != null) {
            final QueryBudget budget = pageAccount.getBudget();
            if (budget != null && budget.markDecodeMeasured(pageAccount)) {
                budget.wakeCapacityWaiters();
            }
        }
        try {
            releasePages(held);
            updateWindowByteLimit();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        ordinal = -1;
        framePageRequest = 0;
        isFramePageRequestMeasured = false;
        isCapacityWoken = false;
        if (isStageOutputsOpen) {
            failure = stageOutputs.flushLocalCache(failure);
        }
        return pipeline.leaveMorsel(failure);
    }

    /**
     * Releases decode pages, active morsel state, and unpublished leases when a task driver stops.
     */
    private @Nullable Throwable stopDriver(@Nullable Throwable failure) {
        launchChild1 = -1;
        launchChild2 = -1;
        isParkedWithPages = false;
        framePageRequest = 0;
        isFramePageRequestMeasured = false;
        isCapacityWoken = false;
        try {
            letGoOfPages();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        if (ordinal >= 0) {
            ordinal = -1;
            if (isStageOutputsOpen) {
                failure = stageOutputs.flushLocalCache(failure);
            }
            failure = pipeline.leaveMorsel(failure);
        }
        if (pending != null) {
            final BatchLease lease = pending;
            pending = null;
            try {
                addFreeLease(lease);
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        if (spare != null) {
            failure = spare.releaseOwners(failure);
        }
        return failure;
    }

    /**
     * Leaves the claimed morsel, which failed with {@code failure}: a batch that the failure kept from its consumer lets go
     * of what it read.
     */
    private Throwable dropMorsel(Throwable failure) {
        return leaveMorsel(spare != null ? spare.releaseOwners(failure) : failure);
    }

    /**
     * Lets go of what the driver kept for its next morsel, as its input has ended.
     */
    private void finishInput() {
        letGoOfPages();
        source.releaseSpareMemory();
        hasFinishedInput = true;
    }

    /**
     * Keeps the frames the lookups of the driver decoded in its last morsel for the morsel it claimed when its delivery
     * lets it read them there, see {@link SegmentDelivery#canKeepPages}: the head of an ordered gather always may, other
     * drivers within the share of the pages. Otherwise the driver lets go of them, and its lookups admit their frames
     * again as they start their steps, see {@link #admitFrames}.
     */
    private void keepFrames(SegmentDelivery delivery) {
        if (hasFramePages() && !delivery.canKeepPages(ordinal, this)) {
            final long held = framePageBytes;
            Throwable failure = null;
            try {
                releaseFrames();
            } catch (Throwable th) {
                failure = th;
            }
            try {
                releasePages(held);
                updateWindowByteLimit();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            CairoException.rethrowCleanupFailure(failure);
        }
    }

    /**
     * Lets go of the pages the source keeps for the windows of its morsel, of the frames its lookups decoded, and of
     * their reservation, which wakes the exchanges and drivers that wait for capacity.
     */
    private void letGoOfPages() {
        Throwable failure = null;
        try {
            source.forgetPages();
            if (memoryTracker != null && memoryTracker.getEffectiveLimit() > 0) {
                source.freeWarmStorages();
            }
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        // Zero reservedPageBytes before releaseFrames() so releaseFrames() does not spuriously wake capacity
        // waiters before releasePages(held) actually returns the reserved bytes.
        final long held = reservedPageBytes + framePageBytes;
        reservedPageBytes = 0;
        try {
            releaseFrames();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        try {
            releasePages(held);
            updateWindowByteLimit();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Lets go of the pages before a wait of the driver under a memory limit: the wait may be one for another driver, of
     * this segment or of one the consumer reads, and that driver may wait for the pages. A wait for reads keeps them, and a
     * driver that lets others go first keeps them unless one of them waits for memory.
     */
    private void letGoOfPagesFor(QueryPendingException wait) {
        final QueryBudget budget = pageAccount.getBudget();
        if (budget != null && wait != QueryPendingException.FOR_READ && (wait != QueryPendingException.FOR_OTHERS || budget.hasCapacityWaiters())) {
            letGoOfPages();
        }
    }

    /**
     * Releases held decode pages before returning a batch from a lone driver when another segment or waiting driver
     * shares the query's decode-page budget, so a paused lone driver cannot deadlock another segment under a limit.
     */
    private void releasePagesBeforeAloneReturn() {
        if (hasPages()) {
            final QueryBudget budget = pageAccount.getBudget();
            if (budget != null && memoryTracker.getEffectiveLimit() > 0
                    && (budget.hasDecodePageWaiters() || budget.hasOtherDecodeDrivers(segment))) {
                letGoOfPages();
            }
        }
    }

    /**
     * Lets go of the decoded frames of the driver's lookups and resets their tracked reservation.
     */
    private void releaseFrames() {
        Throwable failure = null;
        try {
            for (int i = 0, n = frameHolders.size(); i < n; i++) {
                try {
                    frameHolders.getQuick(i).releaseFrames();
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
        } finally {
            frameHolders.clear();
            frameHolderCaps.clear();
            assignedFrameBytes = 0;
            unmeasuredFrameHolders = 0;
        }
        final long held = framePageBytes;
        framePageBytes = 0;
        if (held > 0 && reservedPageBytes > 0 && memoryTracker != null) {
            final QueryBudget budget = pageAccount.getBudget();
            if (budget != null && budget.markDecodeMeasured(pageAccount)) {
                budget.wakeCapacityWaiters();
            }
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Lets go of the reservation of {@code held} bytes of decode pages, which wakes the exchanges and drivers that wait
     * for capacity.
     */
    private void releasePages(long held) {
        if (held > 0 && memoryTracker != null && memoryTracker.getBudget().releaseDecodePages(pageAccount, held)) {
            memoryTracker.getBudget().wakeCapacityWaiters();
        }
    }

    /**
     * Measures what the decoded frames of {@code lookup}, a frame lookup of the driver's pipeline whose frames are under
     * the driver's frame pages and that ends a step, took at once since its last measure, and reserves what they took
     * past its frame pages without admission, as the frames are decoded already, letting them stay decoded: the
     * reservation of the lookup bounds what its frames hold. The drivers that wait for pages no lookup had measured then
     * ask again.
     */
    private void measureFrames(FrameReader lookup) {
        // only a lookup that holds frames under the driver's frame pages measures them
        final int index = frameHolders.indexOf(lookup);
        assert index >= 0;
        final long frames = lookup.measureFrames();
        if (metrics != null) {
            metrics.maxMetric(PlanAnalysis.Metric.FRAME_BYTES, frames);
        }
        final long rawReserved = frameHolderCaps.getQuick(index);
        final boolean isFirstMeasure = rawReserved < 0;
        if (isFirstMeasure) {
            unmeasuredFrameHolders--;
            assert unmeasuredFrameHolders >= 0;
        }
        final long reserved = isFirstMeasure ? 0L : rawReserved;
        final long extra = frames - reserved;
        if (extra > 0) {
            assignedFrameBytes += extra;
            frameHolderCaps.setQuick(index, frames);
            lookup.capFrames(frames);
            final QueryBudget budget = memoryTracker.getBudget();
            final boolean isAllMeasured = unmeasuredFrameHolders == 0;
            if (assignedFrameBytes > framePageBytes) {
                budget.reserveDecodePages(pageAccount, reservedPageBytes + assignedFrameBytes, true, true, isAllMeasured, null);
                framePageBytes = assignedFrameBytes;
                if (metrics != null) {
                    metrics.maxMetric(PlanAnalysis.Metric.FRAME_PAGE_BYTES, framePageBytes);
                }
                updateWindowByteLimit();
                if (reserved == 0 && isAllMeasured) {
                    budget.wakeCapacityWaiters();
                }
            } else if (reserved == 0 && isAllMeasured) {
                budget.reserveDecodePages(pageAccount, reservedPageBytes + framePageBytes, true, true, true, null);
                budget.wakeCapacityWaiters();
            }
        } else {
            if (isFirstMeasure) {
                frameHolderCaps.setQuick(index, 0L);
            }
            if (isFirstMeasure && unmeasuredFrameHolders == 0) {
                final QueryBudget budget = memoryTracker.getBudget();
                if (hasMeasuredFrameCap()) {
                    budget.reserveDecodePages(pageAccount, reservedPageBytes + framePageBytes, true, true, true, null);
                    budget.wakeCapacityWaiters();
                } else if (budget.markDecodeMeasured(pageAccount)) {
                    budget.wakeCapacityWaiters();
                }
            }
        }
    }

    private boolean hasMeasuredFrameCap() {
        for (int i = 0, n = frameHolderCaps.size(); i < n; i++) {
            if (frameHolderCaps.getQuick(i) > 0) {
                return true;
            }
        }
        return false;
    }

    /**
     * Sets the pages the driver holds to {@code bytes} it reserved, letting go of the reservation of fewer pages.
     */
    private void holdPages(long bytes) {
        final long released = reservedPageBytes - bytes;
        reservedPageBytes = bytes;
        if (metrics != null) {
            metrics.maxMetric(PlanAnalysis.Metric.RESERVED_PAGE_BYTES, bytes);
        }
        if (released > 0 && memoryTracker.getBudget().releaseDecodePages(pageAccount, released)) {
            memoryTracker.getBudget().wakeCapacityWaiters();
        }
        updateWindowByteLimit();
        assert pageAccount.getBytes() == reservedPageBytes + framePageBytes;
    }

    /**
     * Bounds the decode window and warm storage pool to a share of the memory left after the decompressed pages this
     * driver holds, so a large dictionary plus decoded window plus warm spare cannot exceed a tight query memory limit.
     */
    private void updateWindowByteLimit() {
        if (baseWindowBytes > 0 && memoryTracker != null) {
            final long limit = memoryTracker.getEffectiveLimit();
            if (limit > 0) {
                final long decodePages = Math.max(reservedPageBytes + framePageBytes, memoryTracker.getBudget().getDecodePageBytes());
                if (decodePages >= limit / 2) {
                    source.limitWindowBytes(0);
                    source.freeWarmStorages();
                } else {
                    final long remaining = limit - decodePages;
                    final int drivers = Math.max(1, segment.getActiveDriverCount());
                    source.limitWindowBytes(Math.min(baseWindowBytes, remaining / 4 / drivers));
                }
            }
        }
    }

    private void openMorsel() {
        if (!isMorselOpen) {
            pipeline.setBatchByteLimit(segment.getBatchByteLimit());
            pipeline.openMorsel(ordinal);
            isMorselOpen = true;
        }
    }

    /**
     * Records the decode pages this driver will wait for if {@link QueryBudget#reserveDecodePages} parks it via
     * {@link #beforeWait()}.
     */
    void preparePageWait(long wanted, boolean isMeasured) {
        awaitedPageBytes = wanted;
        isAwaitedPageMeasured = isMeasured;
    }

    @Override
    public void beforeWait() {
        awaitedTask = task;
        park();
    }

    /**
     * Records that a release of capacity of the query woke the driver, see {@link #takeCapacityWake()}. Its gather calls
     * it under its lock.
     */
    void markCapacityWake() {
        isCapacityWoken = true;
    }

    void park() {
        assert !hasPages() : "driver parked holding decode pages [reserved=" + reservedPageBytes + ", frames=" + framePageBytes + ']';
        task.park();
    }

    /**
     * Parks the driver inside an {@link OrderedGather} wait while keeping cached decompressed pages;
     * {@link OrderedGather#evictParkedPages()} evicts its pages in place if another driver blocks on decode-page
     * capacity.
     */
    void parkKeepingPages() {
        isParkedWithPages = true;
        task.parkKeepingPages();
    }

    /**
     * Whether a release of capacity woke the driver since it last asked its gather for capacity. Its gather calls it under
     * its lock.
     */
    boolean takeCapacityWake() {
        final boolean isWoken = isCapacityWoken;
        isCapacityWoken = false;
        return isWoken;
    }

    /**
     * Parks the driver once a delivery took its pending lease, which the delivery holds until its consumer returns
     * it: the driver publishes it no more. The delivery calls it under the lock its consumer takes the lease under.
     */
    void parkPublished() {
        pending = null;
        park();
    }

    /**
     * Parks a single-segment, single-driver producer after publishing a lease while retaining its decoded lookup
     * frames across batches; {@link ReadyGather#evictParkedPages()} evicts its pages in place if another segment
     * later blocks on decode-page capacity.
     */
    void parkPublishedKeepingPages() {
        pending = null;
        isParkedWithPages = true;
        task.parkKeepingPages();
    }

    /**
     * Releases retained decode pages in place on the caller's thread when {@link ReadyGather#evictParkedPages()} or
     * {@link OrderedGather#evictParkedPages()} evicts a driver parked in {@link QueryTaskGroup.Task#IDLE_KEEPING_PAGES},
     * without running any pipeline stage. Works uniformly whether the segment uses workers, runs owner-only, is paused,
     * or has a stalled/quiescing runtime.
     */
    void evictParkedPagesInPlace(QueryTaskGroup.Task target) {
        final boolean claimedIdle = target.tryClaim(QueryTaskGroup.Task.IDLE_KEEPING_PAGES);
        if (!claimedIdle && !target.tryClaim(QueryTaskGroup.Task.READY)) {
            return;
        }
        final Task driverTask = (Task) target;
        final SegmentDelivery delivery = segment.getDelivery();
        boolean isClaimed = true;
        segment.enterRun();
        try {
            if (segment.isStopped()) {
                isClaimed = false;
                finishStoppedInPlace(driverTask);
                return;
            }
            if (isParkedWithPages) {
                isParkedWithPages = false;
                delivery.onWakeKeepingPages(this);
                letGoOfPages();
            }
            if (claimedIdle && delivery.reparkAfterPageEviction(this)) {
                isClaimed = false;
                driverTask.stopIfSegmentStopped();
                return;
            }
            if (segment.isStopped()) {
                isClaimed = false;
                finishStoppedInPlace(driverTask);
                return;
            }
            isClaimed = false;
            target.leave(QueryTaskGroup.Task.READY);
            if (segment.isStopped()) {
                driverTask.stopIfSegmentStopped();
                return;
            }
            segment.signal();
            if (segment.hasWorkers()) {
                target.launchIfReady();
            }
        } catch (Throwable th) {
            if (isClaimed) {
                try {
                    isParkedWithPages = false;
                    failDriver(driverTask.generation, driverTask.clearWait(th));
                } finally {
                    driverTask.leave(QueryTaskGroup.Task.DONE);
                    driverTask.tryCancel();
                }
            } else {
                segment.failDriver(driverTask.generation, th);
            }
        } finally {
            segment.exitRun();
        }
    }

    private void finishStoppedInPlace(Task driverTask) {
        try {
            final Throwable failure = stopDriver(driverTask.clearWait(null));
            if (failure != null) {
                segment.failDriver(driverTask.generation, failure);
            }
        } catch (Throwable th) {
            segment.failDriver(driverTask.generation, th);
        } finally {
            driverTask.leave(QueryTaskGroup.Task.DONE);
            driverTask.tryCancel();
        }
    }

    private @Nullable BatchLease pollFreeLease() {
        synchronized (freeLeases) {
            final int n = freeLeases.size();
            if (n == 0) {
                return null;
            }
            final BatchLease lease = freeLeases.getQuick(n - 1);
            freeLeases.setPos(n - 1);
            lease.setFree(false);
            return lease;
        }
    }

    @Override
    public boolean isWaitingForDecodePages() {
        return true;
    }

    /**
     * Wakes the driver, which waits for decode pages as a capacity waiter of its query, once decode pages fit;
     * returns {@code true} if the driver must keep waiting.
     */
    @Override
    public boolean onCapacityReleased() {
        final QueryTaskGroup.Task waitingTask = awaitedTask;
        final QueryBudget budget = pageAccount.getBudget();
        if (waitingTask == null || waitingTask != task || budget == null) {
            return false;
        }
        if (budget.canAdmitDecodePages(awaitedPageBytes, true, isAwaitedPageMeasured)) {
            if (AWAITED_TASK.compareAndSet(this, waitingTask, null)) {
                waitingTask.wakeIfParked();
            }
            return false;
        }
        return true;
    }

    /**
     * Returns the current execution task so a cross-segment wakeup wakes only this generation's task and never a new
     * task installed by a subsequent {@link #rewind()}.
     */
    QueryTaskGroup.Task captureTask() {
        return task;
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        aloneState = ALONE_STOPPED;
        try {
            letGoOfPages();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        } finally {
            awaitedTask = null;
            final QueryBudget budget = pageAccount.getBudget();
            if (budget != null) {
                try {
                    budget.cancelCapacityWait(this);
                    final long remaining = pageAccount.getBytes();
                    if (remaining > 0 && budget.releaseDecodePages(pageAccount, remaining)) {
                        budget.wakeCapacityWaiters();
                    }
                    budget.unregister(pageAccount);
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
        }
        failure = collectLeases(pipeline.release(failure));
        if (isStageOutputsOpen) {
            isStageOutputsOpen = false;
            failure = stageOutputs.release(failure);
        }
        if (isWindowCopierOpen) {
            isWindowCopierOpen = false;
            windowCopier.release();
        }
        if (protocolEncoder != null) {
            failure = protocolEncoder.release(failure);
        }
        isMorselOpen = false;
        isParkedWithPages = false;
        framePageRequest = 0;
        isFramePageRequestMeasured = false;
        isCapacityWoken = false;
        memoryTracker = null;
        return failure;
    }

    private void restart() {
        CairoException.rethrowCleanupFailure(collectLeases(null));
        hasFinishedInput = false;
        isParkedWithPages = false;
        framePageRequest = 0;
        isFramePageRequestMeasured = false;
        isCapacityWoken = false;
        ordinal = -1;
        aloneState = ALONE_IDLE;
    }

    /**
     * Starts the driver over for the execution its segment starts over after a count, see {@link DriverSegment#rewind()}.
     */
    void rewind() {
        framePageRequest = 0;
        isFramePageRequestMeasured = false;
        isCapacityWoken = false;
        Throwable failure = null;
        try {
            letGoOfPages();
        } catch (Throwable th) {
            failure = th;
        }
        awaitedTask = null;
        final QueryBudget budget = pageAccount.getBudget();
        if (budget != null) {
            budget.cancelCapacityWait(this);
        }
        source.rewindFilter();
        pipeline.resetStages();
        pipeline.rewindMeter();
        restart();
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * See {@link DriverSource#readWindowBytes}.
     */
    long readWindowBytes(long windowBytes) {
        return source.readWindowBytes(windowBytes);
    }

    /**
     * Wakes the driver if it is parked: its waker may find it stopped meanwhile, as another thread may end the segment.
     */
    void wakeIfParked() {
        task.wakeIfParked();
    }

    /**
     * Ends the wait that the driver registered as it returned with saved state, if any, so that it looks at the end of
     * the input again.
     */
    void wakeIfWaiting() {
        task.waitReady();
    }

    private static CairoException interruption(int state) {
        return state == SqlExecutionCircuitBreaker.STATE_TIMEOUT ? CairoException.queryTimedOut() : CairoException.queryCancelled();
    }

    /**
     * Takes back the leases that no consumer returned, once none reads them: most often the last one the driver
     * published, however many it has of an execution that published more at once.
     */
    private @Nullable Throwable collectLeases(@Nullable Throwable failure) {
        pending = null;
        spare = null;
        if (leases.size() == 0) {
            return failure;
        }
        synchronized (freeLeases) {
            for (int i = 0, n = leases.size(); i < n && freeLeases.size() < n; i++) {
                final BatchLease lease = leases.getQuick(i);
                if (!lease.isFree()) {
                    if (metrics != null) {
                        metrics.addMetric(PlanAnalysis.Metric.COLLECTED_LEASES, 1);
                    }
                    failure = lease.releaseOwners(failure);
                    putFreeLease(lease);
                }
            }
        }
        return failure;
    }

    private BatchLease newLease() {
        final BatchLease lease = new BatchLease(this, segment.getColumnCount());
        leases.add(lease);
        return lease;
    }

    private void putFreeLease(BatchLease lease) {
        assert !lease.isFree() : "a lease returned twice";
        lease.setFree(true);
        freeLeases.add(lease);
    }

    /**
     * Gives each execution a task of its own: a wakeup, a refused launch or a run of an earlier execution still holds
     * that execution's task, and so reaches neither this execution's driver nor its failure.
     */
    void markAloneIdle() {
        aloneState = ALONE_IDLE;
    }

    void renewTask() {
        launchChild1 = -1;
        launchChild2 = -1;
        aloneState = ALONE_STOPPED;
        final Task task = new Task(segment.getGeneration());
        task.park();
        this.task = task;
    }

    void setLaunchChildren(int child1, int child2) {
        this.launchChild1 = child1;
        this.launchChild2 = child2;
    }

    private void wakeLaunchChildren() {
        final int c1 = launchChild1;
        if (c1 >= 0) {
            final int c2 = launchChild2;
            launchChild1 = -1;
            launchChild2 = -1;
            segment.wakeLaunchChildren(c1, c2);
        }
    }

    /**
     * Bounds the batches of the driver's source to {@code rows} rows, as its consumer reads no more.
     */
    void limitBatchRows(int rows) {
        source.setBatchRows(rows);
    }

    private void acceptLocal(BatchView batch) {
        assert local != null;
        local.accept(driverIndex, ordinal, batch);
        if (driverIndex == 0 && segment.isWaitingForSinkLead()) {
            segment.checkSinkLeadDecided();
        }
        if (metrics != null) {
            metrics.addMetric(PlanAnalysis.Metric.SINK_BATCHES, 1);
        }
    }

    /**
     * Runs the only driver of an execution, or the leading first driver, on the consumer's thread to its next batch.
     * When {@code isDirect} is true, writes directly through {@link DriverPipeline} outputs without {@link BufferPool},
     * {@link BatchLease}, or {@link BufferOwner} refcounts.
     */
    @Nullable BatchView nextAlone(boolean isDirect) {
        final boolean isBudgetTracked = pageAccount.getBudget() != null;
        if (isBudgetTracked && !ALONE_STATE.compareAndSet(this, ALONE_IDLE, ALONE_RUNNING)) {
            return null;
        }
        Throwable thrown = null;
        try {
            if (!isDirect && pending != null) {
                spare = pending;
                pending = null;
                CairoException.rethrowCleanupFailure(spare.releaseOwners(null));
            }
            final SegmentDelivery delivery = segment.getDelivery();
            final MorselCoordinator scheduler = segment.coordinator();
            // a consumer with other work, such as the build of another join, goes back to it as a driver on a worker does
            final long yieldAt = segment.hasConsumerOtherWork() ? segment.getTicks() : Numbers.LONG_NULL;
            while (true) {
                if (segment.isStopped()) {
                    return null;
                }
                if (!isDirect && segment.isLeadOver() && !scheduler.hasPendingClaim()) {
                    return null;
                }
                if (ordinal < 0) {
                    final int claimed = scheduler.claim(this, segment.getMorselRowLimit());
                    if (claimed == MorselScheduler.UNPREPARED) {
                        return null;
                    }
                    if (claimed == MorselScheduler.EXHAUSTED) {
                        finishInput();
                        return null;
                    }
                    ordinal = claimed;
                    isMorselOpen = false;
                }
                if (!scheduler.needsMorsel(ordinal)) {
                    completeMorsel(delivery, scheduler);
                    if (!isDirect) {
                        segment.passMorsels();
                    }
                    continue;
                }
                final BatchView directBatch;
                final DriverPipeline.Step progress;
                try {
                    final boolean isAdmitted = admit(delivery);
                    assert isAdmitted : "the only driver waits for no other";
                    openMorsel();
                    if (isDirect) {
                        directBatch = pipeline.next(Long.MAX_VALUE, segment.getEnoughRows());
                        progress = null;
                    } else {
                        directBatch = null;
                        progress = delivery.produce(this);
                    }
                } catch (QueryPendingException e) {
                    letGoOfPagesFor(e);
                    throw e;
                } catch (Throwable th) {
                    final int failed = ordinal;
                    dropMorsel(th);
                    if (isDirect || local == null || segment.isDirectStreamOverride() || !MorselScheduler.isForgettableFailure(th) || local.needsMorsel(failed)) {
                        throw th;
                    }
                    // the sink ended the input before the row that failed
                    scheduler.endInput(failed);
                    scheduler.complete();
                    continue;
                }
                if (pipeline.hasEnoughInput()) {
                    scheduler.endInput();
                }
                if (isDirect) {
                    if (directBatch == null) {
                        completeMorsel(delivery, scheduler);
                    } else if (directBatch != DriverPipeline.NO_ROWS) {
                        releasePagesBeforeAloneReturn();
                        return directBatch;
                    }
                } else if (progress == DriverPipeline.Step.OUTPUT) {
                    pending = spare;
                    spare = null;
                    releasePagesBeforeAloneReturn();
                    return pending.getView();
                } else if (progress == DriverPipeline.Step.END) {
                    completeMorsel(delivery, scheduler);
                    segment.passMorsels();
                }
                segment.checkAlone();
                if (yieldAt != Numbers.LONG_NULL && segment.isYieldDue(yieldAt, false)) {
                    segment.yieldToSink();
                }
            }
        } catch (Throwable th) {
            thrown = th;
            throw th;
        } finally {
            if (isBudgetTracked) {
                aloneState = ALONE_IDLE;
                if (segment.isStopped()) {
                    final Throwable stopFailure = stopAlone(null);
                    if (thrown == null) {
                        CairoException.rethrowCleanupFailure(stopFailure);
                    } else if (stopFailure != null && stopFailure != thrown) {
                        Misc.foldCleanupFailure(thrown, stopFailure);
                    }
                }
            }
        }
    }

    /**
     * Runs the pipeline to its next output, written through the stage outputs into a lease of the driver, which the
     * driver publishes once it is the output, see {@link SegmentDelivery#produce}.
     */
    DriverPipeline.Step produceLease() {
        final BatchLease lease = acquireLease();
        spare = lease;
        lease.setOrdinal(ordinal);
        return pipeline.advance(stageOutputs, lease, segment.getEnoughRows());
    }

    /**
     * Runs the pipeline to its next output, which the local sinks take, see {@link LocalSinks}.
     */
    DriverPipeline.Step produceLocally() {
        return pipeline.advanceLocal(localOutput, local != null ? local.enoughRows() : segment.getEnoughRows());
    }

    /**
     * The producer loop: claims a morsel, admits each unit of it, runs the pipeline through the delivery, publishes its
     * batches and completes the morsel, until the driver cannot go on. Every exit from a claimed morsel leaves it, see
     * {@link #leaveMorsel}. Once no morsel is left, it runs what its delivery has the drivers do then.
     */
    private RunEnd step(boolean isConsumer) {
        final SegmentDelivery delivery = segment.getDelivery();
        final MorselCoordinator scheduler = segment.coordinator();
        final TaskWait.Scope waits = TaskWait.scope();
        // a consumer returns with the first batch it takes, so it reads the clock once a step yields none
        long runStart = isConsumer && delivery.getBatchWriterCount() > 0 ? Numbers.LONG_NULL : segment.getTicks();
        while (true) {
            if (segment.isStopped()) {
                // the query may go on without the segment, and others wait for the pages
                CairoException.rethrowCleanupFailure(stopDriver(null));
                return RunEnd.DONE;
            }
            if (isParkedWithPages) {
                isParkedWithPages = false;
                if (delivery.onWakeKeepingPages(this)) {
                    letGoOfPages();
                    if (delivery.reparkAfterPageEviction(this)) {
                        return RunEnd.PARKED;
                    }
                    continue;
                }
            }
            if (segment.isDeliveryPaused()) {
                if (hasPages() && pageAccount.getBudget() != null && memoryTracker.getEffectiveLimit() > 0) {
                    letGoOfPages();
                }
                return RunEnd.YIELDED;
            }
            // a consumer returns once it published its batch, and checks before it produces the next one
            if (!isConsumer || pending == null) {
                // only the consumer, which holds the connection, probes the socket
                final int breakerState = circuitBreaker.getState(segment.getStartTime(), -1);
                if (breakerState != SqlExecutionCircuitBreaker.STATE_OK) {
                    failDriver(task.generation, interruption(breakerState));
                    return RunEnd.DONE;
                }
            }
            if (pending != null) {
                // a delivery that parks the driver does it under its lock, after which the run touches no state of it
                final int published = delivery.publish(pending);
                if (published == SegmentDelivery.PUBLISH_HOLDS_PAGES) {
                    letGoOfPages();
                    continue;
                }
                if (published == SegmentDelivery.PUBLISH_DEFERRED) {
                    return RunEnd.PARKED;
                }
                if (published == SegmentDelivery.PUBLISH_PARKED) {
                    segment.signal();
                    return RunEnd.PARKED;
                }
                final BatchLease lease = pending;
                pending = null;
                if (published == SegmentDelivery.PUBLISH_STOPPED) {
                    addFreeLease(lease);
                    CairoException.rethrowCleanupFailure(stopDriver(null));
                    return RunEnd.DONE;
                }
                if (isConsumer) {
                    return RunEnd.YIELDED;
                }
                if (published == SegmentDelivery.PUBLISH_ACCEPTED_HEAD) {
                    segment.signal();
                }
                // a driver whose consumer keeps up with it gives its worker back too, once the batch is delivered
                if (segment.isYieldDue(runStart, false)) {
                    return RunEnd.YIELDED;
                }
            }
            if (hasFinishedInput) {
                if (driverIndex == 0 && segment.hasDeferredPeers()) {
                    segment.endLeadAndLaunchDeferredPeers();
                }
                final SegmentDelivery.Finish finish = delivery.finishNext(this);
                if (finish == SegmentDelivery.Finish.PARKED) {
                    segment.onDriverIdle();
                    return RunEnd.PARKED;
                }
                if (finish == SegmentDelivery.Finish.DONE) {
                    return RunEnd.DONE;
                }
                if (segment.isYieldDue(runStart, isConsumer)) {
                    return RunEnd.YIELDED;
                }
                continue;
            }
            if (ordinal < 0) {
                final int claimed;
                try {
                    claimed = scheduler.claim(this, segment.getMorselRowLimit());
                } catch (QueryPendingException pending) {
                    if (task.wait != null) {
                        letGoOfPagesFor(pending);
                        return RunEnd.WAIT;
                    }
                    throw pending;
                }
                if (claimed == MorselScheduler.HOLDS_PAGES) {
                    // the driver has to wait, and claims again without the pages others may wait for
                    letGoOfPages();
                    continue;
                }
                if (claimed == MorselScheduler.UNPREPARED) {
                    segment.signal();
                    return RunEnd.PARKED;
                }
                if (claimed == MorselScheduler.WAIT) {
                    return RunEnd.PARKED;
                }
                if (claimed == MorselScheduler.EXHAUSTED) {
                    segment.signal();
                    finishInput();
                    if (driverIndex == 0 && segment.hasDeferredPeers()) {
                        segment.endLeadAndLaunchDeferredPeers();
                    }
                    continue;
                }
                ordinal = claimed;
                isMorselOpen = false;
                keepFrames(delivery);
                updateWindowByteLimit();
                if (isConsumer && scheduler.hasClaimWaiters()) {
                    return RunEnd.YIELDED;
                }
            }
            if (!scheduler.needsMorsel(ordinal)) {
                final boolean isHeadReady = completeMorsel(delivery, scheduler);
                if (isConsumer && isHeadReady && delivery.getBatchWriterCount() > 0) {
                    return RunEnd.YIELDED;
                }
                if (runStart == Numbers.LONG_NULL) {
                    runStart = segment.getTicks();
                } else if (segment.isYieldDue(runStart, isConsumer)) {
                    return RunEnd.YIELDED;
                }
                continue;
            }
            final DriverPipeline.Step progress;
            final TaskWait.Sink previous = waits.enter(task);
            try {
                if (!admit(delivery)) {
                    return RunEnd.PARKED;
                }
                openMorsel();
                progress = delivery.produce(this);
            } catch (QueryPendingException e) {
                if (task.wait != null) {
                    letGoOfPagesFor(e);
                    return RunEnd.WAIT;
                }
                if (framePageRequest > 0) {
                    if (awaitFramePages(delivery)) {
                        continue;
                    }
                    return RunEnd.PARKED;
                }
                throw e;
            } catch (Throwable th) {
                final int failed = ordinal;
                final Throwable folded = task.clearWait(th);
                if (segment.failMorsel(failed, task.generation, dropMorsel(folded))) {
                    return RunEnd.DONE;
                }
                // no morsel is left, and the driver ends its part of the delivery as the others do
                continue;
            } finally {
                waits.enter(previous);
            }
            if (pipeline.hasEnoughInput()) {
                // before the driver hands over its batch, which may park it
                segment.endInput();
            }
            if (driverIndex == 0 && segment.hasDeferredPeers()) {
                if (local != null && local.isLeadComplete()) {
                    segment.launchDeferredPeers();
                } else if (scheduler.getClaimedRows() >= DriverSegment.ADMISSION_LEAD_INPUT_ROWS) {
                    segment.endLeadAndLaunchDeferredPeers();
                }
            }
            if (progress == DriverPipeline.Step.OUTPUT) {
                pending = spare;
                spare = null;
                continue;
            }
            if (progress == DriverPipeline.Step.NO_OUTPUT) {
                if (runStart == Numbers.LONG_NULL) {
                    runStart = segment.getTicks();
                } else if (segment.isYieldDue(runStart, isConsumer)) {
                    return RunEnd.YIELDED;
                }
                continue;
            }
            final boolean isHeadReady = completeMorsel(delivery, scheduler);
            if (isConsumer && isHeadReady && delivery.getBatchWriterCount() > 0) {
                return RunEnd.YIELDED;
            }
            if (runStart == Numbers.LONG_NULL) {
                runStart = segment.getTicks();
            } else if (segment.isYieldDue(runStart, isConsumer)) {
                return RunEnd.YIELDED;
            }
        }
    }

    /**
     * The admission of the decoded frames of a frame lookup that runs in a driver's pipeline, which the driver's task
     * offers as the task-wait sink of the run, see {@link FrameReader#enterStep()}.
     */
    public interface FrameAdmission {
        /**
         * Whether {@code lookup} may decode frames in the driver's morsel; false when it must return with saved state.
         */
        boolean admitFrames(FrameReader lookup);

        /**
         * Measures what the frames {@code lookup} decoded in its step take, see {@link #admitFrames}.
         */
        void measureFrames(FrameReader lookup);
    }

    /**
     * How a run of the driver ended, see {@link #step}: the driver ended; a delivery or the scheduler parked it under
     * its lock; it yielded and is ready again; or it returned with saved state after registering a task wait.
     */
    private enum RunEnd {
        DONE, PARKED, YIELDED, WAIT
    }

    private final class Task extends QueryTaskGroup.Task implements TaskWait.Sink, FrameAdmission {
        // the execution of the segment the task runs the driver for
        private final long generation;
        private final Runnable waitReady = this::waitReady;
        private volatile TaskWait wait;

        private Task(long generation) {
            super(segment);
            this.generation = generation;
        }

        @Override
        public void accept(TaskWait wait) {
            assert isRunning() && this.wait == null;
            if (wait instanceof TaskWaitRegistration registration) {
                registration.bindRuntime(segment.getDispatcherRuntime());
            }
            this.wait = wait;
        }

        @Override
        public boolean admitFrames(FrameReader lookup) {
            return BatchDriver.this.admitFrames(lookup);
        }

        @Override
        public void measureFrames(FrameReader lookup) {
            BatchDriver.this.measureFrames(lookup);
        }

        @Override
        void leave(int next) {
            super.leave(next);
            if (segment.isStopped()) {
                segment.signal();
            }
        }

        @Override
        void onStop() {
            CairoException.rethrowCleanupFailure(stopDriver(clearWait(null)));
        }

        @Override
        void recordFailure(Throwable failure) {
            failDriver(generation, failure);
        }

        /**
         * The helping consumer regains control after one batch to check delivery and backpressure.
         */
        @Override
        void run(boolean isConsumer) {
            wakeLaunchChildren();
            final RunEnd end;
            final SuspensionScope.CarrierScope scope = SuspensionScope.scope();
            final FiberCancellationSignal previousStop = SuspensionScope.getSupplementalCancellationSignal(scope);
            final long previousStopGeneration = SuspensionScope.getSupplementalCancellationSignalGeneration(scope);
            final DriverScope driverScope = ACTIVE_DRIVER.get();
            final BatchDriver previousDriver = driverScope.current;
            driverScope.current = BatchDriver.this;
            final HeldWork previousHeld = HeldWork.enter(null);
            segment.enterStopSignal(scope);
            try {
                if (wait != null) {
                    final int reason = wait.getReason();
                    CairoException.rethrowCleanupFailure(clearWait(null));
                    if (reason == FiberWaitCoordinator.REASON_CANCEL || reason == FiberWaitCoordinator.REASON_SHUTDOWN) {
                        throw CairoException.queryCancelled();
                    }
                }
                end = step(isConsumer);
                if (end == RunEnd.WAIT) {
                    if (driverIndex == 0 && segment.hasDeferredPeers() && segment.onDeferredPeerWaitOver()) {
                        segment.endLeadAndLaunchDeferredPeers();
                    }
                    final int currentOrdinal = ordinal;
                    // a stop cannot release the wait while the run arms it
                    beginArming();
                    wait.arm(waitReady);
                    if (!endArming()) {
                        if (!segment.isStopped() && isConsumer) {
                            launchIfReady();
                        }
                    } else if (segment.coordinator().isInputEnded(currentOrdinal)) {
                        // the input ended before the task waited, which its end did not wake
                        waitReady();
                    }
                    stopIfSegmentStopped();
                    segment.signal();
                    return;
                }
            } catch (Throwable th) {
                try {
                    failDriver(generation, clearWait(th));
                } finally {
                    leave(DONE);
                }
                return;
            } finally {
                // the run may have moved to another carrier
                HeldWork.enter(previousHeld);
                ACTIVE_DRIVER.get().current = previousDriver;
                SuspensionScope.enterSupplementalCancellationSignal(previousStop, previousStopGeneration);
            }
            switch (end) {
                case DONE -> {
                    try {
                        CairoException.rethrowCleanupFailure(clearWait(null));
                    } catch (Throwable th) {
                        failDriver(generation, th);
                    } finally {
                        // Set DONE before signalling so an owner waking on completion sees the task already ended.
                        super.leave(DONE);
                        segment.signal();
                    }
                }
                case YIELDED -> {
                    leave(READY);
                    if (segment.isStopped()) {
                        stopIfSegmentStopped();
                    } else if (isConsumer) {
                        launchIfReady();
                    } else {
                        segment.signal();
                    }
                }
                default -> stopIfSegmentStopped();
            }
        }

        private @Nullable Throwable clearWait(@Nullable Throwable failure) {
            final TaskWait registration = wait;
            wait = null;
            return Misc.freeBestEffort(failure, registration);
        }

        private void stopIfSegmentStopped() {
            if (segment.isStopped()) {
                try {
                    stop();
                } catch (Throwable th) {
                    failDriver(generation, th);
                }
                segment.signal();
            }
        }

        private void waitReady() {
            if (wakeIfWaiting()) {
                segment.signal();
            }
        }
    }

    private static final class DriverScope {
        private @Nullable BatchDriver current;
    }
}

@SuppressWarnings("unused")
abstract class BatchDriverLhsPadding {
    long p00, p01, p02, p03, p04, p05, p06, p07;
    long p08, p09, p10, p11, p12, p13, p14, p15;
}

abstract class BatchDriverHotFields extends BatchDriverLhsPadding {
    volatile int aloneState = BatchDriver.ALONE_STOPPED;
    volatile QueryTaskGroup.Task awaitedTask;
    // the decode pages the driver waits for as a capacity waiter of its query, and whether it measured them, see
    // BatchDriver#preparePageWait()
    volatile long awaitedPageBytes;
    volatile boolean isAwaitedPageMeasured;
}

@SuppressWarnings("unused")
abstract class BatchDriverRhsPadding extends BatchDriverHotFields {
    long p16, p17, p18, p19, p20, p21, p22, p23;
    long p24, p25, p26, p27, p28, p29, p30, p31;
}
