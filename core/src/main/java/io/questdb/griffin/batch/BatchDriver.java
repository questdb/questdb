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
import io.questdb.std.LongList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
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
 * Under a memory limit the decoded frames of its frame lookups stay with it across morsels, see {@link #leaveMorsel}, and
 * a decode or a charge of the query that needs their memory takes them back between morsels, see {@link #reclaim()}.
 */
final class BatchDriver implements QueryBudget.CapacityWaiter, QueryBudget.Reclaimable, QuietCloseable {
    // the frame lookups of the pipeline hold decoded frames that the driver's morsel reads, see frameState
    private static final int FRAMES_IN_USE = 1;
    // the frame lookups hold decoded frames between morsels, which a reclaim may take, see reclaim()
    private static final int FRAMES_KEPT = 2;
    private static final int FRAMES_NONE = 0;
    // a reclaim lets go of the frames the driver kept
    private static final int FRAMES_RECLAIMING = 3;
    // the leases the driver may publish again, which consumers return from their threads
    private final ObjList<BatchLease> freeLeases = new ObjList<>();
    // the bytes of decoded frames each lookup of frameHolders reserved beside the pages of a decode, see admitFrames
    private final LongList frameHolderCaps = new LongList();
    // the frame lookups of the pipeline that hold decoded frames under the driver's frame pages, see admitFrames
    private final ObjList<FrameLookup> frameHolders = new ObjList<>();
    // who may touch the frames of frameHolders and the frame pages: the driver while they are in use or none, a reclaim
    // while it takes the frames the driver kept, see reclaim()
    private final AtomicInteger frameState = new AtomicInteger(FRAMES_NONE);
    private final ObjList<BatchLease> leases = new ObjList<>();
    private final int driverIndex;
    // the local sinks of a segment whose operators may keep the consumer's state, or null
    private final @Nullable LocalSinks local;
    private final Consumer<BatchView> localOutput = this::acceptLocal;
    // the driver's registration in the budget of its query under a memory limit, which holds the decode pages it
    // reserved, those of its windows and those of its frames
    private final QueryBudget.Handle pageAccount = new QueryBudget.Handle(QueryBudget.Kind.DECODE_DRIVER, this);
    private final DriverPipeline pipeline;
    private final DriverSegment segment;
    private final DriverSource source;
    // the outputs of the pipeline's stages when the driver publishes its batches to the segment's delivery
    private final StageOutputs stageOutputs;
    private final AtomicReference<QueryTaskGroup.Task> awaitedTask = new AtomicReference<>();
    private volatile Task task;
    // the decode pages the driver waits for as a capacity waiter of its query, and whether it measured them, see
    // preparePageWait()
    private volatile long awaitedPageBytes;
    private SqlExecutionCircuitBreakerWrapper circuitBreaker;
    // the most bytes the decoded frames of a lookup of the pipeline took at once in this execution, see measureFrames
    private long frameBytesPeak;
    // the decompressed pages of the frames the lookups of the driver's pipeline decode in its morsel, see admitFrames
    private volatile long framePageBytes;
    // the most frame pages the driver reserved in this execution
    private long framePagePeak;
    // the times a reclaim took the frames the driver kept in this execution
    private volatile long frameReclaims;
    // the frame pages a lookup asked for that the delivery did not admit, which the driver waits for, and whether the
    // execution had measured them
    private long framePageRequest;
    private boolean isFramePageRequestMeasured;
    // whether the driver sized the rows of its reads from what their batches took since sizeReads(), see sizeBatches
    private boolean hasSizedReads;
    private volatile boolean isAwaitedPageMeasured;
    // whether a release of capacity of the query woke the driver, which its next admission in its gather tells, see
    // OrderedGather.onCapacityReleased()
    private boolean isCapacityWoken;
    private boolean isMorselOpen;
    // whether the driver sized the rows of its current read
    private boolean isReadSized;
    private MemoryTracker memoryTracker;
    // the morsels the driver completed in this execution
    private long morsels;
    private int ordinal;
    // the test hook of the execution's engine that runs each time the driver parks for the pages of others, or null
    private @Nullable Runnable pageWaitObserver;
    // the windows whose pages the driver waited for, and the most pages it reserved for a window, in this execution
    private long pageWaits;
    private BatchLease pending;
    // the bytes the operators wrote into the largest batch of the current read and into all of them, and its rows
    private long readBatchBytes;
    private long readBytes;
    private long readRows;
    // the decompressed pages the driver reserved in its tracker for the windows of its morsel, see admitPages
    private long reservedPageBytes;
    private long reservedPagePeak;
    // the most bytes a batch of a read the driver sized took in this execution, and the most rows such a read took
    private long sizedBatchBytes;
    private long sizedReadRows;
    // the lease the driver produces into, or gets for its next output
    private BatchLease spare;

    /**
     * The driver {@code driverIndex} of {@code segment}, which owns {@code source} and runs {@code operators} over it, of
     * which it owns the first {@code ownedCount}, delivering to {@code local}, the segment's local sinks, in an execution
     * that chooses them.
     */
    BatchDriver(DriverSegment segment, int driverIndex, DriverSource source, ObjList<BatchOperator> operators, int ownedCount,
                @Nullable LocalSinks local) {
        this.segment = segment;
        this.driverIndex = driverIndex;
        this.source = source;
        this.local = local;
        this.pipeline = new DriverPipeline(source, operators, ownedCount, local != null);
        this.stageOutputs = new StageOutputs(segment.getPool(), operators);
    }

    @Override
    public void close() {
        Throwable failure = Misc.freeBestEffort(null, pipeline);
        failure = Misc.freeObjListBestEffort(failure, leases);
        leases.clear();
        resetLeases();
        failure = Misc.freeBestEffort(failure, stageOutputs);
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
            freeLeases.add(lease);
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    int getDriverIndex() {
        return driverIndex;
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

    DriverPipeline getPipeline() {
        return pipeline;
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

    boolean isRunning() {
        return task.isRunning();
    }

    boolean isWaiting() {
        return task.isWaiting();
    }

    void dispatchIfReady() {
        task.launchIfReady();
    }

    /**
     * Opens the driver's pipeline as steps of {@code open}, the open of its segment's execution.
     */
    void beginOpen(BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        renewTask();
        final CairoEngine engine = executionContext.getCairoEngine();
        if (circuitBreaker == null) {
            circuitBreaker = new SqlExecutionCircuitBreakerWrapper(engine, engine.getConfiguration().getCircuitBreakerConfiguration());
        }
        circuitBreaker.init(executionContext.getCircuitBreaker());
        memoryTracker = executionContext.getMemoryTracker();
        pageWaitObserver = engine.getBatchTestHooks().getPageWaitObserver();
        frameBytesPeak = 0;
        framePagePeak = 0;
        frameReclaims = 0;
        morsels = 0;
        pageWaits = 0;
        reservedPagePeak = 0;
        sizedBatchBytes = 0;
        sizedReadRows = 0;
        if (memoryTracker != null && memoryTracker.hasLimit()) {
            memoryTracker.getBudget().register(pageAccount);
        }
        stageOutputs.open(memoryTracker);
        pipeline.beginOpen(open);
        open.then(this::finishOpen);
    }

    private void finishOpen(BatchOpen open) {
        sizeReads();
        restart();
    }

    /**
     * Claims the next morsel of the source, under the driver's task wait: a claim of a lane reads the serial input,
     * which may wait.
     */
    boolean claim(int maxRows) {
        final TaskWait.Sink previous = TaskWait.enter(task);
        try {
            return source.claimNext(maxRows);
        } finally {
            TaskWait.enter(previous);
        }
    }

    boolean hasPendingWait() {
        return task.wait != null;
    }

    boolean openFirstScanMorsel() {
        if (ordinal < 0) {
            ordinal = segment.scheduler().claim(this, segment.getDelivery().morselRowLimit());
            if (ordinal < 0) {
                assert ordinal == MorselScheduler.EXHAUSTED;
                return false;
            }
            isMorselOpen = false;
        }
        openMorsel();
        return true;
    }

    /**
     * Admits the decoded frames of {@code lookup}, a frame lookup of the driver's pipeline that starts a step, under a
     * memory limit: its frames join the driver's reservation of decode pages, which the driver keeps across morsels,
     * see {@link #leaveMorsel}. It reserves the pages a decode holds while it decodes, see
     * {@link FrameLookup#getDecodePageBytes()}, and the bytes the decoded frames of a lookup of its table took at once
     * in this execution, see {@link FrameLookup#getFrameBytes()}, and keeps decoded no more than those beside the frames
     * it reads, see {@link FrameLookup#capFrames}; what they take past that its steps measure, see
     * {@link #measureFrames}. The first lookup of a morsel reserves through the delivery, so fewer drivers hold whole
     * decoded frames at once: the head of an ordered gather always may, as does the one driver of an execution, and,
     * until a lookup of the table measured its frames, only those. False when the delivery did not admit them: the
     * lookup then returns with saved state, holding no frame, and the driver waits for the pages before it runs the
     * step again, see {@link #awaitFramePages}. A further lookup of the morsel adds its pages to the driver's, which the
     * gate admitted.
     */
    private boolean admitFrames(FrameLookup lookup) {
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
        if (frameHolders.size() > 0) {
            // the reservation of a driver that the gate admitted for its morsel goes as far as its lookups need
            memoryTracker.getBudget().reserveDecodePages(pageAccount, reservedPageBytes + framePageBytes + bytes, true, true, true, null);
            framePageBytes += bytes;
        } else if (framePageBytes < bytes) {
            if (!segment.getDelivery().admitPages(ordinal, this, reservedPageBytes + bytes, frames > 0, false)) {
                framePageRequest = bytes;
                isFramePageRequestMeasured = frames > 0;
                return false;
            }
            framePageBytes = bytes;
        }
        // the first lookup of the morsel holds what the driver waited for, which may be more than it asks for now
        final long cap = (frameHolders.size() == 0 ? framePageBytes : bytes) - pages;
        frameState.set(FRAMES_IN_USE);
        frameHolders.add(lookup);
        frameHolderCaps.add(cap);
        // frames no lookup measured yet the step keeps as it reads them, so it decodes none twice, and measures them
        lookup.capFrames(cap > 0 ? cap : Long.MAX_VALUE);
        framePagePeak = Math.max(framePagePeak, framePageBytes);
        return true;
    }

    /**
     * Admits the next unit of the claimed morsel through {@code delivery} before the driver produces it: the next
     * decode window, whose pages it reserves first, and which the delivery may shorten, or a morsel the source reads
     * without windows, whose operators write what they own for each of its rows.
     */
    private boolean admit(SegmentDelivery delivery) {
        final int windowRows = source.pendingWindowRows();
        if (windowRows > 0) {
            return admitPages(delivery, windowRows) && delivery.admitWindow(ordinal, this, source, windowRows);
        }
        if (isMorselOpen) {
            return true;
        }
        final int rows = source.claimedRows();
        return rows == 0 || delivery.admitMorsel(ordinal, this, rows);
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
        final long wanted = source.pendingPageBytes(windowRows);
        final long held = reservedPageBytes;
        if (wanted <= held) {
            holdPages(wanted);
            return true;
        }
        if (framePageBytes > 0) {
            // the frames of the lookups stay with the driver until it leaves the morsel, so a driver that holds them
            // goes on as the head does rather than keep others waiting for its morsel
            memoryTracker.getBudget().reserveDecodePages(pageAccount, wanted + framePageBytes, true, true, true, null);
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
        // Increment pageWaits and snapshot the observer BEFORE parking so the driver touches none of its own fields
        // after admitPages() parks it and makes it visible to wakeups on another worker.
        final Runnable observer = pageWaitObserver;
        pageWaits++;
        if (delivery.admitPages(ordinal, this, wanted, true, true)) {
            pageWaits--;
            holdPages(wanted);
            return true;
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
        final Runnable observer = pageWaitObserver;
        pageWaits++;
        if (delivery.admitPages(ordinal, this, wanted, isFramePageRequestMeasured, true)) {
            pageWaits--;
            framePageBytes = wanted;
            return true;
        }
        if (observer != null) {
            observer.run();
        }
        return false;
    }

    /**
     * Records a failure of the driver in execution {@code generation} once it left its morsel, see {@link #leaveMorsel}.
     */
    private void failDriver(long generation, Throwable failure) {
        segment.failDriver(generation, leaveMorsel(failure));
    }

    /**
     * Leaves the claimed morsel, however the driver leaves it: at its end, when it fails, or when the driver fails. It
     * lets go of the pages the morsel's windows hold and of their reservation, which wakes the drivers and exchanges that
     * wait for that capacity: a reservation that outlived its morsel would keep a driver that waits for pages parked
     * while the consumer waits for that driver's morsel. At the morsel's end the frames of its lookups stay decoded for
     * the next morsel, which may read them again, under their reservation: until then they are the driver's to keep, see
     * {@link #keepFrames}, and the query's to take back, see {@link #reclaim()}. A driver that fails ends, and lets go of
     * the frames and of what its source decoded at once. Returns {@code failure}, the failure of the morsel or the driver
     * if any, with the failure to let go of the pages folded in.
     */
    private @Nullable Throwable leaveMorsel(@Nullable Throwable failure) {
        try {
            source.forgetPages();
            long held = reservedPageBytes;
            reservedPageBytes = 0;
            boolean hasKeptFrames = false;
            if (failure == null && frameHolders.size() > 0 && memoryTracker.getBudget().isFrameKeepingAllowed()) {
                frameState.set(FRAMES_KEPT);
                hasKeptFrames = true;
            } else {
                held += dropFrames();
                if (failure != null) {
                    if (source.isHeld()) {
                        source.finishFrame();
                    }
                    source.releaseSpareMemory();
                }
            }
            if (held > 0) {
                releasePages(held);
            } else if (hasKeptFrames && memoryTracker != null) {
                // Transitioning frames from FRAMES_IN_USE to FRAMES_KEPT makes them reclaimable; wake capacity
                // waiters so drivers blocked on this driver's frame pages can reclaim and proceed.
                memoryTracker.getBudget().wakeCapacityWaiters();
            }
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        ordinal = -1;
        return failure;
    }

    /**
     * Lets go of the decoded frames of the driver's lookups once the driver holds them as its own, see
     * {@link #holdFrames()}, and returns the frame pages reserved for them.
     */
    private long dropFrames() {
        holdFrames();
        final long held = releaseFrames();
        frameState.set(FRAMES_NONE);
        return held;
    }

    /**
     * Takes back the frames the driver kept between morsels, unless a reclaim took them meanwhile, see
     * {@link #reclaim()}, and returns whether the driver holds frames.
     */
    private boolean holdFrames() {
        while (true) {
            final int state = frameState.get();
            if (state == FRAMES_RECLAIMING) {
                // a reclaim lets go of frames and does not wait
                Os.pause();
            } else if (state != FRAMES_KEPT || frameState.compareAndSet(FRAMES_KEPT, FRAMES_IN_USE)) {
                return state != FRAMES_NONE;
            }
        }
    }

    /**
     * Keeps the frames the driver kept since its last morsel for the morsel it claimed when its delivery lets it read
     * them there, see {@link SegmentDelivery#keepPages}: the head of an ordered gather always may, other drivers within
     * the share of the pages. Otherwise the driver lets go of them, and its lookups admit their frames again as they
     * start their steps, see {@link #admitFrames}.
     */
    private void keepFrames(SegmentDelivery delivery) {
        if (!holdFrames()) {
            return;
        }
        long decoded = 0;
        for (int i = 0, n = frameHolders.size(); i < n; i++) {
            decoded += frameHolders.getQuick(i).getDecodedFrameBytes();
        }
        if (!delivery.keepPages(ordinal, this, decoded)) {
            releasePages(releaseFrames());
            frameState.set(FRAMES_NONE);
        }
    }

    /**
     * Lets go of the pages the source keeps for the windows of its morsel, of the frames its lookups decoded, and of
     * their reservation, which wakes the exchanges and drivers that wait for capacity.
     */
    private void letGoOfPages() {
        source.forgetPages();
        final long held = reservedPageBytes + dropFrames();
        reservedPageBytes = 0;
        releasePages(held);
    }

    /**
     * Lets go of the decoded frames of the driver's lookups, which the caller holds, and returns their reservation.
     */
    private long releaseFrames() {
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
        }
        final long held = framePageBytes;
        framePageBytes = 0;
        CairoException.rethrowCleanupFailure(failure);
        return held;
    }

    /**
     * Lets go of the reservation of {@code held} bytes of decode pages, which wakes the exchanges and drivers that wait
     * for capacity.
     */
    private void releasePages(long held) {
        if (memoryTracker != null && memoryTracker.getBudget().releaseDecodePages(pageAccount, held)) {
            memoryTracker.getBudget().wakeCapacityWaiters();
        }
    }

    /**
     * Measures what the decoded frames of {@code lookup}, a frame lookup of the driver's pipeline whose frames are under
     * the driver's frame pages and that ends a step, took at once since its last measure, and reserves what they took
     * past its frame pages without admission, as the frames are decoded already, letting them stay decoded: the
     * reservation of the lookup bounds what its frames hold.
     */
    private void measureFrames(FrameLookup lookup) {
        // only a lookup that holds frames under the driver's frame pages measures them
        final int index = frameHolders.indexOf(lookup);
        assert index >= 0;
        final long frames = lookup.measureFrames();
        frameBytesPeak = Math.max(frameBytesPeak, frames);
        final long extra = frames - frameHolderCaps.getQuick(index);
        if (extra > 0) {
            memoryTracker.getBudget().reserveDecodePages(pageAccount, reservedPageBytes + framePageBytes + extra, true, true, true, null);
            framePageBytes += extra;
            framePagePeak = Math.max(framePagePeak, framePageBytes);
            frameHolderCaps.setQuick(index, frames);
            lookup.capFrames(frames);
        }
    }

    /**
     * Sets the pages the driver holds to {@code bytes} it reserved, letting go of the reservation of fewer pages.
     */
    private void holdPages(long bytes) {
        final long released = reservedPageBytes - bytes;
        reservedPageBytes = bytes;
        reservedPagePeak = Math.max(reservedPagePeak, bytes);
        if (released > 0 && memoryTracker.getBudget().releaseDecodePages(pageAccount, released)) {
            memoryTracker.getBudget().wakeCapacityWaiters();
        }
        // the driver reads its frames while it admits a window, so no reclaim changes them meanwhile
        assert pageAccount.getBytes() == reservedPageBytes + framePageBytes;
    }

    /**
     * Sizes the batches the source reads next from what the operators wrote into pooled buffers for each row of one
     * read, over every batch they published from its rows, so that a batch takes at most its share of the query's
     * memory however wide its rows are and however many batches a read yields: from the largest of those batches while
     * each fits the share, as the operators then split the output of a read into batches that fit it, and from all of
     * them together once one does not, as the output of a read must then fit the share whole.
     */
    private void sizeBatches(BatchLease lease) {
        final long served = source.takeServedRows();
        if (served > 0) {
            readRows = served;
            readBytes = 0;
            readBatchBytes = 0;
            isReadSized = hasSizedReads;
            if (isReadSized) {
                sizedReadRows = Math.max(sizedReadRows, served);
            }
        }
        final long written = lease.getWrittenBytes();
        readBytes += written;
        readBatchBytes = Math.max(readBatchBytes, written);
        if (isReadSized) {
            sizedBatchBytes = Math.max(sizedBatchBytes, written);
        }
        final long byteLimit = memoryTracker != null ? memoryTracker.getBudget().getBatchByteLimit() : 0;
        if (readRows > 0 && byteLimit > 0) {
            final long bytes = readBatchBytes <= byteLimit ? readBatchBytes : readBytes;
            source.setBatchRows(DriverSegment.batchRows(byteLimit, (bytes + readRows - 1) / readRows));
            hasSizedReads = true;
        }
    }

    private void openMorsel() {
        if (!isMorselOpen) {
            source.openMorsel();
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
        awaitedTask.set(task);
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
        task.park();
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

    private @Nullable BatchLease pollFreeLease() {
        synchronized (freeLeases) {
            final int n = freeLeases.size();
            if (n == 0) {
                return null;
            }
            final BatchLease lease = freeLeases.getQuick(n - 1);
            freeLeases.setPos(n - 1);
            return lease;
        }
    }

    /**
     * The pages the driver reserved for the frames it keeps between morsels, which a reclaim takes back at once, see
     * {@link #reclaim()}; 0 while a morsel of the driver reads them, or the driver holds none.
     */
    @Override
    public long getReclaimableBytes() {
        return frameState.get() == FRAMES_KEPT ? framePageBytes : 0;
    }

    /**
     * Wakes the driver, which waits for decode pages as a capacity waiter of its query, once decode pages fit;
     * returns {@code true} if the driver must keep waiting.
     */
    @Override
    public boolean onCapacityReleased() {
        final QueryTaskGroup.Task waitingTask = awaitedTask.get();
        final QueryBudget budget = pageAccount.getBudget();
        if (waitingTask == null || waitingTask != task || budget == null) {
            return false;
        }
        if (!isAwaitedPageMeasured || awaitedPageBytes <= budget.availableDecodePageBytes(true)) {
            if (awaitedTask.compareAndSet(waitingTask, null)) {
                waitingTask.wakeIfParked();
            }
            return false;
        }
        return true;
    }

    /**
     * Lets go of the frames the driver kept between morsels, and of their pages, which a decode or a charge of the query
     * needs, at once on the caller's thread: no morsel of the driver reads them, and the driver takes them back only
     * through {@link #holdFrames()}, which waits for the reclaim. Frames a morsel reads stay.
     */
    /**
     * Returns the current execution task so a cross-segment wakeup wakes only this generation's task and never a new
     * task installed by a subsequent {@link #rewind()}.
     */
    QueryTaskGroup.Task captureTask() {
        return task;
    }

    @Override
    public void reclaim() {
        if (frameState.compareAndSet(FRAMES_KEPT, FRAMES_RECLAIMING)) {
            Throwable failure = null;
            long held = framePageBytes;
            try {
                held = releaseFrames();
            } catch (Throwable th) {
                failure = th;
            } finally {
                try {
                    if (held > 0) {
                        memoryTracker.getBudget().releaseDecodePages(pageAccount, held);
                    }
                    frameReclaims++;
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                } finally {
                    frameState.set(FRAMES_NONE);
                }
            }
            CairoException.rethrowCleanupFailure(failure);
        }
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        try {
            letGoOfPages();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        } finally {
            awaitedTask.set(null);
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
        failure = pipeline.release(failure);
        for (int i = 0, n = leases.size(); i < n; i++) {
            failure = leases.getQuick(i).releaseOwners(failure);
        }
        failure = stageOutputs.release(failure);
        resetLeases();
        isMorselOpen = false;
        memoryTracker = null;
        return failure;
    }

    private void restart() {
        resetLeases();
        ordinal = -1;
        task.park();
    }

    /**
     * Starts the driver over for the execution its segment starts over after a count, see {@link DriverSegment#rewind()}.
     */
    void rewind() {
        letGoOfPages();
        awaitedTask.set(null);
        final QueryBudget budget = pageAccount.getBudget();
        if (budget != null) {
            budget.cancelCapacityWait(this);
        }
        source.rewindFilter();
        renewTask();
        restart();
    }

    /**
     * Sizes the reads of the driver's source for the segment's delivery: the decoded storage a window may take and the
     * rows of the first batches.
     */
    void sizeReads() {
        readRows = 0;
        isReadSized = false;
        hasSizedReads = false;
        source.setBatchRows(segment.firstBatchRows());
        source.setWindowByteLimit(segment.getDelivery().decodeWindowBytes());
    }

    void readDecodeEvidence(ExchangeEvidence sink) {
        source.addDecodeEvidence(sink);
        sink.addPages(pageWaits, reservedPagePeak);
        sink.addFrames(frameBytesPeak, framePagePeak, frameReclaims);
        sink.addMorsels(morsels);
        sink.addSizedReads(sizedBatchBytes, sizedReadRows);
    }

    /**
     * See {@link DriverSource#readWindowBytes}.
     */
    long readWindowBytes(long windowBytes) {
        return source.readWindowBytes(windowBytes);
    }

    /**
     * Stops the driver unless a run owns it. False while it runs: the run stops at its next checkpoint, and its end
     * signals the consumer.
     */
    boolean stop() {
        return task == null || task.stop();
    }

    void wake() {
        final boolean isWoken = task.wakeIfParked();
        assert isWoken;
    }

    /**
     * Wakes the driver if it is parked: a waker outside the consumer's thread may find it stopped meanwhile.
     */
    void wakeIfParked() {
        task.wakeIfParked();
    }

    private static CairoException interruption(int state) {
        return state == SqlExecutionCircuitBreaker.STATE_TIMEOUT ? CairoException.queryTimedOut() : CairoException.queryCancelled();
    }

    private BatchLease newLease() {
        final BatchLease lease = new BatchLease(this, segment.getColumnCount());
        leases.add(lease);
        return lease;
    }

    /**
     * Gives each execution a task of its own: a wakeup, a refused launch or a run of an earlier execution still holds
     * that execution's task, and so reaches neither this execution's driver nor its failure.
     */
    private void renewTask() {
        task = new Task(segment.getGeneration());
    }

    private void resetLeases() {
        pending = null;
        spare = null;
        synchronized (freeLeases) {
            freeLeases.clear();
            freeLeases.addAll(leases);
        }
    }

    private void acceptLocal(BatchView batch) {
        assert local != null;
        local.accept(driverIndex, ordinal, batch);
    }

    /**
     * Runs the pipeline to its next output, written through the stage outputs into a lease of the driver, which the
     * driver publishes once it is the output, see {@link SegmentDelivery#produce}.
     */
    DriverPipeline.Step produceLease() {
        final BatchLease lease = acquireLease();
        spare = lease;
        lease.setOrdinal(ordinal);
        stageOutputs.setBufferRows(source.getBatchRows());
        return pipeline.advance(stageOutputs, lease);
    }

    /**
     * Runs the pipeline to its next output, which the local sinks take, see {@link LocalSinks}.
     */
    DriverPipeline.Step produceLocally() {
        return pipeline.advanceLocal(localOutput);
    }

    /**
     * The producer loop: claims a morsel, admits each unit of it, runs the pipeline through the delivery, publishes its
     * batches and completes the morsel, until the driver cannot go on. Every exit from a claimed morsel leaves it, see
     * {@link #leaveMorsel}.
     */
    private RunEnd step(boolean isConsumer) {
        final SegmentDelivery delivery = segment.getDelivery();
        final MorselScheduler scheduler = segment.scheduler();
        final TaskWait.Scope waits = TaskWait.scope();
        // a consumer returns with the first batch it takes, so it reads the clock once a step yields none
        long runStart = isConsumer && delivery.getBatchWriterCount() > 0 ? Numbers.LONG_NULL : segment.getTicks();
        while (true) {
            if (segment.isStopped()) {
                return RunEnd.DONE;
            }
            if (segment.isDeliveryPaused()) {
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
                    return RunEnd.DONE;
                }
                if (isConsumer) {
                    return RunEnd.YIELDED;
                }
                if (published == SegmentDelivery.PUBLISH_ACCEPTED_HEAD) {
                    segment.signal();
                }
                // a driver whose consumer keeps up with it gives its worker back too, once the batch is delivered
                if (segment.isYieldDue(runStart)) {
                    return RunEnd.YIELDED;
                }
            }
            if (ordinal < 0) {
                final int claimed;
                try {
                    claimed = scheduler.claim(this, delivery.morselRowLimit());
                } catch (QueryPendingException pending) {
                    if (task.wait != null) {
                        return RunEnd.WAIT;
                    }
                    throw pending;
                }
                if (claimed == MorselScheduler.WAIT) {
                    return RunEnd.PARKED;
                }
                segment.signal();
                if (claimed == MorselScheduler.EXHAUSTED) {
                    // the driver's last morsel ended: what it kept for the next goes
                    letGoOfPages();
                    source.releaseSpareMemory();
                    return RunEnd.DONE;
                }
                ordinal = claimed;
                isMorselOpen = false;
                keepFrames(delivery);
                if (isConsumer && scheduler.hasClaimWaiters()) {
                    return RunEnd.YIELDED;
                }
            }
            if (!admit(delivery)) {
                return RunEnd.PARKED;
            }
            final DriverPipeline.Step progress;
            try {
                openMorsel();
                final TaskWait.Sink previous = waits.enter(task);
                try {
                    progress = delivery.produce(this);
                } finally {
                    waits.enter(previous);
                }
            } catch (QueryPendingException e) {
                if (task.wait != null) {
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
                // a batch the failure kept from its consumer lets go of what it read
                final Throwable cleanup = spare != null ? spare.releaseOwners(null) : null;
                if (cleanup != null) {
                    Misc.foldCleanupFailure(th, cleanup);
                }
                final int failed = ordinal;
                segment.failMorsel(failed, task.generation, leaveMorsel(th));
                return RunEnd.DONE;
            }
            if (progress == DriverPipeline.Step.OUTPUT) {
                pending = spare;
                spare = null;
                sizeBatches(pending);
                continue;
            }
            if (progress == DriverPipeline.Step.NO_OUTPUT) {
                if (runStart == Numbers.LONG_NULL) {
                    runStart = segment.getTicks();
                } else if (segment.isYieldDue(runStart)) {
                    return RunEnd.YIELDED;
                }
                continue;
            }
            if (source.isHeld()) {
                source.finishFrame();
            }
            final int completed = ordinal;
            morsels++;
            CairoException.rethrowCleanupFailure(leaveMorsel(null));
            if (delivery.complete(completed)) {
                segment.signal();
            }
            scheduler.complete();
        }
    }

    /**
     * The admission of the decoded frames of a frame lookup that runs in a driver's pipeline, which the driver's task
     * offers as the task-wait sink of the run, see {@link FrameLookup#enterStep()}.
     */
    interface FrameAdmission {
        /**
         * Whether {@code lookup} may decode frames in the driver's morsel; false when it must return with saved state.
         */
        boolean admitFrames(FrameLookup lookup);

        /**
         * Measures what the frames {@code lookup} decoded in its step take, see {@link #admitFrames}.
         */
        void measureFrames(FrameLookup lookup);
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
            this.wait = wait;
        }

        @Override
        public boolean admitFrames(FrameLookup lookup) {
            return BatchDriver.this.admitFrames(lookup);
        }

        @Override
        public void measureFrames(FrameLookup lookup) {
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
            clearWait();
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
            final RunEnd end;
            final SuspensionScope.CarrierScope scope = SuspensionScope.scope();
            final FiberCancellationSignal previousStop = SuspensionScope.getSupplementalCancellationSignal(scope);
            final long previousStopGeneration = SuspensionScope.getSupplementalCancellationSignalGeneration(scope);
            segment.enterStopSignal(scope);
            try {
                if (wait != null) {
                    final int reason = wait.getReason();
                    clearWait();
                    if (reason == FiberWaitCoordinator.REASON_CANCEL || reason == FiberWaitCoordinator.REASON_SHUTDOWN) {
                        throw CairoException.queryCancelled();
                    }
                }
                end = step(isConsumer);
                if (end == RunEnd.WAIT) {
                    // a stop cannot release the wait while the run arms it
                    beginArming();
                    wait.arm(waitReady);
                    if (!endArming() && isConsumer) {
                        launchIfReady();
                    }
                    segment.signal();
                    return;
                }
            } catch (Throwable th) {
                try {
                    failDriver(generation, th);
                } finally {
                    leave(DONE);
                }
                return;
            } finally {
                // the run may have moved to another carrier
                SuspensionScope.enterSupplementalCancellationSignal(previousStop, previousStopGeneration);
            }
            switch (end) {
                case DONE -> leave(DONE);
                case YIELDED -> {
                    leave(READY);
                    if (isConsumer) {
                        launchIfReady();
                    }
                }
                default -> {
                    if (segment.isStopped()) {
                        segment.signal();
                    }
                }
            }
        }

        private void clearWait() {
            final TaskWait registration = wait;
            wait = null;
            Misc.free(registration);
        }

        private void waitReady() {
            if (wakeIfWaiting()) {
                segment.signal();
            }
        }
    }
}
