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

package io.questdb.cairo.sql.async;

import io.questdb.MessageBus;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerWrapper;
import io.questdb.cairo.sql.StatefulAtom;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.mp.MCSequence;
import io.questdb.mp.MPSequence;
import io.questdb.mp.RingQueue;
import io.questdb.mp.SOUnboundedCountDownLatch;
import io.questdb.mp.continuation.CancellationBinding;
import io.questdb.mp.continuation.FiberCancellationSignal;
import io.questdb.mp.continuation.FiberDispatchContext;
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Os;
import io.questdb.std.datetime.millitime.MillisecondClock;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.io.Closeable;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Dispatches page frames to a shared queue without ordered collection.
 * Workers release queue slots immediately after reading frame index and sequence reference.
 * Completion is tracked via an {@link SOUnboundedCountDownLatch}.
 * Designed for factories that don't need ordered results (GROUP BY, top-K).
 */
public class UnorderedPageFrameSequence<T extends StatefulAtom> extends AbstractPageFrameSequence implements Closeable {
    private static final AtomicLong ID_SEQ = new AtomicLong();
    private static final Log LOG = LogFactory.getLog(UnorderedPageFrameSequence.class);
    private static final long MAX_TAIL_SPIN_NANOS = 16_000L;
    private static final int TAIL_SPIN_OUTSTANDING_FRAMES = 2;
    private final AtomicInteger activeWorkerTasks = new AtomicInteger(0);
    private final MillisecondClock clock;
    private final SOUnboundedCountDownLatch doneLatch = new SOUnboundedCountDownLatch();
    private final AsyncQueryErrorState errorState = new AsyncQueryErrorState("unexpected reduce error");
    private final LongList frameRowCounts = new LongList();
    private final int maxInFlight;
    private final MessageBus messageBus;
    private final AtomicInteger nextFrameIndex = new AtomicInteger(0);
    private final MPSequence reducePubSeq;
    private final RingQueue<UnorderedPageFrameReduceTask> reduceQueue;
    private final AtomicInteger reduceStartedCounter = new AtomicInteger(0);
    private final MCSequence reduceSubSeq;
    private final UnorderedPageFrameReducer reducer;
    private final long tailSpinTimeoutNanos;
    private final WorkStealingStrategy workStealingStrategy;
    private T atom;
    private volatile int claimTaskCount;
    private PageFrameAddressCache frameAddressCache;
    private int frameCount;
    private PageFrameCursor frameCursor;
    private boolean hasTailSpun;
    // The context that granted the helper permits of the running round, see dispatchAndAwait().
    private @Nullable FiberDispatchContext helperPermitContext;
    // The first frame of the running round that took a helper permit, see takesHelperPermit(). Each queued frame from it
    // on holds one and gives it back in onQueuedFrameDone(); the frames before it hold none. It is set at most once a
    // round, before the frame it names is published, so the thread that ends a frame reads it right for that frame.
    private int helperPermitFrameLo = Integer.MAX_VALUE;
    private long id;
    private boolean isClosing;
    private boolean isReadyToDispatch;
    private boolean isUninterruptible;
    private PageFrameMemoryRecord localRecord;
    // Set while a round of tasks other than the frames runs; see dispatchRoundAndAwait().
    private UnorderedPageFrameReducer roundReducer;
    // The running round's task sizes, borrowed from the caller for the round.
    private LongList roundTaskRowCounts;
    // Per-query native memory tracker captured from the owning SqlExecutionContext
    // at workload start. Null when no per-query limit is configured. Workers read
    // this off the task via task.getFrameSequence().getMemoryTracker() to charge
    // their allocations to the active workload.
    private MemoryTracker memoryTracker;
    private int queuedCount;
    private SqlExecutionContext sqlExecutionContext;
    private long startTime;
    private SqlExecutionCircuitBreakerWrapper workStealCircuitBreaker;

    public UnorderedPageFrameSequence(
            CairoEngine engine,
            CairoConfiguration configuration,
            MessageBus messageBus,
            T atom,
            UnorderedPageFrameReducer reducer,
            int sharedQueryWorkerCount
    ) {
        this(engine, configuration, messageBus, atom, reducer, sharedQueryWorkerCount, Integer.MAX_VALUE);
    }

    public UnorderedPageFrameSequence(
            CairoEngine engine,
            CairoConfiguration configuration,
            MessageBus messageBus,
            T atom,
            UnorderedPageFrameReducer reducer,
            int sharedQueryWorkerCount,
            int maxInFlight
    ) {
        try {
            assert maxInFlight > 0;
            this.atom = atom;
            this.frameAddressCache = new PageFrameAddressCache();
            this.maxInFlight = maxInFlight;
            this.messageBus = messageBus;
            this.reducer = reducer;
            this.clock = configuration.getMillisecondClock();
            this.tailSpinTimeoutNanos = Math.max(
                    0,
                    Math.min(configuration.getSqlParallelWorkStealingSpinTimeout(), MAX_TAIL_SPIN_NANOS)
            );
            this.workStealingStrategy = configuration.getFactoryProvider()
                    .getWorkStealingStrategy(configuration, sharedQueryWorkerCount, atom);
            this.workStealCircuitBreaker = new SqlExecutionCircuitBreakerWrapper(engine, configuration.getCircuitBreakerConfiguration());
            this.reduceQueue = messageBus.getUnorderedPageFrameReduceQueue();
            this.reducePubSeq = messageBus.getUnorderedPageFrameReducePubSeq();
            this.reduceSubSeq = messageBus.getUnorderedPageFrameReduceSubSeq();
        } catch (Throwable th) {
            Misc.free(this, th);
            throw th;
        }
    }

    @Override
    public void await() {
        // Nothing to do if no frames were queued.
        if (queuedCount == 0) {
            return;
        }
        // Wait for all queued frames to complete.
        final PageFrameReduceDispatcher dispatcher = messageBus.getPageFrameReduceDispatcher();
        final boolean isFiberSuspendable = isFiberSuspendable();
        final boolean canPark = dispatcher != null && isFiberSuspendable;
        boolean isStealing = isStealingAllowed();
        while (true) {
            final long observedProgress = canPark ? getProgressVersion() : 0;
            if (doneLatch.done(queuedCount)) {
                break;
            }
            if (isStealing && stealWork()) {
                workStealCircuitBreaker.init(sqlExecutionContext.getCircuitBreaker());
                isStealing = isStealingAllowed();
            } else if (canPark) {
                awaitProgress(dispatcher, observedProgress, true);
            } else {
                yieldOrPause(isFiberSuspendable);
            }
        }
    }

    /**
     * Builds the typed exception to throw from {@link #dispatchAndAwait()} based on
     * the kind captured by {@link #setError(Throwable)}. Mirrors
     * {@link PageFrameReduceTask#buildError()} for the filter/top-K paths.
     */
    public RuntimeException buildError() {
        return errorState.buildException();
    }

    @Override
    public void close() {
        Throwable cleanupFailure = null;
        isClosing = true;
        try {
            reset();
        } catch (Throwable th) {
            cleanupFailure = th;
        }
        final PageFrameMemoryRecord localRecordToFree = localRecord;
        localRecord = null;
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, localRecordToFree);
        final SqlExecutionCircuitBreakerWrapper circuitBreakerToFree = workStealCircuitBreaker;
        workStealCircuitBreaker = null;
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, circuitBreakerToFree);
        final T atomToFree = atom;
        atom = null;
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, atomToFree);
        CairoException.rethrowCleanupFailure(cleanupFailure);
    }

    /**
     * Dispatches all frames to the queue and waits for completion.
     * The owner thread work-steals while waiting.
     *
     * @throws CairoException if a worker encountered an error
     */
    public void dispatchAndAwait() {
        dispatchAndAwait(frameCount);
    }

    /**
     * Dispatches a round of tasks of a reducer other than the frames' one and waits for them, the
     * way {@link #dispatchAndAwait()} dispatches the frames. An atom that prepares shared state on
     * the workers runs such rounds from {@code init()}, or before the frames are dispatched. The
     * round has one task per entry of {@code taskRowCounts}, which holds the rows each task
     * processes: while the round runs, {@link #getFrameRowCount(int)} answers from it, since the
     * fiber dispatcher batches tasks by their rows as it batches frames. The reducer receives the
     * task index where a frame reducer receives the frame index. Whether this returns or throws, no
     * task of the round is still queued or running, so the caller may release what the round's
     * tasks used.
     */
    public void dispatchRoundAndAwait(UnorderedPageFrameReducer roundReducer, LongList taskRowCounts) {
        assert this.roundReducer == null && (queuedCount == 0 || doneLatch.done(queuedCount));
        this.roundReducer = roundReducer;
        this.roundTaskRowCounts = taskRowCounts;
        try {
            dispatchAndAwait(taskRowCounts.size());
        } catch (Throwable th) {
            // The dispatch loop can throw with tasks still queued; they must not outlive the round.
            try {
                cancel(SqlExecutionCircuitBreaker.STATE_CANCELLED);
                await();
            } catch (Throwable drainFailure) {
                th.addSuppressed(drainFailure);
            }
            this.roundReducer = null;
            this.roundTaskRowCounts = null;
            throw th;
        }
        // Every task counted down, so the next round or the frames start from a clean latch.
        this.roundReducer = null;
        this.roundTaskRowCounts = null;
        claimTaskCount = 0;
        activeWorkerTasks.set(0);
        nextFrameIndex.set(0);
        doneLatch.reset();
        queuedCount = 0;
        reduceStartedCounter.set(0);
    }

    private void dispatchAndAwait(int taskCount) {
        hasTailSpun = false;
        if (taskCount == 0) {
            return;
        }

        detachContextIfOwnerCannotPark();
        // The frames of earlier rounds have all ended, so none holds a permit of the previous context.
        helperPermitContext = getDispatchContext();
        helperPermitFrameLo = Integer.MAX_VALUE;

        // Initialize the circuit breaker for work stealing and local reduces.
        workStealCircuitBreaker.init(sqlExecutionContext.getCircuitBreaker());

        final boolean isClaimMode = maxInFlight < taskCount;
        activeWorkerTasks.set(0);
        nextFrameIndex.set(0);
        claimTaskCount = isClaimMode ? taskCount : 0;

        int queued = 0;
        int localCount = 0;
        final PageFrameReduceDispatcher dispatcher = messageBus.getPageFrameReduceDispatcher();

        // Phase 1: Dispatch all frames.
        // The try/finally ensures queuedCount is set even if reduceLocally() throws,
        // so that await() in close() properly drains in-flight tasks.
        final boolean isFiberSuspendable = isFiberSuspendable();
        final boolean canPark = dispatcher != null && isFiberSuspendable;
        boolean isStealing = isStealingAllowed();
        int publication = dispatcher != null
                ? dispatcher.acquirePublication()
                : PageFrameReduceDispatcher.PUBLICATION_ACQUIRED;
        boolean hasPublication = publication == PageFrameReduceDispatcher.PUBLICATION_ACQUIRED;
        try {
            if (!hasPublication) {
                claimTaskCount = 0;
                if (publication == PageFrameReduceDispatcher.PUBLICATION_LOCAL) {
                    for (int i = 0; i < taskCount && isActive(); i++) {
                        reduceLocally(i);
                        localCount++;
                    }
                } else {
                    cancel(SqlExecutionCircuitBreaker.STATE_CANCELLED);
                }
            } else {
                int frameIndex = -1;
                int nextSequentialFrame = 0;
                DISPATCH:
                while (true) {
                    if (!isActive()) {
                        break DISPATCH;
                    }
                    if (frameIndex < 0) {
                        if (isClaimMode) {
                            if (queued + doneLatch.getCount() >= maxInFlight) {
                                // All frames may already have been claimed by active worker batches.
                                if (nextFrameIndex.get() >= taskCount) {
                                    break DISPATCH;
                                }
                                // Bound concurrent tasks in flight to the atom's worker slot cap so excess
                                // query pool workers/carriers never spin or park fibers on PerWorkerLocks.
                                if (dispatcher != null && hasPublication) {
                                    dispatcher.releasePublication();
                                    hasPublication = false;
                                }
                                if (!isUninterruptible
                                        && hasCircuitBreakerInterruptionBeenSuperseded(workStealCircuitBreaker, false)) {
                                    break DISPATCH;
                                }
                                final int activeWorkers = activeWorkerTasks.get();
                                if (canPark) {
                                    if (activeWorkers == 0 && isStealing) {
                                        workStealingStrategy.onBeforeDirectSteal();
                                        if (stealWork()) {
                                            workStealCircuitBreaker.init(sqlExecutionContext.getCircuitBreaker());
                                            isStealing = isStealingAllowed();
                                            continue;
                                        }
                                    }
                                    final long observedProgress = getProgressVersion();
                                    if (queued + doneLatch.getCount() >= maxInFlight
                                            && nextFrameIndex.get() < taskCount
                                            && isActive()) {
                                        awaitProgress(dispatcher, observedProgress, false);
                                    }
                                    continue;
                                }
                                if (activeWorkers >= maxInFlight) {
                                    // All maxInFlight slots are actively running on workers; yield/pause briefly
                                    // so the owner refills the queue as soon as a worker finishes instead
                                    // of stalling refill with a synchronous local reduce.
                                    yieldOrPause(isFiberSuspendable);
                                    continue;
                                }
                                if (activeWorkers > 0 && !workStealingStrategy.shouldSteal(localCount - doneLatch.getCount())) {
                                    yieldOrPause(isFiberSuspendable);
                                    continue;
                                }
                                final int localFrame = nextFrameIndex.getAndIncrement();
                                if (localFrame >= taskCount) {
                                    break DISPATCH;
                                }
                                reduceLocally(localFrame);
                                localCount++;
                                continue;
                            }
                            frameIndex = nextFrameIndex.getAndIncrement();
                            if (frameIndex >= taskCount) {
                                break DISPATCH;
                            }
                        } else {
                            if (nextSequentialFrame >= taskCount) {
                                break DISPATCH;
                            }
                            frameIndex = nextSequentialFrame++;
                        }
                    }
                    if (dispatcher != null && !hasPublication) {
                        publication = dispatcher.acquirePublication();
                        hasPublication = publication == PageFrameReduceDispatcher.PUBLICATION_ACQUIRED;
                        if (!hasPublication) {
                            if (publication == PageFrameReduceDispatcher.PUBLICATION_LOCAL) {
                                reduceLocally(frameIndex);
                                localCount++;
                                frameIndex = -1;
                                continue;
                            }
                            cancel(SqlExecutionCircuitBreaker.STATE_CANCELLED);
                            break DISPATCH;
                        }
                    }
                    final long observedProgress = canPark ? getProgressVersion() : 0;
                    final long observedSlotProgress = canPark
                            ? dispatcher.getRingProgressVersion(dispatcher.getUnorderedRing())
                            : 0;
                    // A claimed slot must be published, so the frame takes its helper permit first.
                    final FiberDispatchContext permitContext = helperPermitContext;
                    final boolean isPermitTaken = permitContext != null && takesHelperPermit(permitContext, frameIndex);
                    if (isPermitTaken && !permitContext.tryAcquireHelperPermit()) {
                        reduceLocally(frameIndex);
                        localCount++;
                        frameIndex = -1;
                        continue;
                    }
                    final long cursor = reducePubSeq.next();
                    if (cursor > -1) {
                        reduceQueue.get(cursor).of(this, frameIndex);
                        reducePubSeq.done(cursor);
                        queued++;
                        frameIndex = -1;
                        continue;
                    }
                    if (isPermitTaken) {
                        permitContext.releaseHelperPermit();
                    }
                    if (cursor == -1) {
                        if (dispatcher != null) {
                            dispatcher.releasePublication();
                            hasPublication = false;
                        }
                        if (!isStealing) {
                            // The queue has no room, and the owner may not steal to make some.
                            reduceLocally(frameIndex);
                            localCount++;
                            frameIndex = -1;
                            continue;
                        }
                        if (dispatcher != null) {
                            workStealingStrategy.onBeforeDirectSteal();
                            if (!stealWork()) {
                                if (!isUninterruptible
                                        && hasCircuitBreakerInterruptionBeenSuperseded(
                                        workStealCircuitBreaker,
                                        false
                                )) {
                                    break DISPATCH;
                                }
                                if (canPark) {
                                    awaitProgress(
                                            dispatcher,
                                            observedProgress,
                                            observedSlotProgress,
                                            false,
                                            dispatcher.getUnorderedRing()
                                    );
                                    continue;
                                }
                                reduceLocally(frameIndex);
                                localCount++;
                                frameIndex = -1;
                                continue;
                            }
                            workStealCircuitBreaker.init(sqlExecutionContext.getCircuitBreaker());
                            isStealing = isStealingAllowed();
                            continue;
                        }
                        if (workStealingStrategy.shouldSteal(localCount)) {
                            if (stealWork()) {
                                workStealCircuitBreaker.init(sqlExecutionContext.getCircuitBreaker());
                                isStealing = isStealingAllowed();
                            } else if (isFiberSuspendable) {
                                yieldOrPause(true);
                            }
                            continue;
                        }
                        // Reduce locally as fallback.
                        reduceLocally(frameIndex);
                        localCount++;
                        frameIndex = -1;
                    } else {
                        Os.pause();
                    }
                }
            }
        } finally {
            this.queuedCount = queued;
            if (dispatcher != null && hasPublication) {
                dispatcher.releasePublication();
            }
        }

        // Phase 2: Wait for all queued frames to complete.
        final SqlExecutionCircuitBreaker circuitBreaker = sqlExecutionContext.getCircuitBreaker();
        while (true) {
            final long observedProgress = canPark ? getProgressVersion() : 0;
            if (doneLatch.done(queued)) {
                break;
            }
            if (!isActive()) {
                break;
            }
            if (!isUninterruptible
                    && hasCircuitBreakerInterruptionBeenSuperseded(circuitBreaker, true)) {
                break;
            }
            if (isStealing) {
                workStealingStrategy.onBeforeDirectSteal();
                if (stealWork()) {
                    workStealCircuitBreaker.init(circuitBreaker);
                    isStealing = isStealingAllowed();
                    continue;
                }
            }
            if (canPark) {
                awaitProgress(dispatcher, observedProgress, false);
            } else {
                yieldOrPause(isFiberSuspendable);
            }
        }

        // If we exited early due to cancellation, still wait for in-flight tasks
        // to complete to avoid data races with setError().
        while (true) {
            final long observedProgress = canPark ? getProgressVersion() : 0;
            if (doneLatch.done(queued)) {
                break;
            }
            if (isStealing && stealWork()) {
                workStealCircuitBreaker.init(circuitBreaker);
                isStealing = isStealingAllowed();
            } else if (canPark) {
                awaitProgress(dispatcher, observedProgress, true);
            } else {
                yieldOrPause(isFiberSuspendable);
            }
        }

        // Phase 3: Check for errors.
        if (errorState.hasError()) {
            throw buildError();
        }

        if (!isActive() && getCancelReason() != SqlExecutionCircuitBreaker.STATE_OK) {
            throw buildInterruptionException();
        }
    }

    public T getAtom() {
        return atom;
    }

    @Override
    public SqlExecutionCircuitBreaker getCircuitBreaker() {
        return sqlExecutionContext.getCircuitBreaker();
    }

    @TestOnly
    public SOUnboundedCountDownLatch getDoneLatch() {
        return doneLatch;
    }

    public int getFrameCount() {
        return frameCount;
    }

    /**
     * Rows of the frame, or, while a round runs, of the round's task with this index. A frame's
     * value is its declared row span: an upper bound on the rows it yields once decoded, and
     * the exact count when {@link #isFrameRowCountExact(int)}. Scheduling and buffer sizing
     * may use it as is; loops over decoded columns must use {@link PageFrameMemory#getRowCount()}.
     */
    public long getFrameRowCount(int frameIndex) {
        final LongList roundTaskRowCounts = this.roundTaskRowCounts;
        return roundTaskRowCounts != null ? roundTaskRowCounts.getQuick(frameIndex) : frameRowCounts.getQuick(frameIndex);
    }

    /**
     * Lower bound on the rows the frame yields once decoded; see {@link PageFrame#getRowCountLo()}.
     */
    public long getFrameRowCountLo(int frameIndex) {
        return frameAddressCache.getFrameRowCountLo(frameIndex);
    }

    public long getId() {
        return id;
    }

    public MemoryTracker getMemoryTracker() {
        return memoryTracker;
    }

    public PageFrameAddressCache getPageFrameAddressCache() {
        return frameAddressCache;
    }

    public AtomicInteger getReduceStartedCounter() {
        return reduceStartedCounter;
    }

    public UnorderedPageFrameReducer getReducer() {
        final UnorderedPageFrameReducer roundReducer = this.roundReducer;
        return roundReducer != null ? roundReducer : reducer;
    }

    public long getStartTime() {
        return startTime;
    }

    public SymbolTableSource getSymbolTableSource() {
        return frameCursor;
    }

    /**
     * Returns the single work-stealing strategy this sequence uses for every phase. There is one
     * strategy instance per query: the reduce phase already bound its counter to this same object,
     * and a post-aggregation caller rebinds its own counter through {@code of()} before calling
     * {@code shouldSteal}. This getter returns that instance as-is; it does not unwrap anything.
     * <p>
     * A latch-gated test strategy (see {@code SlotGatedWorkStealingStrategy}) is a subclass, so it is
     * returned here too. Such a test must ensure the acquire latch reaches zero during reduce, before
     * post-aggregation calls {@code shouldSteal} on this same instance; otherwise that phase parks on
     * a gate nothing will open.
     */
    public WorkStealingStrategy getWorkStealingStrategy() {
        return workStealingStrategy;
    }

    /**
     * Whether {@link #getFrameRowCount(int)} is the frame's exact decoded row count; see
     * {@link PageFrame#isExactRowCount()}.
     */
    public boolean isFrameRowCountExact(int frameIndex) {
        return frameAddressCache.isFrameRowCountExact(frameIndex);
    }

    @Override
    public boolean isUninterruptible() {
        return isUninterruptible;
    }

    public UnorderedPageFrameSequence<T> of(
            RecordCursorFactory base,
            SqlExecutionContext executionContext,
            int order
    ) throws SqlException {
        sqlExecutionContext = executionContext;
        memoryTracker = executionContext.getMemoryTracker();
        startTime = clock.getTicks();
        isUninterruptible = executionContext.isUninterruptible();

        if (localRecord == null) {
            localRecord = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER);
        }

        try {
            assert frameCursor == null;
            frameCursor = base.getPageFrameCursor(executionContext, order);
            frameAddressCache.of(base.getMetadata(), frameCursor);

            id = ID_SEQ.incrementAndGet();
            resetCancellation();
            doneLatch.reset();
            reduceStartedCounter.set(0);
            workStealingStrategy.of(reduceStartedCounter);
            errorState.clear();

            atom.init(frameCursor, executionContext);
            registerExecutionResources(executionContext);
        } catch (TableReferenceOutOfDateException e) {
            unregisterExecutionResources();
            frameCursor = Misc.freeIfCloseable(frameCursor);
            throw e;
        } catch (Throwable th) {
            LOG.error().$("could not initialize unordered page frame sequence [error=").$(th).I$();
            unregisterExecutionResources();
            frameCursor = Misc.free(frameCursor);
            throw th;
        }
        return this;
    }

    public void prepareForDispatch() {
        if (!isReadyToDispatch) {
            buildAddressCache();
            isReadyToDispatch = true;
        }
    }

    public void reset() {
        // reset() must be called only if there are no tasks in progress for this page frame sequence
        assert queuedCount == 0 || doneLatch.done(queuedCount);
        unregisterExecutionResources();

        frameCount = 0;
        claimTaskCount = 0;
        activeWorkerTasks.set(0);
        nextFrameIndex.set(0);
        helperPermitContext = null;
        helperPermitFrameLo = Integer.MAX_VALUE;
        queuedCount = 0;
        roundReducer = null;
        roundTaskRowCounts = null;
        isReadyToDispatch = false;
        // Drop the borrowed tracker reference; the provider owns the native block.
        memoryTracker = null;
        frameRowCounts.clear();
        // Drop the retained Throwable so a pooled sequence does not pin it while idle.
        errorState.clear();

        Throwable cleanupFailure = null;
        try {
            if (atom != null) {
                atom.clear();
            }
        } catch (Throwable th) {
            cleanupFailure = th;
        }
        // Unfreeze the covered posting readers frozen in buildAddressCache() BEFORE the
        // address cache (which holds them) and the frame cursor (which owns them) are
        // torn down. reset() runs after the sequence has been awaited, so every worker
        // cursor has finished and the unfreeze is race-free. A reader left frozen would
        // make its reloadConditionally() a permanent no-op and break the next query
        // against the same partition.
        final PageFrameAddressCache frameAddressCacheToFree = frameAddressCache;
        if (isClosing) {
            frameAddressCache = null;
        }
        if (frameAddressCacheToFree != null) {
            try {
                frameAddressCacheToFree.unfreezeCoveredReaders();
            } catch (Throwable th) {
                if (cleanupFailure == null) {
                    cleanupFailure = th;
                } else if (cleanupFailure != th) {
                    cleanupFailure.addSuppressed(th);
                }
            }
        }
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, frameAddressCacheToFree);
        final PageFrameCursor frameCursorToFree = frameCursor;
        frameCursor = null;
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, frameCursorToFree);
        CairoException.rethrowCleanupFailure(cleanupFailure);
    }

    /**
     * Records a reducer failure and cancels the sequence if the failure is reportable.
     * Reducers holding a per-worker slot call this before releasing the slot so that no
     * subsequent frame can acquire the slot while the sequence still appears active.
     */
    public void onReducerError(Throwable th) {
        if (isReducerFailureReportable(th)) {
            setError(th);
        }
    }

    /**
     * Stores the first error from a worker thread and cancels the sequence. Thread-safe.
     */
    public void setError(Throwable th) {
        errorState.setError(th);
        cancelOnReducerError(th);
    }

    boolean isClaimMode() {
        return claimTaskCount > 0;
    }

    boolean isDoneAfterTailSpin() {
        if (hasTailSpun
                || tailSpinTimeoutNanos == 0
                || !isActive()
                || isUninterruptible
                || queuedCount < 1
                || !doneLatch.done(Math.max(0, queuedCount - TAIL_SPIN_OUTSTANDING_FRAMES))) {
            return false;
        }
        hasTailSpun = true;
        final long startNanos = System.nanoTime();
        do {
            if (doneLatch.done(queuedCount)) {
                return true;
            }
            Thread.onSpinWait();
        } while (isActive() && System.nanoTime() - startNanos < tailSpinTimeoutNanos);
        return doneLatch.done(queuedCount);
    }

    // Every path that ends a queued frame, whether it reduced, failed or drained the frame, calls this once. The permit
    // goes back before the count, which lets the owner start the next round.
    void onQueuedFrameDone(int frameIndex) {
        if (frameIndex >= helperPermitFrameLo) {
            final FiberDispatchContext permitContext = helperPermitContext;
            assert permitContext != null;
            permitContext.releaseHelperPermit();
        }
        doneLatch.countDown();
    }

    void onWorkerTaskFinished() {
        activeWorkerTasks.decrementAndGet();
    }

    void onWorkerTaskStarted() {
        activeWorkerTasks.incrementAndGet();
    }

    int tryClaimNextFrame() {
        final int limit = claimTaskCount;
        if (limit <= 0 || !isActive()) {
            return -1;
        }
        final int next = nextFrameIndex.getAndIncrement();
        return next < limit ? next : -1;
    }

    private void buildAddressCache() {
        PageFrame frame;
        while ((frame = frameCursor.next()) != null) {
            frameRowCounts.add(frame.getPartitionHi() - frame.getPartitionLo());
            frameAddressCache.add(frameCount++, frame);
        }

        // Mirror PageFrameSequence.buildAddressCache(): covered frames decode their
        // columns on the async workers by iterating detached cursors over the shared
        // per-partition posting readers, which is only race-free if those readers are
        // positioned at the query txn, cache-warm, and FROZEN before any worker decodes.
        // The eager production iteration above already positioned + warmed each reader,
        // so freeze them now, before dispatch. unfreezeCoveredReaders() in reset()
        // reverses it once the sequence has been awaited.
        frameAddressCache.freezeCoveredReaders();
    }

    private boolean hasCircuitBreakerInterruptionBeenSuperseded(
            SqlExecutionCircuitBreaker circuitBreaker,
            boolean isTimeThrottled
    ) {
        try {
            if (isTimeThrottled) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
            } else {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
            }
            return false;
        } catch (CairoException e) {
            if (isInterruptionSuperseded(e)) {
                return true;
            }
            throw e;
        }
    }

    private void reduceLocally(int frameIndex) {
        final boolean isFiberSuspendable = isFiberSuspendable();
        final SuspensionScope.CarrierScope suspensionScope = isFiberSuspendable
                ? null
                : SuspensionScope.scope();
        final SuspensionScope.Mode previousMode = isFiberSuspendable
                ? null
                : SuspensionScope.enterBlocking(suspensionScope);
        final FiberCancellationSignal previousCancellationSignal = isFiberSuspendable
                ? SuspensionScope.getCancellationSignal()
                : null;
        final long previousCancellationSignalGeneration = isFiberSuspendable
                ? SuspensionScope.getCancellationSignalGeneration()
                : CancellationBinding.NO_GENERATION;
        final FiberCancellationSignal previousSupplementalCancellationSignal = isFiberSuspendable
                ? SuspensionScope.getSupplementalCancellationSignal()
                : null;
        final long previousSupplementalCancellationSignalGeneration = isFiberSuspendable
                ? SuspensionScope.getSupplementalCancellationSignalGeneration()
                : CancellationBinding.NO_GENERATION;
        final CancellationBinding.Source previousCancellationSource = isFiberSuspendable
                ? SuspensionScope.getCancellationSource()
                : null;
        if (isFiberSuspendable) {
            enterReducerCancellationScope(true);
        }
        try {
            if (isActive()) {
                UnorderedPageFrameReduceJob.reduce(
                        -1,
                        localRecord,
                        workStealCircuitBreaker,
                        frameIndex,
                        this,
                        this
                );
            }
        } catch (Throwable th) {
            if (isReducerFailureReportable(th)) {
                // Record the error and cancel before logging so other workers stop immediately.
                setError(th);
                LOG.error()
                        .$("local reduce error [error=").$(th)
                        .$(", id=").$(id)
                        .$(", frameIndex=").$(frameIndex)
                        .$(", frameCount=").$(frameCount)
                        .I$();
            }
        } finally {
            if (isFiberSuspendable) {
                SuspensionScope.restoreCancellationSignal(
                        previousCancellationSignal,
                        previousCancellationSignalGeneration
                );
                SuspensionScope.enterSupplementalCancellationSignal(
                        previousSupplementalCancellationSignal,
                        previousSupplementalCancellationSignalGeneration
                );
                SuspensionScope.enterCancellationSource(previousCancellationSource);
            } else {
                SuspensionScope.restoreMode(suspensionScope, previousMode);
            }
        }
    }

    private boolean stealWork() {
        // N.B. consumeQueue may process a task from any UnorderedPageFrameSequence,
        // not just this one, which will re-initialize localRecord and the circuit
        // breaker wrapper for the foreign sequence. Callers must not assume their
        // state is preserved across this call and must re-init the wrapper when
        // this method returns true (a task was consumed).
        final PageFrameReduceDispatcher dispatcher = messageBus.getPageFrameReduceDispatcher();
        final boolean isEmpty = UnorderedPageFrameReduceJob.consumeQueue(
                reduceQueue,
                reduceSubSeq,
                localRecord,
                workStealCircuitBreaker,
                this,
                dispatcher
        );
        return !isEmpty;
    }

    // A frame takes a helper permit once the round's work is limited, see FiberDispatchContext.isParallelWorkLimited().
    // The frames after it take one too, even if the limit goes, which a context without a limit grants anyway.
    private boolean takesHelperPermit(FiberDispatchContext context, int frameIndex) {
        if (frameIndex >= helperPermitFrameLo) {
            return true;
        }
        if (!context.isParallelWorkLimited()) {
            return false;
        }
        helperPermitFrameLo = frameIndex;
        return true;
    }
}
