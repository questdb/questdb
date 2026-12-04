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
import io.questdb.cairo.sql.PageFrameMemoryPool;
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
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Os;
import io.questdb.std.datetime.millitime.MillisecondClock;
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
    // a frame of a decode-ahead round that no slot decoded: not single-key covered
    private static final int NOT_DECODED_AHEAD = -2;
    private static final UnorderedPageFrameReducer DECODE_AHEAD_REDUCER = UnorderedPageFrameSequence::decodeFrameAhead;
    private static final AtomicLong ID_SEQ = new AtomicLong();
    private static final Log LOG = LogFactory.getLog(UnorderedPageFrameSequence.class);
    private static final long MAX_TAIL_SPIN_NANOS = 16_000L;
    private static final int TAIL_SPIN_OUTSTANDING_FRAMES = 2;
    private final MillisecondClock clock;
    // native frames come without column addresses, which the threads processing them compute, see
    // PageFrameCursor.deferFrameAddresses()
    private final boolean deferFrameAddresses;
    // per frame of a decode-ahead round, the slot whose pool decoded it, see decodeFramesAheadAndReduceLocally()
    private final IntList decodedFrameSlots = new IntList();
    private final SOUnboundedCountDownLatch doneLatch = new SOUnboundedCountDownLatch();
    private final AsyncQueryErrorState errorState = new AsyncQueryErrorState("unexpected reduce error");
    private final LongList frameRowCounts = new LongList();
    private final MessageBus messageBus;
    private final MPSequence reducePubSeq;
    private final RingQueue<UnorderedPageFrameReduceTask> reduceQueue;
    private final AtomicInteger reduceStartedCounter = new AtomicInteger(0);
    private final MCSequence reduceSubSeq;
    private final UnorderedPageFrameReducer reducer;
    private final long tailSpinTimeoutNanos;
    private final WorkStealingStrategy workStealingStrategy;
    private T atom;
    // set once the frames are built: they hold fewer rows than localReduceMaxRows, but are too many to
    // decode on the calling thread, so dispatchAndAwait() has the workers decode them, then reduces them
    // on the calling thread, see FrameDecodeAheadAtom
    private boolean decodeFramesAhead;
    private PageFrameAddressCache frameAddressCache;
    private int frameCount;
    private PageFrameCursor frameCursor;
    private boolean hasTailSpun;
    private long id;
    private boolean isClosing;
    private boolean isReadyToDispatch;
    private boolean isUninterruptible;
    // the base's local reduce threshold, see RecordCursorFactory.getLocalReduceMaxRows()
    private long localReduceMaxRows;
    // set once the frames are built: they hold fewer rows than localReduceMaxRows, so
    // dispatchAndAwait() reduces them on the calling thread
    private boolean reduceFramesLocally;
    private PageFrameMemoryRecord localRecord;
    // the context a sequence of rounds registered with, see ofRounds() and awaitReduced()
    private SqlExecutionContext registeredContext;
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
    private SymbolTableSource symbolTableSource;
    private SqlExecutionCircuitBreakerWrapper workStealCircuitBreaker;

    public UnorderedPageFrameSequence(
            CairoEngine engine,
            CairoConfiguration configuration,
            MessageBus messageBus,
            T atom,
            UnorderedPageFrameReducer reducer,
            int sharedQueryWorkerCount
    ) {
        try {
            this.atom = atom;
            this.frameAddressCache = new PageFrameAddressCache();
            this.messageBus = messageBus;
            this.reducer = reducer;
            this.clock = configuration.getMillisecondClock();
            this.deferFrameAddresses = configuration.isSqlParallelFrameDispatchEnabled();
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

    public void await() {
        // Nothing to do if no frames were queued.
        if (queuedCount == 0) {
            return;
        }
        // Wait for all queued frames to complete.
        final PageFrameReduceDispatcher dispatcher = messageBus.getPageFrameReduceDispatcher();
        final boolean isFiberSuspendable = isFiberSuspendable();
        final boolean canPark = dispatcher != null && isFiberSuspendable;
        while (true) {
            final long observedProgress = canPark ? getProgressVersion() : 0;
            if (doneLatch.done(queuedCount)) {
                break;
            }
            if (stealWork()) {
                workStealCircuitBreaker.init(sqlExecutionContext.getCircuitBreaker());
            } else if (canPark) {
                awaitProgress(dispatcher, observedProgress, true);
            } else {
                yieldOrPause(isFiberSuspendable);
            }
        }
    }

    /**
     * Waits for the tasks of the round in flight, see {@link #dispatchRound}, taking queued tasks
     * meanwhile, as {@link #await()} does; returns at once when no round is in flight. The round's
     * caller still calls {@link #awaitRound()}, which then finds the tasks done. The execution
     * context a sequence of rounds registered with calls this before it rewrites the bind
     * variables the tasks read, see {@link SqlExecutionContext#awaitPageFrameSequences()}.
     */
    public void awaitReduced() {
        if (roundReducer != null) {
            await();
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
        if (reduceFramesLocally) {
            reduceFramesLocally();
            return;
        }
        if (decodeFramesAhead) {
            decodeFramesAheadAndReduceLocally();
            return;
        }
        dispatchAndAwait(frameCount);
    }

    /**
     * Executions, of either kind of sequence, over a base with a local reduce threshold: {frames
     * reduced on the query's thread, frames dispatched}.
     */
    @TestOnly
    public static long[] getLocalReduceOpensForTesting() {
        return new long[]{LOCAL_FRAME_OPENS.get(), DISPATCHED_FRAME_OPENS.get(), DECODED_AHEAD_FRAME_OPENS.get()};
    }

    /**
     * Turns on or off the counting {@link #getLocalReduceOpensForTesting()} reads; off by default.
     */
    @TestOnly
    public static void setLocalReduceOpenCountingForTesting(boolean enabled) {
        isCountingFrameOpens = enabled;
    }

    /**
     * Whether the frames, once built, hold too few rows to be worth the workers, so
     * {@link #dispatchAndAwait()} reduces them on the calling thread.
     */
    public boolean isReducingFramesLocally() {
        return reduceFramesLocally;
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
        dispatchRound(roundReducer, taskRowCounts);
        awaitRound();
    }

    /**
     * Dispatches a round the way {@link #dispatchRoundAndAwait} does, but returns once the round's
     * tasks are queued, so the caller can do other work while the workers run them. The tasks the
     * queue had no room for have run on the calling thread by then. {@link #awaitRound()} must
     * follow before the next round, before {@link #reset()} and before the caller releases what the
     * tasks use, also when the caller abandons the round: {@link #cancel(int)} first then makes
     * the wait short. {@code taskRowCounts} must not change until then. When this throws, no task
     * of the round is still queued or running, and no {@link #awaitRound()} is due.
     */
    public void dispatchRound(UnorderedPageFrameReducer roundReducer, LongList taskRowCounts) {
        assert this.roundReducer == null && (queuedCount == 0 || doneLatch.done(queuedCount));
        this.roundReducer = roundReducer;
        this.roundTaskRowCounts = taskRowCounts;
        try {
            dispatchTasks(taskRowCounts.size());
        } catch (Throwable th) {
            abandonRound(th);
            throw th;
        }
    }

    /**
     * Waits for the round {@link #dispatchRound} started, taking queued tasks of it, or of other
     * sequences, on the calling thread meanwhile. Throws the first error a task raised, or the
     * cancellation. Whether this returns or throws, no task of the round is still queued or
     * running.
     */
    public void awaitRound() {
        assert roundReducer != null;
        try {
            if (roundTaskRowCounts.size() > 0) {
                awaitTasks();
            }
        } catch (Throwable th) {
            abandonRound(th);
            throw th;
        }
        // Every task counted down, so the next round or the frames start from a clean latch.
        endRound();
    }

    /**
     * Runs a round of tasks, see {@link #dispatchRound}, on the calling thread only, as the owner,
     * one task after another. It is for a caller that must not use the workers, such as one that
     * falls back to a serial pass after a parallel one hit the query's memory limit. Throws the
     * first error a task raised, or the cancellation.
     */
    public void runRoundLocally(UnorderedPageFrameReducer roundReducer, LongList taskRowCounts) {
        assert this.roundReducer == null && (queuedCount == 0 || doneLatch.done(queuedCount));
        // a parallel attempt that failed left its error and cancellation behind
        errorState.clear();
        resetCancellation();
        this.roundReducer = roundReducer;
        this.roundTaskRowCounts = taskRowCounts;
        try {
            workStealCircuitBreaker.init(sqlExecutionContext.getCircuitBreaker());
            for (int i = 0, n = taskRowCounts.size(); i < n && isActive(); i++) {
                reduceLocally(i);
            }
            if (errorState.hasError()) {
                throw buildError();
            }
            if (!isActive() && getCancelReason() != SqlExecutionCircuitBreaker.STATE_OK) {
                throw buildInterruptionException();
            }
        } finally {
            endRound();
        }
    }

    private static void decodeFrameAhead(
            int workerId,
            PageFrameMemoryRecord record,
            int frameIndex,
            SqlExecutionCircuitBreaker circuitBreaker,
            UnorderedPageFrameSequence<?> frameSequence,
            UnorderedPageFrameSequence<?> stealingFrameSequence
    ) {
        if (!frameSequence.frameAddressCache.isFrameSingleKeyCovered(frameIndex)) {
            return;
        }
        final FrameDecodeAheadAtom atom = (FrameDecodeAheadAtom) frameSequence.atom;
        final int slotId = atom.maybeAcquire(workerId, stealingFrameSequence == frameSequence, circuitBreaker);
        try {
            final PageFrameMemoryPool pool = atom.getDecodeMemoryPool(slotId);
            try {
                // decodes the frame's covered columns into the pool's buffers for the frame, which
                // the pool keeps for the query
                pool.navigateTo(frameIndex);
            } finally {
                pool.releaseDecodedFrameBuffers();
            }
            // each task writes its own frame's entry; the round's latch publishes it to the owner
            frameSequence.decodedFrameSlots.setQuick(frameIndex, slotId);
        } finally {
            atom.release(slotId);
        }
    }

    // A round decodes the single-key covered frames on the workers, each into the pool of the slot that
    // takes it; then the frames are reduced here, in frame order, each read through the pool that decoded
    // it. The fold runs as reduceFramesLocally() runs it, so its results are bit for bit a local reduce's.
    private void decodeFramesAheadAndReduceLocally() {
        final FrameDecodeAheadAtom decodeAtom = (FrameDecodeAheadAtom) atom;
        decodedFrameSlots.setAll(frameCount, NOT_DECODED_AHEAD);
        dispatchRoundAndAwait(DECODE_AHEAD_REDUCER, frameRowCounts);
        hasTailSpun = false;
        queuedCount = 0;
        workStealCircuitBreaker.init(sqlExecutionContext.getCircuitBreaker());
        try {
            for (int i = 0; i < frameCount && isActive(); i++) {
                final int slotId = decodedFrameSlots.getQuick(i);
                // a frame the owner decoded (slot -1), or none did, is read through the owner's own pool
                decodeAtom.setOwnerMemoryPool(null);
                if (slotId > -1) {
                    decodeAtom.setOwnerMemoryPool(decodeAtom.getDecodeMemoryPool(slotId));
                }
                reduceLocally(i);
            }
        } finally {
            decodeAtom.setOwnerMemoryPool(null);
        }
        if (errorState.hasError()) {
            throw buildError();
        }
        if (!isActive() && getCancelReason() != SqlExecutionCircuitBreaker.STATE_OK) {
            throw buildInterruptionException();
        }
    }

    private void reduceFramesLocally() {
        hasTailSpun = false;
        queuedCount = 0;
        workStealCircuitBreaker.init(sqlExecutionContext.getCircuitBreaker());
        for (int i = 0; i < frameCount && isActive(); i++) {
            reduceLocally(i);
        }
        if (errorState.hasError()) {
            throw buildError();
        }
        if (!isActive() && getCancelReason() != SqlExecutionCircuitBreaker.STATE_OK) {
            throw buildInterruptionException();
        }
    }

    private void abandonRound(Throwable th) {
        // The dispatch loop can throw with tasks still queued; they must not outlive the round.
        try {
            cancel(SqlExecutionCircuitBreaker.STATE_CANCELLED);
            await();
        } catch (Throwable drainFailure) {
            th.addSuppressed(drainFailure);
        }
        this.roundReducer = null;
        this.roundTaskRowCounts = null;
    }

    private void endRound() {
        this.roundReducer = null;
        this.roundTaskRowCounts = null;
        doneLatch.reset();
        queuedCount = 0;
        reduceStartedCounter.set(0);
    }

    private void dispatchAndAwait(int taskCount) {
        dispatchTasks(taskCount);
        if (taskCount > 0) {
            awaitTasks();
        }
    }

    // Phase 1 of a dispatch: queues the tasks, running those the queue has no room for locally.
    private void dispatchTasks(int taskCount) {
        hasTailSpun = false;
        if (taskCount == 0) {
            queuedCount = 0;
            return;
        }

        // Initialize the circuit breaker for work stealing and local reduces.
        workStealCircuitBreaker.init(sqlExecutionContext.getCircuitBreaker());

        int queued = 0;
        int localCount = 0;
        final PageFrameReduceDispatcher dispatcher = messageBus.getPageFrameReduceDispatcher();

        // Phase 1: Dispatch all frames.
        // The try/finally ensures queuedCount is set even if reduceLocally() throws,
        // so that await() in close() properly drains in-flight tasks.
        final boolean isFiberSuspendable = isFiberSuspendable();
        final boolean canPark = dispatcher != null && isFiberSuspendable;
        boolean hasPublication = dispatcher == null || dispatcher.tryAcquirePublication();
        try {
            if (!hasPublication) {
                if (dispatcher.isCurrentFiberOwned()) {
                    for (int i = 0; i < taskCount && isActive(); i++) {
                        reduceLocally(i);
                        localCount++;
                    }
                } else {
                    cancel(SqlExecutionCircuitBreaker.STATE_CANCELLED);
                }
            } else {
                DISPATCH:
                for (int i = 0; i < taskCount; i++) {
                    while (true) {
                        if (!isActive()) {
                            break DISPATCH;
                        }
                        if (dispatcher != null && !hasPublication) {
                            hasPublication = dispatcher.tryAcquirePublication();
                            if (!hasPublication) {
                                if (dispatcher.isCurrentFiberOwned()) {
                                    reduceLocally(i);
                                    localCount++;
                                    break;
                                }
                                cancel(SqlExecutionCircuitBreaker.STATE_CANCELLED);
                                break DISPATCH;
                            }
                        }
                        final long observedProgress = canPark ? getProgressVersion() : 0;
                        final long observedSlotProgress = canPark
                                ? dispatcher.getRingProgressVersion(dispatcher.getUnorderedRing())
                                : 0;
                        final long cursor;
                        cursor = reducePubSeq.next();
                        if (cursor > -1) {
                            reduceQueue.get(cursor).of(this, i);
                            reducePubSeq.done(cursor);
                        }
                        if (cursor > -1) {
                            queued++;
                            break;
                        } else if (cursor == -1) {
                            if (dispatcher != null) {
                                dispatcher.releasePublication();
                                hasPublication = false;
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
                                    reduceLocally(i);
                                    localCount++;
                                    break;
                                }
                                workStealCircuitBreaker.init(sqlExecutionContext.getCircuitBreaker());
                                continue;
                            }
                            if (workStealingStrategy.shouldSteal(localCount)) {
                                if (stealWork()) {
                                    workStealCircuitBreaker.init(sqlExecutionContext.getCircuitBreaker());
                                } else if (isFiberSuspendable) {
                                    yieldOrPause(true);
                                }
                                continue;
                            }
                            // Reduce locally as fallback.
                            reduceLocally(i);
                            localCount++;
                            break;
                        } else {
                            Os.pause();
                        }
                    }
                }
            }
        } finally {
            this.queuedCount = queued;
            if (dispatcher != null && hasPublication) {
                dispatcher.releasePublication();
            }
        }
    }

    // Phases 2 and 3 of a dispatch: waits for the queued tasks and raises their first error.
    private void awaitTasks() {
        final int queued = queuedCount;
        final PageFrameReduceDispatcher dispatcher = messageBus.getPageFrameReduceDispatcher();
        final boolean isFiberSuspendable = isFiberSuspendable();
        final boolean canPark = dispatcher != null && isFiberSuspendable;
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
            workStealingStrategy.onBeforeDirectSteal();
            if (stealWork()) {
                workStealCircuitBreaker.init(circuitBreaker);
            } else if (canPark) {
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
            if (stealWork()) {
                workStealCircuitBreaker.init(circuitBreaker);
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

    public SOUnboundedCountDownLatch getDoneLatch() {
        return doneLatch;
    }

    public int getFrameCount() {
        return frameCount;
    }

    /**
     * Rows of the frame, or, while a round runs, of the round's task with this index.
     */
    public long getFrameRowCount(int frameIndex) {
        final LongList roundTaskRowCounts = this.roundTaskRowCounts;
        return roundTaskRowCounts != null ? roundTaskRowCounts.getQuick(frameIndex) : frameRowCounts.getQuick(frameIndex);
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

    /**
     * The page frame cursor the frames come from, or null for a sequence of rounds only.
     */
    public PageFrameCursor getPageFrameCursor() {
        return frameCursor;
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
        return symbolTableSource;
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
            if (deferFrameAddresses) {
                // every frame is read through the address cache and memory pools, which fill it in
                frameCursor.deferFrameAddresses();
            }
            localReduceMaxRows = base.getLocalReduceMaxRows(executionContext);
            symbolTableSource = frameCursor;
            frameAddressCache.of(base.getMetadata(), frameCursor);

            id = ID_SEQ.incrementAndGet();
            resetCancellation();
            doneLatch.reset();
            reduceStartedCounter.set(0);
            workStealingStrategy.of(reduceStartedCounter);
            errorState.clear();

            atom.init(frameCursor, executionContext);
        } catch (TableReferenceOutOfDateException e) {
            frameCursor = Misc.freeIfCloseable(frameCursor);
            symbolTableSource = null;
            throw e;
        } catch (Throwable th) {
            LOG.error().$("could not initialize unordered page frame sequence [error=").$(th).I$();
            frameCursor = Misc.free(frameCursor);
            symbolTableSource = null;
            throw th;
        }
        return this;
    }

    /**
     * Prepares a sequence that dispatches only rounds, see {@link #dispatchRound}, over rows its
     * caller scans itself: it opens no page frame cursor and has no frames. The symbol table
     * source is the caller's scan, which the rounds' tasks read through. The caller's atom is
     * initialized here, as {@link #of(RecordCursorFactory, SqlExecutionContext, int)} would.
     */
    public UnorderedPageFrameSequence<T> ofRounds(
            SymbolTableSource symbolTableSource,
            SqlExecutionContext executionContext
    ) throws SqlException {
        assert frameCursor == null;
        sqlExecutionContext = executionContext;
        memoryTracker = executionContext.getMemoryTracker();
        startTime = clock.getTicks();
        isUninterruptible = executionContext.isUninterruptible();
        if (localRecord == null) {
            localRecord = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER);
        }
        this.symbolTableSource = symbolTableSource;
        id = ID_SEQ.incrementAndGet();
        resetCancellation();
        doneLatch.reset();
        reduceStartedCounter.set(0);
        workStealingStrategy.of(reduceStartedCounter);
        errorState.clear();
        atom.init(symbolTableSource, executionContext);
        if (registeredContext == null && PageFrameSequence.isScopeTracked()) {
            // A round's tasks can still run after the caller's hasNext() returned, and read the
            // context's bind variables: whoever rewrites those first waits for the round.
            executionContext.registerPageFrameSequence(this);
            registeredContext = executionContext;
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
        if (registeredContext != null) {
            registeredContext.unregisterPageFrameSequence(this);
            registeredContext = null;
        }

        frameCount = 0;
        queuedCount = 0;
        roundReducer = null;
        roundTaskRowCounts = null;
        isReadyToDispatch = false;
        reduceFramesLocally = false;
        decodeFramesAhead = false;
        localReduceMaxRows = 0;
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
        symbolTableSource = null;
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, frameCursorToFree);
        CairoException.rethrowCleanupFailure(cleanupFailure);
    }

    /**
     * Stores the first error from a worker thread. Thread-safe (synchronized).
     */
    public void setError(Throwable th) {
        if (errorState.setError(th)) {
            cancelOnReducerError(th);
        }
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

    private void buildAddressCache() {
        PageFrame frame;
        if (deferFrameAddresses) {
            // sized once for the frames the cursor expects, see PageFrameAddressCache.reserveFrames()
            frameAddressCache.reserveFrames(frameCursor.getFrameCountHint());
        }
        long rows = 0;
        while ((frame = frameCursor.next()) != null) {
            final long frameRows = frame.getPartitionHi() - frame.getPartitionLo();
            rows += frameRows;
            frameRowCounts.add(frameRows);
            frameAddressCache.add(frameCount++, frame);
        }
        // Under the threshold, the frames are reduced on this thread, in frame order, as without the frame
        // dispatch switch, so that aggregates whose result depends on the order they see rows in (a DOUBLE
        // sum) give the same bits. Past LOCAL_REDUCE_MAX_FRAMES frames, the workers decode them first.
        final boolean isUnderRowThreshold = rows < localReduceMaxRows;
        decodeFramesAhead = isUnderRowThreshold
                && deferFrameAddresses
                && frameCount > LOCAL_REDUCE_MAX_FRAMES
                && atom instanceof FrameDecodeAheadAtom;
        reduceFramesLocally = isUnderRowThreshold && !decodeFramesAhead;
        if (localReduceMaxRows > 0) {
            countFrameOpens(reduceFramesLocally, decodeFramesAhead);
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
                LOG.error()
                        .$("local reduce error [error=").$(th)
                        .$(", id=").$(id)
                        .$(", frameIndex=").$(frameIndex)
                        .$(", frameCount=").$(frameCount)
                        .I$();
                // Record the error so dispatchAndAwait applies the same normalization as queued reducers.
                setError(th);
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
}
