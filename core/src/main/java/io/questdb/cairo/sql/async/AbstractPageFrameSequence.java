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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionResources;
import io.questdb.mp.continuation.CancellationBinding;
import io.questdb.mp.continuation.Fiber;
import io.questdb.mp.continuation.FiberCancellationSignal;
import io.questdb.mp.continuation.FiberDispatchContext;
import io.questdb.mp.continuation.FiberEventWaitQueue;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.std.Os;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public abstract class AbstractPageFrameSequence {
    private static final int CANCEL_REASON_REDUCER_ERROR = -2;
    private static final int CANCEL_REASON_UNSET = -1;
    private final AtomicInteger cancelReason = new AtomicInteger(CANCEL_REASON_UNSET);
    private final FiberCancellationSignal cancellationSignal = new FiberCancellationSignal();
    private final AtomicLong progressVersion = new AtomicLong();
    private final FiberEventWaitQueue progressWaitQueue =
            new FiberEventWaitQueue(FiberWaitCoordinator.REASON_PROGRESS);
    private FiberDispatchContext dispatchContext;
    private SqlExecutionResources registeredResources;
    // The time, in milliseconds, that the tasks measure the query timeout from: when the owner bound
    // the sequence, or a later arm of the query's circuit breaker that the owner followed, see
    // refreshStartTime(). Volatile: the owner may move it while tasks that it published run.
    private volatile long startTime;

    public abstract void await();

    public CairoException buildInterruptionException() {
        final int reason = getCancelReason();
        if (reason == SqlExecutionCircuitBreaker.STATE_CANCELLED) {
            return CairoException.queryCancelled();
        }
        if (reason == SqlExecutionCircuitBreaker.STATE_BROKEN_CONNECTION) {
            return CairoException.queryDisconnected(getCircuitBreaker().getFd());
        }
        return CairoException.queryTimedOut();
    }

    public void cancel(int reason) {
        cancelIfChanged(reason);
    }

    public final void clearRegisteredResources(SqlExecutionResources expected) {
        if (registeredResources == expected) {
            registeredResources = null;
        }
    }

    public int getCancelReason() {
        final int reason = cancelReason.get();
        return reason == CANCEL_REASON_UNSET || reason == CANCEL_REASON_REDUCER_ERROR
                ? SqlExecutionCircuitBreaker.STATE_OK
                : reason;
    }

    public FiberCancellationSignal getCancellationSignal() {
        return cancellationSignal;
    }

    public abstract SqlExecutionCircuitBreaker getCircuitBreaker();

    public @Nullable FiberDispatchContext getDispatchContext() {
        return dispatchContext;
    }

    public long getProgressVersion() {
        return progressVersion.get();
    }

    /**
     * Returns the time, in milliseconds, that the sequence's tasks measure the query timeout from:
     * when the owner bound the sequence, or a later arm of the query's circuit breaker that the
     * owner followed; see {@link #refreshStartTime()}.
     */
    public long getStartTime() {
        return startTime;
    }

    public boolean isActive() {
        return cancelReason.get() == CANCEL_REASON_UNSET;
    }

    public abstract boolean isUninterruptible();

    public void onExecutionResourcesDrain() {
    }

    /**
     * Moves the time that the sequence's tasks measure the query timeout from up to when the
     * query's circuit breaker last armed its timer, if that is later. A PostgreSQL portal re-arms
     * the breaker at each Execute that resumes it, and a cursor may first publish or check the
     * sequence's tasks in any such Execute, so the owner calls this at the start of every call that
     * publishes tasks or checks the start: the client's time between Execute messages then does not
     * count, as it does not for a serial cursor, which checks the breaker's own timer. Only the
     * owner calls it; the reducers read the start.
     */
    public void refreshStartTime() {
        final long timerStart = getCircuitBreaker().getTimerStart();
        if (timerStart > startTime) {
            startTime = timerStart;
        }
    }

    private static boolean isCancelReasonTransitionAllowed(int current, int next) {
        return current == CANCEL_REASON_UNSET
                || current == SqlExecutionCircuitBreaker.STATE_OK
                && next != SqlExecutionCircuitBreaker.STATE_OK
                && next != CANCEL_REASON_REDUCER_ERROR;
    }

    private boolean hasNonInterruptionWon(int interruptionReason) {
        cancel(interruptionReason);
        final int reason = cancelReason.get();
        return reason == SqlExecutionCircuitBreaker.STATE_OK || reason == CANCEL_REASON_REDUCER_ERROR;
    }

    // Hoist out of collect/dispatch loops: invariant while the loop runs, and each evaluation
    // costs a carrier-identity lookup.
    protected static boolean isFiberSuspendable() {
        return SuspensionScope.isFiberMode() && Fiber.isMounted();
    }

    // An owner under a CPU limit may wait for its group's budget at any poll, and a stolen frame must not
    // wait with it: its query would stall on a budget that is not its own. Such an owner does not steal (see
    // isStealingAllowed()), so this covers a frame that an owner claims as a limit appears.
    static boolean isReducerSuspendable(
            AbstractPageFrameSequence frameSequence,
            @Nullable AbstractPageFrameSequence stealingFrameSequence
    ) {
        return isFiberSuspendable()
                && (stealingFrameSequence == null || stealingFrameSequence == frameSequence || !Fiber.isDispatchLimited());
    }

    // An owner under a CPU limit takes nothing from the shared reduce queue. The queue holds every query's frames in
    // turn, so a steal would reduce other queries' frames on its group's grant. It reduces the frames it did not publish
    // itself and waits for helpers to reduce the frames it did. Hoist out of loops, as isFiberSuspendable(), and read
    // again after each task the owner steals: a limit may appear mid-query, and the steal costs far more than the read.
    protected static boolean isStealingAllowed() {
        return !Fiber.isDispatchLimited();
    }

    // A suspended reducer may hold the frame this owner waits for and need its carrier to resume.
    protected static void yieldOrPause(boolean isFiberSuspendable) {
        if (!isFiberSuspendable || !Fiber.yieldCooperatively()) {
            Os.pause();
        }
    }

    protected final void awaitProgress(
            PageFrameReduceDispatcher dispatcher,
            long observedSequenceProgress,
            boolean isDraining
    ) {
        awaitProgress(dispatcher, observedSequenceProgress, 0, isDraining, -1);
    }

    protected final void awaitProgress(
            PageFrameReduceDispatcher dispatcher,
            long observedSequenceProgress,
            long observedRingProgress,
            boolean isDraining,
            int ring
    ) {
        final boolean isInterruptible = !isDraining && !isUninterruptible();
        final SqlExecutionCircuitBreaker circuitBreaker = isInterruptible ? getCircuitBreaker() : null;
        FiberCancellationSignal cancellationSignal = isInterruptible
                ? SuspensionScope.getCancellationSignal()
                : null;
        long cancellationSignalGeneration = isInterruptible
                ? SuspensionScope.getCancellationSignalGeneration()
                : CancellationBinding.NO_GENERATION;
        FiberCancellationSignal supplementalCancellationSignal = isInterruptible
                ? SuspensionScope.getSupplementalCancellationSignal()
                : null;
        final long supplementalCancellationSignalGeneration = isInterruptible
                ? SuspensionScope.getSupplementalCancellationSignalGeneration()
                : CancellationBinding.NO_GENERATION;
        if (cancellationSignal == null && circuitBreaker != null) {
            final CancellationBinding cancellationBinding = SuspensionScope.getCancellationBindingScratch();
            circuitBreaker.copyCancelledFlagTo(cancellationBinding);
            final AtomicBoolean cancelledFlag = cancellationBinding.getFlag();
            if (cancelledFlag instanceof FiberCancellationSignal signal) {
                cancellationSignal = signal;
                cancellationSignalGeneration = cancellationBinding.getGeneration(cancelledFlag);
            }
        }
        if (supplementalCancellationSignal == cancellationSignal) {
            supplementalCancellationSignal = null;
        }
        final boolean isProgressWaitTerminated;
        try {
            isProgressWaitTerminated = dispatcher.isProgressWaitTerminated(
                    this,
                    observedSequenceProgress,
                    observedRingProgress,
                    cancellationSignal,
                    cancellationSignalGeneration,
                    supplementalCancellationSignal,
                    supplementalCancellationSignalGeneration,
                    circuitBreaker,
                    isDraining,
                    ring
            );
        } catch (CairoException e) {
            if (isInterruptionSuperseded(e)) {
                Os.pause();
                return;
            }
            throw e;
        }
        if (isProgressWaitTerminated) {
            if (!isDraining && dispatcher.isQuiescing()) {
                if (!hasNonInterruptionWon(SqlExecutionCircuitBreaker.STATE_CANCELLED)) {
                    throw buildInterruptionException();
                }
                Os.pause();
                return;
            }
            if (!isDraining && !hasNonInterruptionWon(SqlExecutionCircuitBreaker.STATE_CANCELLED)) {
                throw buildInterruptionException();
            }
            Os.pause();
        }
    }

    boolean cancelIfChanged(int reason) {
        while (true) {
            final int current = cancelReason.get();
            if (!isCancelReasonTransitionAllowed(current, reason)) {
                return false;
            }
            if (cancelReason.compareAndSet(current, reason)) {
                if (reason != SqlExecutionCircuitBreaker.STATE_OK) {
                    cancellationSignal.cancel();
                }
                return true;
            }
        }
    }

    final void cancelOnReducerError(Throwable th) {
        final int interruptionReason = th instanceof CairoException e
                ? e.getInterruptionReason()
                : SqlExecutionCircuitBreaker.STATE_OK;
        cancel(interruptionReason == SqlExecutionCircuitBreaker.STATE_OK
                ? CANCEL_REASON_REDUCER_ERROR
                : interruptionReason);
    }

    protected final void detachContextIfOwnerCannotPark() {
        if (dispatchContext != null && !isFiberSuspendable()) {
            dispatchContext = null;
        }
    }

    // The circuit breaker belongs to the owner's thread, so only the owner records it as the scope's cancellation
    // source, and not for an uninterruptible sequence, as the owner's progress wait does. A drain records it too,
    // although its progress wait does not check it: a read that parks in a drained task then ends early once the
    // breaker trips, when the query has failed anyway.
    void enterReducerCancellationScope(boolean isOwner) {
        final CancellationBinding cancellationBinding = SuspensionScope.getCancellationBindingScratch();
        getCircuitBreaker().copyCancelledFlagTo(cancellationBinding);
        final AtomicBoolean cancelledFlag = cancellationBinding.getFlag();
        final FiberCancellationSignal supplementalCancellationSignal;
        final long supplementalCancellationSignalGeneration;
        if (cancelledFlag instanceof FiberCancellationSignal signal && signal != cancellationSignal) {
            supplementalCancellationSignal = signal;
            supplementalCancellationSignalGeneration = cancellationBinding.getGeneration(cancelledFlag);
        } else {
            supplementalCancellationSignal = null;
            supplementalCancellationSignalGeneration = CancellationBinding.NO_GENERATION;
        }
        SuspensionScope.enterCancellationSignal(cancellationSignal);
        SuspensionScope.enterSupplementalCancellationSignal(
                supplementalCancellationSignal,
                supplementalCancellationSignalGeneration
        );
        SuspensionScope.enterCancellationSource(isOwner && !isUninterruptible() ? getCircuitBreaker() : null);
    }

    FiberEventWaitQueue getProgressWaitQueue() {
        return progressWaitQueue;
    }

    protected final boolean isInterruptionSuperseded(CairoException exception) {
        final int interruptionReason = exception.getInterruptionReason();
        if (interruptionReason == SqlExecutionCircuitBreaker.STATE_OK) {
            return false;
        }
        if (hasNonInterruptionWon(interruptionReason)) {
            return true;
        }
        if (getCancelReason() != interruptionReason) {
            throw buildInterruptionException();
        }
        return false;
    }

    final boolean isReducerFailureReportable(Throwable th) {
        final int reason = cancelReason.get();
        return reason == CANCEL_REASON_UNSET
                || reason == SqlExecutionCircuitBreaker.STATE_OK
                || !(th instanceof CairoException e && e.isInterruption());
    }

    protected final void registerExecutionResources(SqlExecutionContext executionContext) {
        final SqlExecutionResources resources = executionContext.getExecutionResources();
        if (resources != null) {
            if (registeredResources == resources) {
                return;
            }
            assert registeredResources == null;
            if (registeredResources != null) {
                registeredResources.unregisterPageFrameSequence(this);
                registeredResources = null;
            }
            resources.registerPageFrameSequence(this);
            registeredResources = resources;
        }
    }

    protected final void resetCancellation() {
        dispatchContext = Fiber.captureParallelDispatchContext();
        cancellationSignal.reopen();
        cancelReason.set(CANCEL_REASON_UNSET);
    }

    protected final void unregisterExecutionResources() {
        final SqlExecutionResources resources = registeredResources;
        if (resources != null) {
            registeredResources = null;
            resources.unregisterPageFrameSequence(this);
        }
    }

    void setStartTime(long startTime) {
        this.startTime = startTime;
    }

    void signalProgress() {
        progressVersion.incrementAndGet();
        progressWaitQueue.fireAll();
    }
}
