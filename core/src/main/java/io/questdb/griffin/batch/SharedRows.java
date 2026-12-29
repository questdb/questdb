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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.cairo.sql.async.AsyncQueryProgressState;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.mp.continuation.CancellationBinding;
import io.questdb.mp.continuation.FiberCancellationSignal;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The rows of a plan that several consumers of an execution read, which the execution computes once: it stores them, see
 * {@link StoredRows}, or hands them out as they come, see {@link HandedOutRows}. Each consumer reads them as a
 * {@link SharedInput} of its drivers. The consumers may run on threads of their own, such as those of two hash builds: the
 * first that needs the rows computes them, and the others wait for it, see {@link #complete}. The readers own the result,
 * which the last one to close frees; the producer stays open for its SYMBOL dictionaries until the last one releases.
 */
abstract class SharedRows {
    private static final int BEGIN_COMPLETE = 1;
    private static final int BEGIN_FINISHED = 3;
    private static final int BEGIN_PRODUCE = 0;
    private static final int BEGIN_WAIT = 2;
    private final AsyncQueryErrorState error = new AsyncQueryErrorState();
    // nested producers, armed waits, and shared work currently held while producing the rows
    private final HeldWork held = new HeldWork();
    // captures the producer's saved wait so it is armed under isProducing and closed cleanly on hand-back
    private final ProducerSink producerSink = new ProducerSink();
    // the progress of the producer, which the readers that wait for another to compute the rows observe
    private final AsyncQueryProgressState progress = new AsyncQueryProgressState();
    private final Runnable producerWake = progress::signalProgress;
    // the armed wait owned by the suspended producer, closed on hand-back or stop; guarded by this
    private @Nullable TaskWait armedWait;
    private boolean isComplete;
    // whether a thread is currently releasing held resources outside this monitor
    private boolean isLettingGo;
    // whether the producing reader runs the producer now, rather than waits with saved state
    private boolean isProducing;
    private boolean isRowsReleased;
    // whether the last reader requested producer.stop() while isLettingGo was true
    private boolean isStopPending;
    private int openCount;
    // the reader that computes the rows, or null
    private @Nullable SharedInput<?> producingReader;
    private int readerCount;
    private int unfinishedReaders;

    /**
     * Opens the producer for the first reader of an execution, as steps of {@code open}.
     */
    void beginOpen(BatchOpen open) throws SqlException {
        final boolean isFirst;
        synchronized (this) {
            isFirst = openCount++ == 0;
            if (isFirst) {
                unfinishedReaders = 1;
                error.clear();
                held.clear();
                armedWait = null;
                isComplete = false;
                isLettingGo = false;
                isProducing = false;
                isRowsReleased = false;
                isStopPending = false;
                producingReader = null;
            } else {
                unfinishedReaders++;
            }
        }
        if (isFirst) {
            openProducer(open);
        }
    }

    /**
     * Completes the rows for {@code reader}, which waits with {@code wait}: computes them, or waits for the reader that
     * does. Returns {@code true} once the rows are complete, or {@code false} if {@code reader} already finished. A
     * reader that stops before the rows are complete leaves the producer to another. It may return with saved state
     * after registering a task wait, and the next call goes on.
     */
    final boolean complete(SharedInput<?> reader, ProgressWait wait) {
        wait.resume();
        while (true) {
            wait.observe();
            final int state;
            TaskWait resumedWait = null;
            synchronized (this) {
                if (isLettingGo) {
                    state = BEGIN_WAIT;
                } else if (error.hasError()) {
                    error.throwError();
                    state = BEGIN_WAIT;
                } else if (reader.isFinished()) {
                    state = BEGIN_FINISHED;
                } else if (isComplete) {
                    reader.markComplete();
                    state = BEGIN_COMPLETE;
                } else if (isProducing || producingReader != null && producingReader != reader) {
                    state = BEGIN_WAIT;
                } else {
                    producingReader = reader;
                    resumedWait = armedWait;
                    armedWait = null;
                    isProducing = true;
                    state = BEGIN_PRODUCE;
                }
            }
            if (state == BEGIN_PRODUCE) {
                boolean isCompleted = false;
                boolean isReaderFinished = false;
                QueryPendingException pendingCaught = null;
                TaskWait pendingWait = null;
                Throwable thrown = null;
                boolean isLeaving = true;
                final SuspensionScope.CarrierScope scope = SuspensionScope.scope();
                final FiberCancellationSignal previousStop = SuspensionScope.getSupplementalCancellationSignal(scope);
                final long previousStopGeneration = SuspensionScope.getSupplementalCancellationSignalGeneration(scope);
                final TaskWait.Sink outerSink = TaskWait.current();
                final boolean isInDriver = SideWork.isInDriver();
                final boolean hasOtherWork = SideWork.isBesideOther();
                HeldWork outerHeld = null;
                boolean isHeldEntered = false;
                boolean isProducerSinkEntered = false;
                boolean isStopHidden = false;
                try {
                    outerHeld = HeldWork.enter(held);
                    isHeldEntered = true;
                    if (outerHeld != null) {
                        outerHeld.add(reader.producerHold);
                    }
                    if (outerSink != null) {
                        producerSink.enter(isInDriver, hasOtherWork);
                        TaskWait.enter(producerSink);
                        isProducerSinkEntered = true;
                    }
                    // Hide the reader's own segment stop signal so stopping one reader never cancels the shared producer
                    // for surviving readers; primary query cancellation remains active.
                    SuspensionScope.enterSupplementalCancellationSignal(scope, null, CancellationBinding.NO_GENERATION);
                    isStopHidden = true;
                    if (resumedWait != null) {
                        final int reason = resumedWait.getReason();
                        final TaskWait toClose = resumedWait;
                        resumedWait = null;
                        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(null, toClose));
                        if (reason == FiberWaitCoordinator.REASON_CANCEL || reason == FiberWaitCoordinator.REASON_SHUTDOWN) {
                            throw CairoException.queryCancelled();
                        }
                    }
                    produce();
                    isCompleted = true;
                } catch (QueryPendingException pending) {
                    pendingCaught = pending;
                    if (isProducerSinkEntered) {
                        pendingWait = producerSink.takePending();
                    }
                    if (pendingWait != null) {
                        // Observe before arming so an immediate/concurrent producerWake never misses this wait.
                        wait.observe();
                        final boolean isFinishedBeforeArm;
                        synchronized (this) {
                            isFinishedBeforeArm = reader.isFinished();
                        }
                        if (!isFinishedBeforeArm) {
                            // Arm while isProducing is still true so concurrent finish/yield cannot close pendingWait
                            // mid-arm or hand producingReader to another reader on the same wait registration.
                            try {
                                pendingWait.arm(producerWake);
                            } catch (Throwable armErr) {
                                pendingCaught = null;
                                thrown = armErr;
                                throw armErr;
                            }
                        }
                    }
                } catch (Throwable th) {
                    thrown = th;
                    throw th;
                } finally {
                    Throwable cleanupFailure = null;
                    if (resumedWait != null) {
                        cleanupFailure = Misc.freeBestEffort(cleanupFailure, resumedWait);
                    }
                    if (isProducerSinkEntered) {
                        final TaskWait stray = producerSink.takePending();
                        if (stray != null && stray != pendingWait) {
                            cleanupFailure = Misc.freeBestEffort(cleanupFailure, stray);
                        }
                        TaskWait.enter(outerSink);
                    }
                    if (isHeldEntered) {
                        HeldWork.enter(outerHeld);
                    }
                    if (isStopHidden) {
                        SuspensionScope.enterSupplementalCancellationSignal(previousStop, previousStopGeneration);
                    }
                    final boolean isPending = pendingCaught != null;
                    final boolean hasHeldToRelease;
                    synchronized (this) {
                        isReaderFinished = reader.isFinished();
                        if (isCompleted) {
                            isComplete = true;
                            if (!isReaderFinished) {
                                reader.markComplete();
                            }
                        } else if (thrown != null && !isPending) {
                            error.setError(thrown);
                        }
                        isLeaving = !isPending || pendingWait == null || isReaderFinished;
                        if (!isLeaving) {
                            armedWait = pendingWait;
                            isProducing = false;
                            hasHeldToRelease = false;
                        } else if (held.hasHeld() || pendingWait != null || armedWait != null) {
                            if (pendingWait != null) {
                                armedWait = pendingWait;
                            }
                            isLettingGo = true;
                            hasHeldToRelease = true;
                        } else {
                            isProducing = false;
                            leaveProducer();
                            if (isComplete && unfinishedReaders == 0) {
                                cleanupFailure = releaseRowsOnce(cleanupFailure);
                            }
                            hasHeldToRelease = false;
                        }
                    }
                    if (outerHeld != null && isLeaving) {
                        outerHeld.remove(reader.producerHold);
                    }
                    if (hasHeldToRelease) {
                        cleanupFailure = letGoOutsideMonitor(cleanupFailure, false);
                    }
                    if (thrown == null) {
                        if (cleanupFailure != null && (!isPending || isLeaving)) {
                            CairoException.rethrowCleanupFailure(cleanupFailure);
                        }
                    } else if (cleanupFailure != null && cleanupFailure != thrown) {
                        Misc.foldCleanupFailure(thrown, cleanupFailure);
                    }
                }
                if (isCompleted) {
                    return !isReaderFinished;
                }
                if (isLeaving) {
                    if (pendingCaught != null && !isReaderFinished) {
                        throw pendingCaught;
                    }
                    return false;
                }
                wait.await(pendingCaught);
            }
            if (state == BEGIN_COMPLETE || state == BEGIN_FINISHED) {
                final HeldWork currentOuter = HeldWork.current();
                if (currentOuter != null) {
                    currentOuter.remove(reader.producerHold);
                }
                return state == BEGIN_COMPLETE;
            }
            wait.await();
        }
    }

    /**
     * Ends the read of {@code reader}, which reads no row from here on. The last reader to end lets go of the rows. When
     * they are not complete, after a failure or an early end, it stops the producer instead, whose drivers may still work
     * for them: the release of the execution, which waits for them, lets go of the rows.
     */
    final @Nullable Throwable finish(SharedInput<?> reader, @Nullable Throwable failure) {
        return finish(reader, failure, false);
    }

    /**
     * Frees the rows with their last reader.
     */
    @Nullable Throwable free(@Nullable Throwable failure) {
        return --readerCount > 0 ? failure : freeRows(failure);
    }

    /**
     * Frees the producer, and what holds its rows.
     */
    @Nullable Throwable freeRows(@Nullable Throwable failure) {
        return Misc.freeBestEffort(failure, getProducer());
    }

    /**
     * What computes the rows, which they own.
     */
    abstract BatchSource getProducer();

    SymbolTable newSymbolTable(int columnIndex) {
        return getProducer().newSymbolTable(columnIndex);
    }

    /**
     * The wait of a new reader, which owns the rows with the others, for the one that computes them, see {@link #complete}.
     */
    ProgressWait newReaderWait() {
        readerCount++;
        return new ProgressWait(progress);
    }

    /**
     * Opens the producer for an execution, as steps of {@code open}.
     */
    void openProducer(BatchOpen open) throws SqlException {
        getProducer().beginOpen(open);
    }

    /**
     * Runs the producer to its end. It may return with saved state after registering a task wait, and the next call goes on.
     */
    abstract void produce();

    /**
     * Releases a reader of the execution, whose read ended; the last one releases the producer.
     */
    @Nullable Throwable release(@Nullable Throwable failure) {
        final boolean isLast;
        synchronized (this) {
            isLast = --openCount == 0;
        }
        if (isLast) {
            synchronized (this) {
                assert producingReader == null && !isProducing && !isLettingGo && !held.hasHeld() && armedWait == null
                        : "shared rows released with active producer state";
            }
            failure = getProducer().release(failure);
            synchronized (this) {
                failure = releaseRowsOnce(failure);
            }
        }
        return failure;
    }

    /**
     * Lets go of the rows, which no reader needs any more.
     */
    @Nullable Throwable releaseRows(@Nullable Throwable failure) {
        return failure;
    }

    /**
     * Stops {@code reader}'s participation in producing the rows if it has not yet completed them, under this object's
     * monitor so it cannot race with {@link #complete} transitioning {@code reader} to reading stored rows, while
     * calling {@code getProducer().stop()} strictly outside this monitor.
     */
    final void stopIfIncomplete(SharedInput<?> reader) {
        CairoException.rethrowCleanupFailure(finish(reader, null, true));
    }

    /**
     * Hands back the producer role that {@code reader} holds while suspended, recursively releasing every nested
     * producer and armed wait owned by this producer without ending {@code reader}'s participation.
     */
    final @Nullable Throwable yieldProducer(SharedInput<?> reader, @Nullable Throwable failure) {
        synchronized (this) {
            if (producingReader != reader || isComplete || isProducing) {
                return failure;
            }
            if (!held.hasHeld() && armedWait == null) {
                leaveProducer();
                return failure;
            }
            isProducing = true;
            isLettingGo = true;
        }
        return letGoOutsideMonitor(failure, false);
    }

    private @Nullable Throwable finish(SharedInput<?> reader, @Nullable Throwable failure, boolean onlyIfIncomplete) {
        boolean isStopRequired;
        boolean hasHeldToRelease = false;
        synchronized (this) {
            if (onlyIfIncomplete && (!reader.isOpen() || reader.isComplete())) {
                return failure;
            }
            if (!reader.endRead()) {
                return failure;
            }
            final boolean isLast = --unfinishedReaders == 0;
            if (producingReader == reader) {
                if (isProducing) {
                    // defer leaveProducer() and (when isComplete && isLast) releaseRowsOnce() to complete()
                    if (isLast && !isComplete) {
                        if (isLettingGo) {
                            isStopPending = true;
                            isStopRequired = false;
                        } else {
                            isStopRequired = true;
                        }
                    } else {
                        isStopRequired = false;
                    }
                } else if (held.hasHeld() || armedWait != null) {
                    isProducing = true;
                    isLettingGo = true;
                    hasHeldToRelease = true;
                    isStopRequired = isLast && !isComplete;
                } else {
                    leaveProducer();
                    if (isLast && isComplete) {
                        return releaseRowsOnce(failure);
                    }
                    isStopRequired = isLast && !isComplete;
                }
            } else if (!isLast) {
                return failure;
            } else if (isComplete) {
                return releaseRowsOnce(failure);
            } else if (isLettingGo) {
                isStopPending = true;
                return failure;
            } else {
                isStopRequired = true;
            }
        }
        if (hasHeldToRelease) {
            return letGoOutsideMonitor(failure, isStopRequired);
        }
        if (isStopRequired) {
            try {
                getProducer().stop();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        return failure;
    }

    private void leaveProducer() {
        producingReader = null;
        progress.signalProgress();
    }

    /**
     * Releases all nested held resources outside this monitor, always clearing {@code isProducing}/{@code isLettingGo},
     * waking waiters, and honoring any deferred producer stop even if an {@link Error} escapes {@code held.letGo()}.
     */
    private @Nullable Throwable letGoOutsideMonitor(@Nullable Throwable failure, boolean isStopRequired) {
        boolean isDeferredStop = isStopRequired;
        final TaskWait waitToClose;
        synchronized (this) {
            waitToClose = armedWait;
            armedWait = null;
        }
        try {
            failure = held.letGo(failure);
            failure = Misc.freeBestEffort(failure, waitToClose);
        } finally {
            synchronized (this) {
                isProducing = false;
                isLettingGo = false;
                leaveProducer();
                if (isStopPending) {
                    isDeferredStop |= !isComplete;
                    isStopPending = false;
                }
                if (isComplete && unfinishedReaders == 0) {
                    failure = releaseRowsOnce(failure);
                }
            }
            if (isDeferredStop) {
                try {
                    getProducer().stop();
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
        }
        return failure;
    }

    private @Nullable Throwable releaseRowsOnce(@Nullable Throwable failure) {
        if (!isRowsReleased) {
            isRowsReleased = true;
            return releaseRows(failure);
        }
        return failure;
    }

    /**
     * Task-wait sink active while a reader runs {@link #produce()}, capturing the producer's internal wait so
     * {@link SharedRows} arms it while {@code isProducing} is true and closes it cleanly on hand-back.
     */
    static final class ProducerSink implements TaskWait.Sink {
        private boolean hasOtherWork;
        private boolean isInDriver;
        private @Nullable TaskWait pending;

        @Override
        public void accept(TaskWait wait) {
            assert pending == null;
            pending = wait;
        }

        void enter(boolean isInDriver, boolean hasOtherWork) {
            assert pending == null;
            this.isInDriver = isInDriver;
            this.hasOtherWork = hasOtherWork;
        }

        boolean hasOtherWork() {
            return hasOtherWork;
        }

        boolean isInDriver() {
            return isInDriver;
        }

        @Nullable TaskWait takePending() {
            final TaskWait wait = pending;
            pending = null;
            return wait;
        }
    }
}
