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
    private static final int BEGIN_PRODUCE = 0;
    private static final int BEGIN_WAIT = 2;
    private final AsyncQueryErrorState error = new AsyncQueryErrorState();
    // nested producers, armed waits, and shared work currently held while producing the rows
    private final HeldWork held = new HeldWork();
    // the progress of the producer, which the readers that wait for another to compute the rows observe
    private final AsyncQueryProgressState progress = new AsyncQueryProgressState();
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
     * does. A reader that stops before the rows are complete leaves the producer to another. It may return with saved
     * state after registering a task wait, and the next call goes on.
     */
    final void complete(SharedInput<?> reader, ProgressWait wait) {
        wait.resume();
        while (true) {
            wait.observe();
            final int state = beginProducing(reader);
            if (state == BEGIN_PRODUCE) {
                boolean isCompleted = false;
                boolean isPending = false;
                Throwable thrown = null;
                final HeldWork outerHeld = HeldWork.enter(held);
                if (outerHeld != null) {
                    outerHeld.add(reader.producerHold);
                }
                try {
                    produce();
                    isCompleted = true;
                } catch (QueryPendingException pending) {
                    isPending = true;
                    thrown = pending;
                    throw pending;
                } catch (Throwable th) {
                    thrown = th;
                    throw th;
                } finally {
                    HeldWork.enter(outerHeld);
                    final Throwable cleanupFailure = endProducing(reader, outerHeld, isCompleted, isPending, thrown);
                    if (thrown == null) {
                        CairoException.rethrowCleanupFailure(cleanupFailure);
                    } else if (cleanupFailure != null && cleanupFailure != thrown) {
                        Misc.foldCleanupFailure(thrown, cleanupFailure);
                    }
                }
                return;
            }
            if (state == BEGIN_COMPLETE) {
                return;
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
                assert producingReader == null && !isProducing && !isLettingGo && !held.hasHeld()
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
            if (!held.hasHeld()) {
                leaveProducer();
                return failure;
            }
            isProducing = true;
            isLettingGo = true;
        }
        return letGoOutsideMonitor(failure, false);
    }

    /**
     * Decides under this monitor whether {@code reader} produces the rows, finds them already complete (marking
     * {@code reader} complete before returning), or waits for another producing reader.
     */
    private synchronized int beginProducing(SharedInput<?> reader) {
        if (isLettingGo) {
            return BEGIN_WAIT;
        }
        if (error.hasError()) {
            error.throwError();
        }
        if (isComplete) {
            if (!reader.isFinished()) {
                reader.markComplete();
            }
            return BEGIN_COMPLETE;
        }
        if (isProducing || producingReader != null && producingReader != reader) {
            return BEGIN_WAIT;
        }
        producingReader = reader;
        isProducing = true;
        return BEGIN_PRODUCE;
    }

    private @Nullable Throwable endProducing(
            SharedInput<?> reader,
            @Nullable HeldWork outerHeld,
            boolean isCompleted,
            boolean isPending,
            @Nullable Throwable failure
    ) {
        final boolean isLeaving;
        final boolean hasHeldToRelease;
        Throwable cleanupFailure = null;
        synchronized (this) {
            if (isCompleted) {
                isComplete = true;
                if (!reader.isFinished()) {
                    reader.markComplete();
                }
            } else if (failure != null && !isPending) {
                error.setError(failure);
            }
            isLeaving = !isPending || reader.isFinished();
            if (!isLeaving) {
                isProducing = false;
                hasHeldToRelease = false;
            } else if (held.hasHeld()) {
                isLettingGo = true;
                hasHeldToRelease = true;
            } else {
                isProducing = false;
                leaveProducer();
                if (isComplete && unfinishedReaders == 0) {
                    cleanupFailure = releaseRowsOnce(null);
                }
                hasHeldToRelease = false;
            }
        }
        if (outerHeld != null && isLeaving) {
            outerHeld.remove(reader.producerHold);
        }
        if (hasHeldToRelease) {
            return letGoOutsideMonitor(cleanupFailure, false);
        }
        return cleanupFailure;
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
                    // defer leaveProducer() and (when isComplete && isLast) releaseRowsOnce() to endProducing()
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
                } else if (held.hasHeld()) {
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
        try {
            failure = held.letGo(failure);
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
}
