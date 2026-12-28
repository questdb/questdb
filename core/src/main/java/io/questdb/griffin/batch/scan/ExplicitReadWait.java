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

package io.questdb.griffin.batch.scan;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.read.FileTask;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchDriver;
import io.questdb.griffin.batch.HeldWork;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.mp.continuation.FiberEventWaitQueue;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.mp.continuation.TaskWaitRegistration;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicLong;

/**
 * The wait of a reader of explicit reads for the reads, opens and searches it started on the read pool. Their
 * completion wakes the reader, on the thread that completed them, see {@link #wake()}, which bumps a version. The
 * reader observes the version before it checks whether what it waits for is ready, see {@link #observe()}, and waits
 * only when it is not: a completion after the observation fires the wait at once, so no wake is lost.
 * <p>
 * A reader under a task-wait sink registers the wait with the sink and leaves its step with saved state, see
 * {@link #suspend}; the step that resumes it ends the wait first, see {@link #endPending()}, and fails when the query
 * was cancelled meanwhile. A reader without one waits in place, see {@link #await}. One wait serves every read of its
 * reader, one at a time; the reader's thread alone calls it, but for {@link #wake()}.
 */
final class ExplicitReadWait implements HeldWork.Held {
    private final FiberEventWaitQueue readyQueue = new FiberEventWaitQueue(FiberWaitCoordinator.REASON_PROGRESS);
    private final AtomicLong readyVersion = new AtomicLong();
    private final TaskWaitRegistration registration = new TaskWaitRegistration(this::register);
    private boolean isHeld;
    // whether the reader registered the wait with a sink, which it closes when it reads again
    private boolean isPending;
    private long observedVersion;

    @Override
    public @Nullable Throwable letGo(@Nullable Throwable failure) {
        try {
            closePending();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        return failure;
    }

    /**
     * Waits for a completion after the version the reader observed last: registers the wait with the task-wait sink in
     * scope and throws {@link QueryPendingException}, or, without a sink, waits in place and returns once a completion,
     * the query's cancellation or the periodic control check fires the wait; fails when the query was cancelled. The
     * caller checks again whether what it waits for is ready.
     */
    void await(SqlExecutionContext context) {
        if (TaskWait.current() != null) {
            throw suspend(context);
        }
        throwIfTripped(context.getCircuitBreaker());
        context.bindTaskWait(registration);
        final int reason;
        final boolean isCancelled;
        try {
            reason = PlanAnalysis.awaitInPlace(registration, context);
            isCancelled = registration.isCancelled();
        } finally {
            registration.close();
        }
        throwIfCancelled(isCancelled, reason);
        throwIfTripped(context.getCircuitBreaker());
    }

    /**
     * Waits for {@code task}, whose completion wakes the reader, with saved state unless it has completed, see
     * {@link #suspend}.
     */
    void await(FileTask task, SqlExecutionContext context) {
        // a task that completes once the version is observed fires the wait
        observe();
        if (task.isPending()) {
            throw suspend(context);
        }
    }

    /**
     * Closes the wait the reader registered, which a sink other than its driver's task never closes: the wait lets go
     * of its cancellation, which a cancelled query resets.
     */
    void closePending() {
        if (isPending) {
            isPending = false;
            if (isHeld) {
                isHeld = false;
                HeldWork.unhold(this);
            }
            registration.close();
        }
    }

    /**
     * Ends the wait the reader registered, as its step resumes: a wait that the query's cancellation or the shutdown of
     * the runtime ended fails the read, which would otherwise register a wait that ends again at once, until the read
     * completes.
     */
    void endPending() {
        if (isPending) {
            isPending = false;
            if (isHeld) {
                isHeld = false;
                HeldWork.unhold(this);
            }
            final int reason = registration.getReason();
            final boolean isCancelled = registration.isCancelled();
            registration.close();
            throwIfCancelled(isCancelled, reason);
        }
    }

    /**
     * The version of the completions, which a reader that starts reads takes before it starts them, to wait for their
     * completion later, see {@link #observe(long)}.
     */
    long getVersion() {
        return readyVersion.get();
    }

    /**
     * Observes the completions so far, before the reader checks whether what it waits for is ready.
     */
    void observe() {
        observedVersion = readyVersion.get();
    }

    /**
     * Observes the completions up to {@code version}, which {@link #getVersion()} returned: those after it fire the
     * wait.
     */
    void observe(long version) {
        observedVersion = version;
    }

    /**
     * Registers the wait with the task-wait sink of the reader's step and returns the exception that leaves the step
     * with saved state. A reader of explicit reads reads only in a step under its task wait, see {@link BatchDriver}.
     */
    QueryPendingException suspend(SqlExecutionContext context) {
        final TaskWait.Sink sink = TaskWait.current();
        assert sink != null : "read waited for outside a task wait";
        context.bindTaskWait(registration);
        isPending = true;
        try {
            sink.accept(registration);
        } catch (Throwable th) {
            closePending();
            throw th;
        }
        isHeld = HeldWork.hold(this);
        return QueryPendingException.FOR_READ;
    }

    /**
     * Wakes the reader if it waits, from any thread, which then checks whether what it waits for is ready.
     */
    void wake() {
        readyVersion.incrementAndGet();
        readyQueue.fireAll();
    }

    private static void throwIfCancelled(boolean isCancelled, int reason) {
        if (isCancelled || reason == FiberWaitCoordinator.REASON_CANCEL || reason == FiberWaitCoordinator.REASON_SHUTDOWN) {
            throw CairoException.queryCancelled();
        }
    }

    /**
     * Fails a wait in place once the query's breaker tripped, which may arm no signal of the wait. The check is a
     * boolean one, so that the stateful checks of an emission do not depend on how long its reads take.
     */
    private static void throwIfTripped(SqlExecutionCircuitBreaker breaker) {
        if (breaker.checkIfTripped()) {
            breaker.statefulThrowExceptionIfTrippedNoThrottle();
        }
    }

    private boolean register(FiberWaitCoordinator coordinator, long token) {
        if (!coordinator.armEvent(token, readyQueue)) {
            return false;
        }
        if (readyVersion.get() != observedVersion) {
            coordinator.fire(token, FiberWaitCoordinator.REASON_PROGRESS);
        }
        return true;
    }
}
