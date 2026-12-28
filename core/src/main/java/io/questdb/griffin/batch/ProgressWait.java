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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.async.AsyncQueryProgressState;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.continuation.CancellationBinding;
import io.questdb.mp.continuation.Fiber;
import io.questdb.mp.continuation.FiberCancellationSignal;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.mp.continuation.TaskWaitRegistration;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The wait of an owner for the progress of work that signals it: hash builds, partition tasks, or the read of another
 * driver. The owner {@link #observe observes} the progress before it checks whether it can go on, and waits only when it
 * cannot, so progress signalled between the two fires the wait at once. Under a task-wait sink the wait registers with
 * the sink and the owner returns with saved state, to {@link #resume} when it runs again. Without one the owner checks
 * the circuit breaker and waits in place, see {@link TaskWait#awaitInPlace}, until the progress, the query's
 * cancellation or the periodic control check fires the wait. One registration serves every wait of its owner.
 */
public final class ProgressWait implements HeldWork.Held, QuietCloseable {
    // the longest an owner whose tasks may progress without a signal waits before it looks again, see #awaitBriefly
    private static final long BRIEF_WAIT_MILLIS = 1;
    private final AsyncQueryProgressState progress;
    private SqlExecutionContext context;
    private boolean isHeld;
    private boolean isRegistered;
    private long observedVersion;
    // made for the first wait: most owners never wait
    private @Nullable TaskWaitRegistration registration;
    private @Nullable Runnable signal;

    public ProgressWait() {
        this(new AsyncQueryProgressState());
    }

    /**
     * A wait for {@code progress}, which other owners can wait for too, each through a wait of its own.
     */
    public ProgressWait(AsyncQueryProgressState progress) {
        this.progress = progress;
    }

    /**
     * Runs {@code injection}, the pending injection of the engine's test hooks, at {@code stage} of {@code pipeline}, or
     * of a cursor's open without one, see {@link BatchTestHooks#setPendingInjection}: under task-wait sink
     * {@code sink}, it may register a wait with the sink and throw {@link QueryPendingException}, which the caller
     * resumes from as from any other wait at that point.
     */
    public static void injectPending(@Nullable BatchTestHooks.PendingInjection injection, @Nullable StageChain pipeline, @Nullable TaskWait.Sink sink,
                              int stage) {
        if (injection != null && sink != null) {
            injection.beforeStep(pipeline, sink, stage);
        }
    }

    /**
     * Ends the wait the owner registered, if any.
     */
    @Override
    public void close() {
        // a wait in place ended its registration itself
        if (isRegistered) {
            isRegistered = false;
            if (isHeld) {
                isHeld = false;
                HeldWork.unhold(this);
            }
            registration.close();
        }
    }

    @Override
    public @Nullable Throwable letGo(@Nullable Throwable failure) {
        try {
            close();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        return failure;
    }

    /**
     * Waits for progress after the version {@link #observe} read. With a task-wait sink in scope, registers the wait with
     * it and throws {@link QueryPendingException}; otherwise waits in place, and fails when the query was cancelled.
     */
    public void await() {
        await(QueryPendingException.INSTANCE);
    }

    /**
     * As above, a wait that {@code pending} tells of.
     */
    private void await(QueryPendingException pending) {
        final TaskWait.Sink sink = TaskWait.current();
        if (sink != null) {
            bindRegistration();
            isRegistered = true;
            sink.accept(registration);
            isHeld = HeldWork.hold(this);
            throw pending;
        }
        context.getCircuitBreaker().statefulThrowExceptionIfTrippedNoThrottle();
        throwIfScopeCancelled();
        if (hasChanged()) {
            return;
        }
        bindRegistration();
        throwIfCancelled(awaitInPlace());
    }

    /**
     * Waits in place for progress after the version {@link #observe} read, for at most {@link #BRIEF_WAIT_MILLIS}, and
     * fails when the query was cancelled: the wait of an owner whose tasks may progress without a signal, which parks
     * its thread or suspends its fiber and looks again that soon rather than spinning.
     */
    void awaitBriefly() {
        context.getCircuitBreaker().statefulThrowExceptionIfTrippedNoThrottle();
        throwIfScopeCancelled();
        if (hasChanged()) {
            return;
        }
        bindRegistration();
        registration.capWakeInterval(BRIEF_WAIT_MILLIS);
        throwIfCancelled(awaitInPlace());
    }

    /**
     * Returns with saved state through the task-wait sink in scope with a wait that fires as it registers, see
     * {@link #await}: an owner that could go on lets the sink's owner do its other work first.
     */
    void yieldToSink() {
        // a version the progress has passed fires the wait at once
        observedVersion = progress.getVersion() - 1;
        await(QueryPendingException.FOR_OTHERS);
    }

    /**
     * Waits in place, and never fails, for progress after the version {@link #observe} read: the wait of an owner that
     * stopped its work for the work to leave. No cancellation ends the wait, as the stop is already requested.
     */
    void drain() {
        if (hasChanged()) {
            return;
        }
        final CairoEngine engine = context.getCairoEngine();
        final CairoConfiguration configuration = engine.getConfiguration();
        registration().of(engine.getTimerShards(), configuration.getMillisecondClock(),
                Math.max(1, configuration.getQueryContinuationWakeIntervalMillis()),
                null, CancellationBinding.NO_GENERATION, null, CancellationBinding.NO_GENERATION);
        awaitInPlace();
    }

    boolean hasChanged() {
        return progress.getVersion() != observedVersion;
    }

    boolean isRegistered() {
        return isRegistered;
    }

    /**
     * Reads the progress version, which the owner does before it checks whether it can go on.
     */
    public void observe() {
        observedVersion = progress.getVersion();
    }

    /**
     * Prepares the waits of an execution in {@code context}.
     */
    public void of(SqlExecutionContext context) {
        close();
        this.context = context;
    }

    /**
     * Ends the wait the owner registered before it returned with saved state, if any, and fails when the query was
     * cancelled, ran out of time or lost its client meanwhile: the wait also fires at each control check for that, as the
     * tasks may make no progress.
     */
    public void resume() {
        if (isRegistered) {
            isRegistered = false;
            if (isHeld) {
                isHeld = false;
                HeldWork.unhold(this);
            }
            final int reason = registration.isCancelled() ? FiberWaitCoordinator.REASON_CANCEL : registration.getReason();
            registration.close();
            throwIfCancelled(reason);
            context.getCircuitBreaker().statefulThrowExceptionIfTrippedTimeThrottled();
        }
    }

    /**
     * Signals progress, from any thread.
     */
    public void signal() {
        progress.signalProgress();
    }

    /**
     * The wake that signals progress, for a wait to arm.
     */
    Runnable signaller() {
        if (signal == null) {
            signal = progress::signalProgress;
        }
        return signal;
    }

    private int awaitInPlace() {
        final long timeoutNanos = !Fiber.isMounted() ? registration.takeLocalWakeNanos() : 0L;
        try {
            return PlanAnalysis.awaitInPlace(registration, timeoutNanos, context);
        } finally {
            registration.close();
        }
    }

    private void bindRegistration() {
        context.bindTaskWait(registration());
    }

    private boolean register(FiberWaitCoordinator coordinator, long token) {
        return progress.register(coordinator, token, observedVersion);
    }

    private TaskWaitRegistration registration() {
        if (registration == null) {
            registration = new TaskWaitRegistration(this::register);
        }
        return registration;
    }

    private void throwIfCancelled(int reason) {
        if (reason == FiberWaitCoordinator.REASON_CANCEL || reason == FiberWaitCoordinator.REASON_SHUTDOWN) {
            context.getCircuitBreaker().statefulThrowExceptionIfTrippedNoThrottle();
            throw CairoException.queryCancelled();
        }
    }

    private void throwIfScopeCancelled() {
        final FiberCancellationSignal primary = SuspensionScope.getCancellationSignal();
        if (primary != null && primary.isCancelled(SuspensionScope.getCancellationSignalGeneration())) {
            throw CairoException.queryCancelled();
        }
        final FiberCancellationSignal supplemental = SuspensionScope.getSupplementalCancellationSignal();
        if (supplemental != null && supplemental.isCancelled(SuspensionScope.getSupplementalCancellationSignalGeneration())) {
            throw CairoException.queryCancelled();
        }
    }
}
