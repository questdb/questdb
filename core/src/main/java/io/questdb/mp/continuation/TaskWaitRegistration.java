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

package io.questdb.mp.continuation;

import io.questdb.std.datetime.millitime.MillisecondClock;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.TimeUnit;

/**
 * A saved-state wait: its sources, the query's cancellation and a periodic timer fire the wake its owner arms. One
 * registration serves the successive waits of its owner, each with a new token, so an event of an earlier wait is
 * ignored. The wake runs outside this registration's monitor and only makes work ready.
 */
public class TaskWaitRegistration extends TaskWait implements FiberWaitCoordinator.Target {
    private final FiberWaitCoordinator coordinator = new FiberWaitCoordinator(this);
    private final Source source;
    private @Nullable FiberCancellationSignal cancellation;
    private long cancellationGeneration = CancellationBinding.NO_GENERATION;
    private @Nullable MillisecondClock clock;
    private boolean closed;
    private boolean isArming;
    private boolean isWakePending;
    private volatile int reason;
    private @Nullable FiberEventWaitQueue shutdownQueue = Fiber.currentShutdownWaitQueue();
    private @Nullable FiberCancellationSignal supplementalCancellation;
    private long supplementalGeneration = CancellationBinding.NO_GENERATION;
    private @Nullable TimerShards timers;
    private long token;
    private Runnable wake;
    private long wakeIntervalMillis;

    public TaskWaitRegistration(Source source) {
        this.source = source;
    }

    public TaskWaitRegistration(
            Source source,
            @Nullable TimerShards timers,
            @Nullable MillisecondClock clock,
            long wakeIntervalMillis,
            @Nullable FiberCancellationSignal cancellation,
            long cancellationGeneration,
            @Nullable FiberCancellationSignal supplementalCancellation,
            long supplementalGeneration
    ) {
        this(source);
        of(timers, clock, wakeIntervalMillis, cancellation, cancellationGeneration, supplementalCancellation, supplementalGeneration);
    }

    @Override
    public void abortWait(long token) {
    }

    @Override
    public void arm(Runnable wake) {
        final Runnable pendingWake;
        synchronized (this) {
            if (closed) {
                return;
            }
            if (token != 0) {
                throw new IllegalStateException("task wait already armed");
            }
            this.wake = wake;
            isArming = true;
            try {
                token = coordinator.beginBuild(1 + (timers != null ? 1 : 0)
                        + (shutdownQueue != null ? 1 : 0)
                        + (cancellation != null ? 1 : 0)
                        + (supplementalCancellation != null ? 1 : 0));
                if ((cancellation != null && !coordinator.armCancellation(token, cancellation, cancellationGeneration))
                        || (supplementalCancellation != null
                        && !coordinator.armCancellation(token, supplementalCancellation, supplementalGeneration))
                        || (shutdownQueue != null && !coordinator.armEvent(token, shutdownQueue))
                        || !source.register(coordinator, token)
                        || timers != null && !coordinator.armTimer(token, timers, clock, wakeIntervalMillis)) {
                    final int reason = coordinator.preferPendingCancel(token, FiberWaitCoordinator.REASON_SHUTDOWN);
                    coordinator.teardownWait(token);
                    fireWait(token, reason);
                } else {
                    coordinator.seal(token);
                }
            } catch (Throwable th) {
                isArming = false;
                close();
                throw th;
            }
            isArming = false;
            if (!isWakePending) {
                return;
            }
            isWakePending = false;
            pendingWake = this.wake;
            this.wake = null;
        }
        pendingWake.run();
    }

    @Override
    public synchronized void close() {
        if (!closed) {
            closed = true;
            wake = null;
            isWakePending = false;
            if (token != 0) {
                coordinator.teardownWait(token);
            }
        }
    }

    @Override
    public boolean fireWait(long token, int reason) {
        final Runnable wake;
        synchronized (this) {
            if (this.token != token || closed || this.reason != FiberWaitCoordinator.REASON_NONE) {
                return true;
            }
            this.reason = reason;
            coordinator.cancelInFlightRegistrations();
            if (isArming) {
                isWakePending = true;
                return true;
            }
            wake = this.wake;
            this.wake = null;
        }
        wake.run();
        return true;
    }

    @Override
    public int getReason() {
        return reason;
    }

    public boolean isCancelled() {
        return cancellation != null && cancellation.isCancelled(cancellationGeneration)
                || supplementalCancellation != null && supplementalCancellation.isCancelled(supplementalGeneration);
    }

    /**
     * Binds this wait's shutdown queue to {@code runtime}, the runtime that schedules the waiting task,
     * or null when no runtime owns the wait.
     */
    public synchronized void bindRuntime(@Nullable FiberRuntime runtime) {
        shutdownQueue = runtime != null ? runtime.shutdownWaitQueue : null;
    }

    /**
     * Caps the periodic wake of the next wait, which {@link #of} prepared, at {@code wakeIntervalMillis}: a waiter that
     * cannot count on a signal for every event it waits for looks again that soon. A wait without a timer keeps none.
     */
    public synchronized void capWakeInterval(long wakeIntervalMillis) {
        if (timers != null) {
            this.wakeIntervalMillis = Math.max(1, Math.min(this.wakeIntervalMillis, wakeIntervalMillis));
        }
    }

    /**
     * Prepares the next wait. A wait the registration still holds ends first.
     */
    public synchronized void of(
            @Nullable TimerShards timers,
            @Nullable MillisecondClock clock,
            long wakeIntervalMillis,
            @Nullable FiberCancellationSignal cancellation,
            long cancellationGeneration,
            @Nullable FiberCancellationSignal supplementalCancellation,
            long supplementalGeneration
    ) {
        if (!closed && token != 0) {
            coordinator.teardownWait(token);
        }
        closed = false;
        isWakePending = false;
        reason = FiberWaitCoordinator.REASON_NONE;
        token = 0;
        wake = null;
        shutdownQueue = Fiber.currentShutdownWaitQueue();
        this.timers = timers;
        this.clock = clock;
        this.wakeIntervalMillis = wakeIntervalMillis;
        this.cancellation = cancellation;
        this.cancellationGeneration = cancellationGeneration;
        this.supplementalCancellation = supplementalCancellation == cancellation ? null : supplementalCancellation;
        this.supplementalGeneration = supplementalGeneration;
    }

    /**
     * Disarms the timer wheel for an in-place OS-thread wait and returns its wake interval in nanoseconds, or 0 when no
     * running timer exists. Callers enforce the returned timeout locally via {@link TaskWait#awaitInPlace(TaskWait, long)}
     * to avoid global {@link TimerShards} lock traffic on short progress waits.
     */
    public synchronized long takeLocalWakeNanos() {
        if (token != 0) {
            throw new IllegalStateException("task wait already armed");
        }
        if (timers == null || !timers.isRunning()) {
            return 0L;
        }
        timers = null;
        return TimeUnit.MILLISECONDS.toNanos(Math.max(1L, wakeIntervalMillis));
    }

    @FunctionalInterface
    public interface Source {
        boolean register(FiberWaitCoordinator coordinator, long token);
    }
}
