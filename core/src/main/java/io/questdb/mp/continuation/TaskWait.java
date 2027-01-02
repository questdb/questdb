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

import io.questdb.std.FiberLocal;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;

/**
 * A wait that its registrant hands to the task-wait sink in scope, {@link #current()}, which arms it and runs the
 * registrant again once it fires; the registrant meanwhile returns with saved state. Without a sink the registrant waits
 * for it in place, {@link #awaitInPlace}.
 */
public abstract class TaskWait implements QuietCloseable {
    /**
     * Arms {@code wait} and returns once it fired, keeping the caller's stack meanwhile: a mounted fiber outside a
     * blocking scope suspends, and any other caller parks its thread, as does a fiber that cannot suspend. The caller
     * closes the wait. Returns the reason the wait fired with, or {@link FiberWaitCoordinator#REASON_SHUTDOWN} when the
     * fiber runtime takes no more waits.
     */
    public static int awaitInPlace(TaskWait wait) {
        return InPlace.LOCAL.get().await(wait, 0L);
    }

    /**
     * As {@link #awaitInPlace(TaskWait)}, enforcing {@code timeoutNanos} locally via {@link LockSupport#parkNanos} when
     * parking a non-fiber OS thread (returning {@link FiberWaitCoordinator#REASON_TIMER} on expiry).
     */
    public static int awaitInPlace(TaskWait wait, long timeoutNanos) {
        return InPlace.LOCAL.get().await(wait, timeoutNanos);
    }

    public static @Nullable Sink current() {
        return Scope.LOCAL.get().sink;
    }

    public static @Nullable Sink currentTaskSink() {
        final Fiber fiber = Fiber.current();
        return fiber != null && Fiber.isMounted() && fiber.getAssignedTask() instanceof Sink sink ? sink : null;
    }

    public static @Nullable Sink enter(@Nullable Sink sink) {
        return scope().enter(sink);
    }

    /**
     * The scope of the running fiber or thread, for a caller that enters sinks one after another: it finds the scope
     * once.
     */
    public static Scope scope() {
        return Scope.LOCAL.get();
    }

    public abstract void arm(Runnable wake);

    public abstract int getReason();

    public interface Sink extends Consumer<TaskWait> {
    }

    /**
     * The in-place waits of one fiber or thread, one at a time: the wake of an armed wait fires the event a suspended
     * fiber waits on and unparks a parked thread. A wake that arrives late, from a wait that ended, only makes the next
     * wait check its own wait again.
     */
    private static final class InPlace {
        private static final FiberLocal<InPlace> LOCAL = new FiberLocal<>(InPlace::new);
        private final FiberEventWaitQueue fired = new FiberEventWaitQueue(FiberWaitCoordinator.REASON_PROGRESS);
        private final Runnable wake = this::wake;
        private volatile @Nullable Thread parked;

        private int await(TaskWait wait, long timeoutNanos) {
            wait.arm(wake);
            Fiber fiber = Fiber.isMounted() && SuspensionScope.isFiberMode() ? Fiber.current() : null;
            boolean hasDeadline = false;
            long deadline = 0L;
            int reason;
            while ((reason = wait.getReason()) == FiberWaitCoordinator.REASON_NONE) {
                if (fiber != null) {
                    final long token = fiber.tryBeginWaitBuild(1);
                    if (token == Fiber.TOKEN_REFUSED) {
                        return FiberWaitCoordinator.REASON_SHUTDOWN;
                    }
                    final FiberWaitCoordinator coordinator = fiber.getWaitCoordinator();
                    try {
                        if (!coordinator.armEvent(token, fired)) {
                            return FiberWaitCoordinator.REASON_SHUTDOWN;
                        }
                        // a wait that fired before the event was armed did not fire it
                        if (wait.getReason() == FiberWaitCoordinator.REASON_NONE
                                && fiber.suspendWait(token, FiberWaitCoordinator.REASON_NONE) == FiberWaitCoordinator.REASON_NONE) {
                            // the continuation is pinned, so the thread parks instead
                            fiber = null;
                        }
                    } finally {
                        coordinator.teardownWait(token);
                    }
                } else {
                    if (timeoutNanos > 0 && !hasDeadline) {
                        deadline = System.nanoTime() + timeoutNanos;
                        hasDeadline = true;
                    }
                    parked = Thread.currentThread();
                    try {
                        if (wait.getReason() == FiberWaitCoordinator.REASON_NONE) {
                            if (hasDeadline) {
                                final long remaining = deadline - System.nanoTime();
                                if (remaining <= 0) {
                                    final int current = wait.getReason();
                                    return current != FiberWaitCoordinator.REASON_NONE ? current : FiberWaitCoordinator.REASON_TIMER;
                                }
                                LockSupport.parkNanos(this, remaining);
                            } else {
                                LockSupport.park(this);
                            }
                        }
                    } finally {
                        parked = null;
                    }
                }
            }
            return reason;
        }

        private void wake() {
            fired.fire();
            final Thread thread = parked;
            if (thread != null) {
                LockSupport.unpark(thread);
            }
        }
    }

    /**
     * Holds the sink in scope of one fiber or thread.
     */
    public static final class Scope {
        private static final FiberLocal<Scope> LOCAL = new FiberLocal<>(Scope::new);
        private @Nullable Sink sink;

        private Scope() {
        }

        public @Nullable Sink enter(@Nullable Sink sink) {
            final Sink previous = this.sink;
            this.sink = sink;
            return previous;
        }
    }
}
