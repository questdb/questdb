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
import io.questdb.griffin.QueryPendingException;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * Work that a consumer does beside other work, on its own thread. While other work is left, or the consumer itself can
 * return with saved state, the work runs with this as its task wait sink, so its wait arms a wake of the consumer
 * instead of suspending it, and the consumer goes on with the rest. The last work left runs as it would alone.
 */
abstract class SideWork implements HeldWork.Held, TaskWait.Sink {
    private final Runnable wake = this::wake;
    private @Nullable TaskWait armed;
    private boolean hasOtherWork;
    private boolean isHeld;
    // whether the consumer of the work runs a driver, see isInDriver()
    private boolean isInDriver;
    // whether this work has no sibling work and only detached because its consumer waits in place on the owner thread
    private boolean isInPlace;
    private boolean isWaiting;
    private volatile boolean isWoken;
    private @Nullable TaskWait pending;

    /**
     * Whether the caller runs work whose consumer has other work: a consumer that helps its drivers then returns with
     * saved state after each step it helps.
     */
    static boolean isBesideOther() {
        final TaskWait.Sink sink = TaskWait.current();
        return sink instanceof SideWork work && work.hasOtherWork
                || sink instanceof SharedRows.ProducerSink producer && producer.hasOtherWork();
    }

    /**
     * Whether the caller runs a driver, or work beside other for one: the claim of a driver, for which the others of its
     * segment wait, may reach to here. A wait of the caller then returns to the task of the driver with saved state.
     */
    static boolean isInDriver() {
        final TaskWait.Sink sink = TaskWait.current();
        return sink instanceof QueryTaskGroup.Task
                || sink instanceof SideWork work && work.isInDriver
                || sink instanceof SharedRows.ProducerSink producer && producer.isInDriver();
    }

    @Override
    public final void accept(TaskWait wait) {
        assert pending == null;
        pending = wait;
    }

    @Override
    public final @Nullable Throwable letGo(@Nullable Throwable failure) {
        return closeWait(failure);
    }

    /**
     * Closes and clears any armed or pending task wait, folding cleanup failures into {@code failure}.
     */
    final @Nullable Throwable closeWait(@Nullable Throwable failure) {
        if (isHeld) {
            isHeld = false;
            HeldWork.unhold(this);
        }
        isWaiting = isWoken = false;
        final TaskWait armedWait = armed;
        armed = null;
        final TaskWait pendingWait = pending;
        pending = null;
        failure = Misc.freeBestEffort(failure, armedWait);
        if (pendingWait != armedWait) {
            failure = Misc.freeBestEffort(failure, pendingWait);
        }
        return failure;
    }

    /**
     * Whether this work has no sibling work and runs synchronously under an owner thread's in-place wait sink.
     */
    final boolean isInPlace() {
        return isInPlace;
    }

    /**
     * Whether the work waits, and its wake has not signalled the consumer yet.
     */
    final boolean isWaiting() {
        return isWaiting && !isWoken;
    }

    /**
     * Starts the work, or goes on with it once its wait fired, and returns whether it is complete. It waits otherwise.
     */
    final boolean proceed(boolean hasOtherWork) {
        CairoException.rethrowCleanupFailure(closeWait(null));
        this.hasOtherWork = hasOtherWork;
        final TaskWait.Sink outer = TaskWait.current();
        final boolean isDetached = hasOtherWork || outer != null;
        isInDriver = isInDriver();
        isInPlace = !hasOtherWork && DriverSegment.isInPlaceSink(outer);
        if (isDetached) {
            TaskWait.enter(this);
        }
        try {
            run();
            return true;
        } catch (QueryPendingException e) {
            // a wait always reaches the sink the work ran with, which only a detached one has
            final TaskWait registered = pending;
            assert isDetached && registered != null;
            pending = null;
            armed = registered;
            isWaiting = true;
            try {
                registered.arm(wake);
            } catch (Throwable th) {
                closeWait(th);
                throw th;
            }
            isHeld = HeldWork.hold(this);
            return false;
        } catch (Throwable th) {
            closeWait(th);
            throw th;
        } finally {
            if (isDetached) {
                TaskWait.enter(outer);
            }
        }
    }

    /**
     * Forgets the work of the last execution.
     */
    final void reset() {
        CairoException.rethrowCleanupFailure(closeWait(null));
    }

    /**
     * Does the work, from where a wait left it. It may return with saved state after registering a task wait.
     */
    abstract void run();

    /**
     * Tells the consumer, from any thread, that the work can go on.
     */
    abstract void signal();

    private void wake() {
        isWoken = true;
        signal();
    }
}
