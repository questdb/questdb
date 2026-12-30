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

package io.questdb.cutlass;

import io.questdb.MessageBus;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.sql.async.QueryParallelFiberDispatcher;
import io.questdb.mp.continuation.Fiber;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.FiberRuntimeState;
import io.questdb.mp.continuation.FiberTask;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.mp.continuation.TaskWaitRegistration;
import io.questdb.network.IOContext;
import io.questdb.network.IODispatcher;
import io.questdb.network.IOOperation;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

public abstract class SqlConnectionFiberTask<C extends IOContext<C>> extends FiberTask implements TaskWait.Sink {
    protected final C context;
    protected final IODispatcher<C> dispatcher;
    protected volatile boolean isRearmed;
    private FiberRuntime admissionRuntime;
    private TaskWaitRegistration admissionWait;
    private IOContext.ReadWakeup admissionWakeup;
    private FiberRuntime.HandoffGrant handoffGrant;
    private Fiber handoffReservation;
    private FiberRuntime handoffTarget;
    private FiberRuntime homeRuntime;
    private volatile TaskWait pendingWait;
    private FiberRuntime queryHostRuntime;
    private FiberRuntime waitRuntime;

    protected SqlConnectionFiberTask(C context, IODispatcher<C> dispatcher) {
        this.context = context;
        this.dispatcher = dispatcher;
    }

    @Override
    public final synchronized void accept(TaskWait wait) {
        assert pendingWait == null;
        waitRuntime = Fiber.currentRuntime();
        pendingWait = wait;
    }

    public final void cancelDeferredQuery() {
        closeAdmissionWait();
        handoffGrant = Misc.free(handoffGrant);
    }

    public final void clearTaskWait() {
        final TaskWait wait;
        synchronized (this) {
            wait = pendingWait;
            pendingWait = null;
            cancelDeferredQuery();
            if (handoffReservation != null) {
                handoffTarget.releaseReservedFiber(handoffReservation, handoffReservation.getReservationEpoch());
                handoffReservation = null;
            }
            handoffTarget = null;
            homeRuntime = null;
            queryHostRuntime = null;
            waitRuntime = null;
        }
        if (wait != null) {
            wait.close();
        }
    }

    public final boolean hasTaskWait() {
        return pendingWait != null;
    }

    public final boolean isQueryAdmissionPending() {
        return admissionWait != null || handoffGrant != null && handoffTarget == null;
    }

    protected final boolean armTaskWait() {
        final TaskWait wait = pendingWait;
        if (wait == null) {
            return false;
        }
        final FiberRuntime runtime = waitRuntime;
        wait.arm(() -> {
            if (runtime == null || !runtime.submitControl(() -> resumeTaskWait(wait))) {
                resumeTaskWait(wait);
            }
        });
        return true;
    }

    protected final void checkQueryHostAvailable(CairoEngine engine) {
        final MessageBus bus = engine.getMessageBus();
        final QueryParallelFiberDispatcher queryHost = bus.getQueryParallelFiberDispatcher();
        final FiberRuntime target = queryHost == null ? null : queryHost.getRuntime();
        if (admissionRuntime != null && admissionRuntime != target) {
            cancelDeferredQuery();
        }
        if (target == null ? bus.isQueryHostRequired() : target.state() != FiberRuntimeState.OPEN) {
            cancelDeferredQuery();
            throw new QueryHostUnavailableException();
        }
    }

    protected final boolean isOnQueryHost(CairoEngine engine) {
        final QueryParallelFiberDispatcher queryHost = engine.getMessageBus().getQueryParallelFiberDispatcher();
        final FiberRuntime target = queryHost == null ? null : queryHost.getRuntime();
        final FiberRuntime current = Fiber.currentRuntime();
        return target == null || current == null || current == target;
    }

    protected final boolean deferQuery(CairoEngine engine) {
        return deferQuery(engine, false);
    }

    protected final boolean deferQuery(CairoEngine engine, boolean readWhileWaiting) {
        final MessageBus bus = engine.getMessageBus();
        final QueryParallelFiberDispatcher queryHost = bus.getQueryParallelFiberDispatcher();
        final FiberRuntime target = queryHost == null ? null : queryHost.getRuntime();
        if (admissionRuntime != null && admissionRuntime != target) {
            cancelDeferredQuery();
        }
        if (target == null ? bus.isQueryHostRequired() : target.state() != FiberRuntimeState.OPEN) {
            cancelDeferredQuery();
            throw new QueryHostUnavailableException();
        }
        final FiberRuntime current = Fiber.currentRuntime();
        if (target == null || current == null || current == target) {
            return false;
        }
        assert getScheduleState() == STATE_OWNED;
        if (readWhileWaiting && target.state() == FiberRuntimeState.OPEN) {
            if (target.hasDispatchController()) {
                if (handoffGrant == null) {
                    if (admissionWait != null && admissionWait.getReason() == FiberWaitCoordinator.REASON_NONE) {
                        return true;
                    }
                    closeAdmissionWait();
                    admissionWakeup = context.beginReadWakeup();
                    admissionRuntime = target;
                    handoffGrant = target.requestHandoffGrant(this, admissionWakeup::signal);
                }
                if (handoffGrant != null && !handoffGrant.isReady()) {
                    return true;
                }
            }
            handoffReservation = target.tryReserveHandoff();
            if (handoffReservation == null) {
                if (admissionWait == null || admissionWait.getReason() != FiberWaitCoordinator.REASON_NONE) {
                    cancelDeferredQuery();
                    admissionWakeup = context.beginReadWakeup();
                    admissionRuntime = target;
                    admissionWait = target.awaitOrdinaryCapacity();
                    admissionWait.arm(admissionWakeup::signal);
                }
                return true;
            }
        } else {
            cancelDeferredQuery();
        }
        homeRuntime = current;
        queryHostRuntime = target;
        handoffTarget = target;
        closeAdmissionWait();
        return true;
    }

    protected final boolean returnToHomeRuntime() {
        final FiberRuntime current = Fiber.currentRuntime();
        if (current == null || current != queryHostRuntime) {
            return false;
        }
        final FiberRuntime target = homeRuntime;
        if (target == null || target == current || target.state() != FiberRuntimeState.OPEN) {
            return false;
        }
        assert getScheduleState() == STATE_OWNED;
        assert handoffReservation == null;
        cancelDeferredQuery();
        handoffTarget = target;
        return true;
    }

    @Override
    protected final @Nullable FiberRuntime.HandoffGrant takeHandoffGrant() {
        final FiberRuntime.HandoffGrant grant = handoffGrant;
        handoffGrant = null;
        return grant;
    }

    @Override
    protected final @Nullable Fiber takeHandoffReservation() {
        final Fiber reserved = handoffReservation;
        handoffReservation = null;
        handoffTarget = null;
        return reserved;
    }

    @Override
    protected final @Nullable FiberRuntime takeHandoffTarget() {
        return handoffTarget;
    }

    private void closeAdmissionWait() {
        if (admissionWakeup != null) {
            admissionWakeup.close();
            admissionWakeup = null;
        }
        if (admissionWait != null) {
            admissionWait.close();
            if (admissionWait.getReason() == FiberWaitCoordinator.REASON_CAPACITY) {
                admissionRuntime.signalAvailableCapacity();
            }
            admissionWait = null;
        }
        admissionRuntime = null;
    }

    private synchronized void resumeTaskWait(TaskWait wait) {
        if (pendingWait == wait) {
            pendingWait = null;
            waitRuntime = null;
            isRearmed = true;
            if (wait.getReason() == FiberWaitCoordinator.REASON_SHUTDOWN) {
                dispatcher.disconnect(context, IODispatcher.DISCONNECT_REASON_SERVER_SHUTDOWN);
            } else {
                dispatcher.registerChannel(context, IOOperation.WRITE);
            }
        }
    }
}
