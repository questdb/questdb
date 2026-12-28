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

package io.questdb.cairo.wal.seq;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableToken;
import io.questdb.mp.continuation.CancellationBinding;
import io.questdb.mp.continuation.Fiber;
import io.questdb.mp.continuation.FiberCancellationSignal;
import io.questdb.mp.continuation.FiberEventWaitQueue;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.mp.continuation.TimerShards;
import io.questdb.std.Os;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;

/**
 * Cooperatively parks a mounted fiber on a timer or writer-event queue until a wake signal,
 * cancellation, or bounded wait slice elapses, with {@link Os#sleep(long)} fallback when no
 * suspendable fiber is mounted.
 */
public final class WalTxnFiberWait {

    private WalTxnFiberWait() {
    }

    /**
     * Parks the mounted fiber on {@code eventQueue} with a bounded {@code waitMs} timer backstop,
     * re-checking {@code wakeSeqSupplier.getAsLong() != observedSeq} after arming the queue so no
     * signal can be lost. Returns {@code false} when no suspendable fiber is mounted.
     */
    public static boolean parkEvent(
            CairoEngine engine, FiberEventWaitQueue eventQueue, LongSupplier wakeSeqSupplier,
            long observedSeq, long waitMs, boolean checkCancellation
    ) {
        return parkInternal(engine.getConfiguration(), engine.getTimerShards(), null, null, eventQueue,
                wakeSeqSupplier, observedSeq, waitMs, checkCancellation, "Transaction publication wait aborted, connection closing");
    }

    /**
     * Parks the mounted fiber until {@code waitMs} elapses or cancellation/shutdown fires.
     * Uses {@code engine.getTimerShards()} directly so protocols that do not bind a query
     * circuit breaker (ILP/HTTP, QWP) still park cooperatively. Returns {@code false} when no
     * suspendable fiber is mounted.
     */
    public static boolean parkTimer(CairoEngine engine, long waitMs) {
        return parkInternal(engine.getConfiguration(), engine.getTimerShards(), null, null, null,
                null, 0L, waitMs, true, "Transaction publication wait aborted, connection closing");
    }

    /**
     * Parks the mounted fiber on {@code eventQueue} with a bounded {@code waitMs} timer backstop,
     * re-checking {@code engine.isWriterBusy(tableToken)} and {@code engine.isReadOnlyMode()} after
     * arming the queue so no writer-release signal can be lost. Returns {@code false} when no
     * suspendable fiber is mounted.
     */
    public static boolean parkWriterEvent(
            CairoEngine engine, TableToken tableToken, FiberEventWaitQueue eventQueue, long waitMs
    ) {
        return parkInternal(engine.getConfiguration(), engine.getTimerShards(), engine, tableToken, eventQueue,
                null, 0L, waitMs, true, "Transaction publication wait aborted, connection closing");
    }

    /**
     * Cooperatively parks a mounted fiber for {@code waitMs}, falling back to {@link Os#sleep(long)}
     * when running off-fiber or when suspension is blocked.
     */
    public static void sleepOrPark(CairoEngine engine, long waitMs) {
        if (!parkTimer(engine, waitMs)) {
            Os.sleep(waitMs);
        }
    }

    private static boolean parkInternal(
            CairoConfiguration configuration,
            @Nullable TimerShards timerShards,
            @Nullable CairoEngine engine,
            @Nullable TableToken tableToken,
            @Nullable FiberEventWaitQueue eventQueue,
            @Nullable LongSupplier wakeSeqSupplier,
            long observedSeq,
            long waitMs,
            boolean checkCancellation,
            String abortMessage
    ) {
        if (!SuspensionScope.isFiberMode() || !Fiber.isMounted()) {
            return false;
        }
        final Fiber fiber = Fiber.current();
        if (fiber == null || timerShards == null) {
            return false;
        }
        final CancellationBinding.Source cancellationSource = checkCancellation ? SuspensionScope.getCancellationSource() : null;
        FiberCancellationSignal cancellationSignal = checkCancellation ? SuspensionScope.getCancellationSignal() : null;
        long cancellationSignalGeneration = checkCancellation ? SuspensionScope.getCancellationSignalGeneration() : 0L;
        FiberCancellationSignal supplementalCancellationSignal = checkCancellation ? SuspensionScope.getSupplementalCancellationSignal() : null;
        final long supplementalCancellationSignalGeneration = checkCancellation ? SuspensionScope.getSupplementalCancellationSignalGeneration() : 0L;
        if (checkCancellation) {
            if (cancellationSignal == null && cancellationSource != null) {
                final CancellationBinding binding = SuspensionScope.getCancellationBindingScratch();
                cancellationSource.copyCancelledFlagTo(binding);
                final AtomicBoolean cancelledFlag = binding.getFlag();
                if (cancelledFlag instanceof FiberCancellationSignal signal) {
                    cancellationSignal = signal;
                    cancellationSignalGeneration = binding.getGeneration(signal);
                }
            }
            if (supplementalCancellationSignal == cancellationSignal) {
                supplementalCancellationSignal = null;
            }
            throwIfCancelled(
                    cancellationSource,
                    cancellationSignal,
                    cancellationSignalGeneration,
                    supplementalCancellationSignal,
                    supplementalCancellationSignalGeneration
            );
        }
        final long wakeIntervalMillis = Math.max(1, configuration.getQueryContinuationWakeIntervalMillis());
        final long chunk = Math.max(1, Math.min(waitMs, wakeIntervalMillis));
        final int sourceCount = 1
                + (eventQueue != null ? 1 : 0)
                + (cancellationSignal != null ? 1 : 0)
                + (supplementalCancellationSignal != null ? 1 : 0);
        final FiberWaitCoordinator coordinator = fiber.getWaitCoordinator();
        final long waitToken = fiber.tryBeginWaitBuild(sourceCount);
        if (waitToken == Fiber.TOKEN_REFUSED) {
            throw CairoException.nonCritical().put(abortMessage);
        }
        try {
            if (cancellationSignal != null
                    && !coordinator.armCancellation(waitToken, cancellationSignal, cancellationSignalGeneration)) {
                throw CairoException.nonCritical().put(abortMessage);
            }
            if (supplementalCancellationSignal != null
                    && !coordinator.armCancellation(waitToken, supplementalCancellationSignal, supplementalCancellationSignalGeneration)) {
                throw CairoException.nonCritical().put(abortMessage);
            }
            if (eventQueue != null && !coordinator.armEvent(waitToken, eventQueue)) {
                throw CairoException.nonCritical().put(abortMessage);
            }
            if (!coordinator.armTimer(waitToken, timerShards, configuration.getMillisecondClock(), chunk)) {
                throw CairoException.nonCritical().put(abortMessage);
            }
            if (eventQueue != null && ((wakeSeqSupplier != null && wakeSeqSupplier.getAsLong() != observedSeq)
                    || (engine != null && tableToken != null && (!engine.isWriterBusy(tableToken) || engine.isReadOnlyMode())))) {
                if (coordinator.preferPendingCancel(waitToken, FiberWaitCoordinator.REASON_NONE) == FiberWaitCoordinator.REASON_CANCEL) {
                    throwCancelled(cancellationSource);
                }
                return true;
            }
            final int reason = fiber.suspendWait(waitToken, FiberWaitCoordinator.REASON_NONE);
            if (reason == FiberWaitCoordinator.REASON_NONE) {
                return false;
            }
            if (reason == FiberWaitCoordinator.REASON_SHUTDOWN) {
                throw CairoException.nonCritical().put(abortMessage);
            }
            if (reason == FiberWaitCoordinator.REASON_CANCEL) {
                throwCancelled(cancellationSource);
            }
        } finally {
            coordinator.teardownWait(waitToken);
        }
        return true;
    }

    private static void throwCancelled(@Nullable CancellationBinding.Source cancellationSource) {
        if (cancellationSource != null) {
            cancellationSource.statefulThrowExceptionIfTrippedNoThrottle();
        }
        throw CairoException.queryCancelled();
    }

    private static void throwIfCancelled(
            @Nullable CancellationBinding.Source cancellationSource,
            @Nullable FiberCancellationSignal cancellationSignal,
            long cancellationSignalGeneration,
            @Nullable FiberCancellationSignal supplementalCancellationSignal,
            long supplementalCancellationSignalGeneration
    ) {
        if (cancellationSource != null) {
            cancellationSource.statefulThrowExceptionIfTrippedNoThrottle();
        }
        if ((cancellationSignal != null && cancellationSignal.isCancelled(cancellationSignalGeneration))
                || (supplementalCancellationSignal != null
                && supplementalCancellationSignal.isCancelled(supplementalCancellationSignalGeneration))) {
            throw CairoException.queryCancelled();
        }
    }
}
