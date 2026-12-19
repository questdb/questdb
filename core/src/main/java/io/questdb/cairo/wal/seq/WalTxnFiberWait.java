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
import io.questdb.cairo.EntryUnavailableException;
import io.questdb.cairo.TableToken;
import io.questdb.mp.continuation.CancellationBinding;
import io.questdb.mp.continuation.Fiber;
import io.questdb.mp.continuation.FiberCancellationSignal;
import io.questdb.mp.continuation.FiberEventWaitQueue;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.FiberWalWaitRegistration;
import io.questdb.mp.continuation.SourceRegistrationResult;
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.mp.continuation.TimerShards;
import io.questdb.std.Os;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Cooperatively parks a mounted fiber on a table's {@link SeqTxnTracker} until a target writer
 * transaction is applied, a terminal table state or cancellation fires, or a bounded wait slice
 * elapses, with {@link Os#sleep(long)} fallback when no suspendable fiber is mounted.
 */
public final class WalTxnFiberWait {

    private WalTxnFiberWait() {
    }

    /**
     * Waits for any pending Delta table switch before admitting a sequenced writer, or throws
     * {@link EntryUnavailableException} immediately when {@code waitOnDeltaSwitch} is {@code false}.
     */
    public static TableToken awaitDeltaWriterAdmission(CairoEngine engine, TableToken token, boolean waitOnDeltaSwitch) {
        final TableSequencerAPI sequencerAPI = engine.getTableSequencerAPI();
        long switchTxn = sequencerAPI.getPendingDeltaTableSwitch(token);
        if (switchTxn <= 0) {
            return token;
        }
        if (!waitOnDeltaSwitch || SuspensionScope.hasAnyRoleSwitchLock()) {
            final SeqTxnTracker tracker = sequencerAPI.getTxnTracker(token);
            if (tracker.isDropped()) {
                throw CairoException.tableDoesNotExist(token.getTableName());
            }
            if (tracker.isSuspended()) {
                throw CairoException.tableModeTransition().put("Delta table switch is suspended [table=").put(token)
                        .put(", error=").put(tracker.getErrorMessage()).put(']');
            }
            if (!waitOnDeltaSwitch) {
                throw EntryUnavailableException.instance("Delta table switch in progress");
            }
            // Never wait for a pending switch while holding a role-switch read lock (e.g. prepared TRUNCATE
            // in PGPipelineEntry.executeFenced): waiting under the fence blocks demotion and stalls workers.
            throw CairoException.tableModeTransition().put("Delta table switch is pending [table=").put(token).put(']');
        }
        final long deadline = System.nanoTime() + engine.getConfiguration().getWriterAsyncCommandMaxTimeout() * 1_000_000L;
        while ((switchTxn = sequencerAPI.getPendingDeltaTableSwitch(token)) > 0) {
            awaitDeltaSwitchStep(engine, token, switchTxn, deadline);
        }
        return engine.verifyTableToken(token);
    }

    /**
     * Parks the mounted fiber until {@code tracker} reaches {@code targetWriterTxn} (when positive
     * and not yet reached), the table suspends or drops, cancellation fires, or {@code waitMs}
     * elapses. Returns {@code false} when no suspendable fiber is mounted.
     */
    public static boolean park(CairoEngine engine, SeqTxnTracker tracker, long targetWriterTxn, long waitMs) {
        return park(engine.getConfiguration(), engine.getTimerShards(), tracker, targetWriterTxn, waitMs);
    }

    public static boolean park(
            CairoConfiguration configuration,
            @Nullable TimerShards timerShards,
            SeqTxnTracker tracker,
            long targetWriterTxn,
            long waitMs
    ) {
        return parkInternal(
                configuration,
                timerShards,
                tracker,
                targetWriterTxn,
                null,
                null,
                null,
                waitMs,
                "WAL transaction wait aborted, connection closing"
        );
    }

    /**
     * Parks the mounted fiber until {@code waitMs} elapses or cancellation/shutdown fires.
     * Uses {@code engine.getTimerShards()} directly so protocols that do not bind a query
     * circuit breaker (ILP/HTTP, QWP) still park cooperatively. Returns {@code false} when no
     * suspendable fiber is mounted.
     */
    public static boolean parkTimer(CairoEngine engine, long waitMs) {
        return parkInternal(
                engine.getConfiguration(),
                engine.getTimerShards(),
                null,
                0,
                null,
                null,
                null,
                waitMs,
                "Delta publication wait aborted, connection closing"
        );
    }

    /**
     * Parks the mounted fiber on {@code eventQueue} with a bounded {@code waitMs} timer backstop,
     * re-checking {@code engine.isWriterBusy(tableToken)} and {@code engine.isReadOnlyMode()} after
     * arming the queue so no writer-release signal can be lost. Returns {@code false} when no
     * suspendable fiber is mounted.
     */
    public static boolean parkWriterEvent(
            CairoEngine engine,
            TableToken tableToken,
            FiberEventWaitQueue eventQueue,
            long waitMs
    ) {
        return parkInternal(
                engine.getConfiguration(),
                engine.getTimerShards(),
                null,
                0,
                engine,
                tableToken,
                eventQueue,
                waitMs,
                "Delta publication wait aborted, connection closing"
        );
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
            @Nullable SeqTxnTracker tracker,
            long targetWriterTxn,
            @Nullable CairoEngine engine,
            @Nullable TableToken tableToken,
            @Nullable FiberEventWaitQueue eventQueue,
            long waitMs,
            String abortMessage
    ) {
        if (!SuspensionScope.isFiberMode() || !Fiber.isMounted()) {
            return false;
        }
        final Fiber fiber = Fiber.current();
        if (fiber == null || timerShards == null) {
            return false;
        }
        final CancellationBinding.Source cancellationSource = SuspensionScope.getCancellationSource();
        FiberCancellationSignal cancellationSignal = SuspensionScope.getCancellationSignal();
        long cancellationSignalGeneration = SuspensionScope.getCancellationSignalGeneration();
        FiberCancellationSignal supplementalCancellationSignal = SuspensionScope.getSupplementalCancellationSignal();
        final long supplementalCancellationSignalGeneration = SuspensionScope.getSupplementalCancellationSignalGeneration();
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
        final long wakeIntervalMillis = Math.max(1, configuration.getQueryContinuationWakeIntervalMillis());
        final boolean watchWal = tracker != null && targetWriterTxn > 0 && tracker.getWriterTxn() < targetWriterTxn;
        final long maxChunk = (tracker != null && !watchWal) ? Math.min(wakeIntervalMillis, 10L) : wakeIntervalMillis;
        final long chunk = Math.max(1, Math.min(waitMs, maxChunk));
        final int sourceCount = 1
                + (watchWal ? 1 : 0)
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
            if (watchWal) {
                final FiberWalWaitRegistration walRegistration = coordinator.acquireWal(waitToken, targetWriterTxn);
                if (tracker.registerWaiter(walRegistration) != SourceRegistrationResult.ACCEPTED) {
                    throw CairoException.nonCritical().put(abortMessage);
                }
            }
            if (eventQueue != null && !coordinator.armEvent(waitToken, eventQueue)) {
                throw CairoException.nonCritical().put(abortMessage);
            }
            if (!coordinator.armTimer(waitToken, timerShards, configuration.getMillisecondClock(), chunk)) {
                throw CairoException.nonCritical().put(abortMessage);
            }
            if (eventQueue != null && engine != null && tableToken != null
                    && (!engine.isWriterBusy(tableToken) || engine.isReadOnlyMode())) {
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

    private static void awaitDeltaSwitchStep(CairoEngine engine, TableToken token, long switchTxn, long deadline) {
        // Every waiter refuses a demotion so rows it holds cannot land after a re-promotion.
        if (engine.isReadOnlyMode()) {
            throw CairoException.readOnlyAccess();
        }
        final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTracker(token);
        if (tracker.isDropped()) {
            throw CairoException.tableDoesNotExist(token.getTableName());
        }
        if (tracker.isSuspended()) {
            throw CairoException.tableModeTransition().put("Delta table switch is suspended [table=").put(token)
                    .put(", error=").put(tracker.getErrorMessage()).put(']');
        }
        final long remainingNanos = deadline - System.nanoTime();
        if (remainingNanos <= 0) {
            throw CairoException.tableModeTransition().put("timed out waiting for Delta table switch [table=").put(token).put(']');
        }
        final long remainingMs = Math.max(1L, (remainingNanos + 999_999L) / 1_000_000L);
        if (!park(engine, tracker, switchTxn, remainingMs)) {
            Os.sleep(1);
        }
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
