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

import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.mp.SOCountDownLatch;
import io.questdb.mp.Worker;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

public final class FiberRuntime {
    public static final int NO_WORKER = -1;
    private static final long CONTROL_SLOT = 1L << Integer.SIZE;
    private static final long ADMISSION_OPEN = Long.MIN_VALUE;
    private static final long ADMISSION_PERMIT_MASK = Long.MAX_VALUE;
    private static final long DRAIN_TIME_BUDGET_NANOS = 2_000_000L;
    private static final FiberDispatchTicket FAILED_DISPATCH_TICKET = new FiberDispatchTicket() {
        @Override
        public void onMount(FiberDispatchRequest request) {
            final Throwable failure = request.getDispatchFailure();
            if (failure instanceof RuntimeException runtimeException) {
                throw runtimeException;
            }
            if (failure instanceof Error error) {
                throw error;
            }
            throw new IllegalStateException("Fiber dispatch controller failed", failure);
        }

        @Override
        public void onUnmount(FiberDispatchRequest request, boolean wasMounted) {
        }
    };
    // Bound global-injection starvation under continuous local work without probing the shared
    // MPMC queue on every selection. The countdown measures successful selections, not time; 61
    // also leaves room for a global probe within the default mount budget of 64.
    private static final int GLOBAL_PROBE_INTERVAL = 61;
    // the time that a Worker runs Fibers of other queues before it looks at the global queue again, whatever their
    // number: a few of them that compute for a whole slice each would hold a new request up for as many slices
    private static final long GLOBAL_PROBE_RUN_NANOS = 1_000_000L;
    private static final Log LOG = LogFactory.getLog(FiberRuntime.class);
    private static final long OWNED_DRAIN_TIME_BUDGET_NANOS = 10_000_000L;
    private static final int PROCESS_OWNED = 2;
    private static final int PROCESS_RELEASED = 1;
    private static final int PROCESS_TERMINATED = 0;
    private final AtomicLong admission = new AtomicLong(ADMISSION_OPEN);
    private final @Nullable Runnable beforeFiberAcquireForTesting;
    private final BindingRole bindingRole;
    private final LongAdder budgetExhaustionCount = new LongAdder();
    final FiberEventWaitQueue shutdownWaitQueue = new FiberEventWaitQueue(FiberWaitCoordinator.REASON_SHUTDOWN);
    private final FiberEventWaitQueue capacityWaitQueue;
    private final SOCountDownLatch closedLatch = new SOCountDownLatch(1);
    private final ObjList<FiberRuntimeConfigurationListener> configurationListeners = new ObjList<>();
    private final AtomicInteger detachedStealCursor = new AtomicInteger();
    private final @Nullable FiberDispatchSession dispatchSession;
    private final FiberPool fiberPool;
    private final AtomicInteger finalizerCount = new AtomicInteger();
    private final LongAdder globalPublicationCount = new LongAdder();
    private final LongAdder globalSelectionCount = new LongAdder();
    private final LongAdder inlineSuspendViolationCount = new LongAdder();
    private final AtomicBoolean isInlineSuspendViolationLogged = new AtomicBoolean();
    private final AtomicBoolean isQuiesceListenerPassActive = new AtomicBoolean();
    private final ObjList<LongAdder> launchCounts = new ObjList<>(LaunchResult.COUNT);
    private final LongAdder localFallbackPublicationCount = new LongAdder();
    private final LongAdder localPublicationCount = new LongAdder();
    private final LongAdder localSelectionCount = new LongAdder();
    private final LongAdder mountCount = new LongAdder();
    private final LongAdder mountedCount = new LongAdder();
    private final FiberEventWaitQueue ordinaryCapacityWaitQueue = new FiberEventWaitQueue(FiberWaitCoordinator.REASON_CAPACITY);
    private final AtomicInteger orphanedCount = new AtomicInteger();
    private final LongAdder orphanedEntryRecoveryCount = new LongAdder();
    private final LongAdder orphanedShardTransitionCount = new LongAdder();
    private final long[] orphanedWords;
    private final FiberTaskQueue waitingTasks = new FiberTaskQueue();
    private final AtomicInteger capacitySignals = new AtomicInteger();
    private final FiberTaskQueue waitingControlTasks = new FiberTaskQueue();
    private final AtomicLong taskSlots = new AtomicLong();
    private final LongAdder ownedDrainTimeoutCount = new LongAdder();
    private final ObjList<OwnerContext> ownerContexts;
    private final int ownerWorkerCount;
    private final ObjList<FiberRuntimeQuiesceListener> quiesceListeners = new ObjList<>();
    private final FiberRunQueue runQueue;
    private final LongAdder saturationCount = new LongAdder();
    private final ObjList<Shard> shards;
    private final LongAdder stolenSelectionCount = new LongAdder();
    private final LongAdder wakeClaimCount = new LongAdder();
    private final FiberWakeSink wakeSink;
    private volatile @Nullable Runnable afterProcessForTesting;
    private volatile @Nullable Runnable afterReservationReleaseForTesting;
    private volatile @Nullable Runnable beforeGrantedDispatchPublicationForTesting;
    private volatile Configuration configuration;
    private volatile boolean isPoolQuiesced;
    private volatile FiberRuntimeState state = FiberRuntimeState.OPEN;

    public FiberRuntime(int retainedFiberCount) {
        this(
                retainedFiberCount,
                retainedFiberCount,
                64,
                null,
                null,
                BindingRole.STANDALONE_TEST,
                0,
                null,
                FiberWakeSink.NO_OP
        );
    }

    public FiberRuntime(int retainedFiberCount, int maxLiveFiberCount) {
        this(
                retainedFiberCount,
                maxLiveFiberCount,
                64,
                null,
                null,
                BindingRole.STANDALONE_TEST,
                0,
                null,
                FiberWakeSink.NO_OP
        );
    }

    public FiberRuntime(int retainedFiberCount, int maxLiveFiberCount, int mountBudget) {
        this(
                retainedFiberCount,
                maxLiveFiberCount,
                mountBudget,
                null,
                null,
                BindingRole.STANDALONE_TEST,
                0,
                null,
                FiberWakeSink.NO_OP
        );
    }

    public FiberRuntime(
            int retainedFiberCount,
            int maxLiveFiberCount,
            int mountBudget,
            int ownerWorkerCount,
            FiberWakeSink wakeSink
    ) {
        this(
                retainedFiberCount,
                maxLiveFiberCount,
                mountBudget,
                null,
                null,
                BindingRole.POOL_BOUND,
                ownerWorkerCount,
                null,
                wakeSink
        );
    }

    public FiberRuntime(
            int retainedFiberCount,
            int maxLiveFiberCount,
            int mountBudget,
            int ownerWorkerCount,
            @Nullable FiberDispatchController dispatchController,
            FiberWakeSink wakeSink
    ) {
        this(
                retainedFiberCount,
                maxLiveFiberCount,
                mountBudget,
                null,
                null,
                BindingRole.POOL_BOUND,
                ownerWorkerCount,
                dispatchController,
                wakeSink
        );
    }

    @TestOnly
    public FiberRuntime(
            int retainedFiberCount,
            int maxLiveFiberCount,
            @Nullable Runnable beforeFiberAcquireForTesting
    ) {
        this(retainedFiberCount, maxLiveFiberCount, 0, beforeFiberAcquireForTesting);
    }

    @TestOnly
    public FiberRuntime(
            int retainedFiberCount,
            int maxLiveFiberCount,
            int ownerWorkerCount,
            @Nullable Runnable beforeFiberAcquireForTesting
    ) {
        this(
                retainedFiberCount,
                maxLiveFiberCount,
                64,
                beforeFiberAcquireForTesting,
                null,
                ownerWorkerCount == 0 ? BindingRole.STANDALONE_TEST : BindingRole.POOL_BOUND,
                ownerWorkerCount,
                null,
                FiberWakeSink.NO_OP
        );
    }

    @TestOnly
    public FiberRuntime(
            int retainedFiberCount,
            int maxLiveFiberCount,
            @Nullable Runnable beforeFiberAcquireForTesting,
            @Nullable Runnable beforeWaitFireForTesting
    ) {
        this(
                retainedFiberCount,
                maxLiveFiberCount,
                64,
                beforeFiberAcquireForTesting,
                beforeWaitFireForTesting,
                BindingRole.STANDALONE_TEST,
                0,
                null,
                FiberWakeSink.NO_OP
        );
    }

    private FiberRuntime(
            int retainedFiberCount,
            int maxLiveFiberCount,
            int mountBudget,
            @Nullable Runnable beforeFiberAcquireForTesting,
            @Nullable Runnable beforeWaitFireForTesting,
            BindingRole bindingRole,
            int ownerWorkerCount,
            @Nullable FiberDispatchController dispatchController,
            FiberWakeSink wakeSink
    ) {
        try {
            Fiber.verifyRuntimeAccess();
        } catch (LinkageError e) {
            throw new IllegalStateException(
                    "fiber-host mode requires --add-exports=java.base/jdk.internal.vm=io.questdb"
                            + " on a module-path launch, or --add-exports=java.base/jdk.internal.vm=ALL-UNNAMED"
                            + " on a class-path launch; set *.worker.fiber.enabled=false to run legacy pools",
                    e
            );
        }
        if (maxLiveFiberCount < 1) {
            throw new IllegalArgumentException("maxLiveFiberCount must be positive");
        }
        if (retainedFiberCount < 1 || retainedFiberCount > maxLiveFiberCount) {
            throw new IllegalArgumentException(
                    "retainedFiberCount must be positive and not exceed maxLiveFiberCount"
            );
        }
        if (mountBudget < 1) {
            throw new IllegalArgumentException("mountBudget must be positive");
        }
        if (ownerWorkerCount < 0) {
            throw new IllegalArgumentException("ownerWorkerCount must not be negative");
        }
        if (bindingRole == BindingRole.STANDALONE_TEST && ownerWorkerCount != 0) {
            throw new IllegalArgumentException("standalone Fiber runtime cannot have owner Workers");
        }
        if (wakeSink == null) {
            throw new IllegalArgumentException("Fiber wake sink must not be null");
        }
        this.beforeFiberAcquireForTesting = beforeFiberAcquireForTesting;
        this.bindingRole = bindingRole;
        this.ownerWorkerCount = ownerWorkerCount;
        this.wakeSink = wakeSink;
        this.configuration = new Configuration(maxLiveFiberCount, retainedFiberCount, mountBudget);
        this.capacityWaitQueue = new FiberEventWaitQueue(FiberWaitCoordinator.REASON_CAPACITY);
        this.runQueue = new FiberRunQueue(maxLiveFiberCount);
        this.ownerContexts = new ObjList<>(ownerWorkerCount);
        this.shards = new ObjList<>(ownerWorkerCount);
        this.orphanedWords = new long[(int) (((long) ownerWorkerCount + Long.SIZE - 1) / Long.SIZE)];
        if (ownerWorkerCount > 0) {
            final int localCapacity = FiberLocalRunQueue.calculateCapacity(maxLiveFiberCount, ownerWorkerCount);
            for (int workerId = 0; workerId < ownerWorkerCount; workerId++) {
                final Shard shard = new Shard(
                        workerId,
                        localCapacity,
                        (int) (((long) GLOBAL_PROBE_INTERVAL * workerId) / ownerWorkerCount),
                        workerId + 1 == ownerWorkerCount ? 0 : workerId + 1
                );
                shards.add(shard);
                ownerContexts.add(new OwnerContext(this, workerId, shard));
            }
        }
        this.fiberPool = new FiberPool(
                retainedFiberCount,
                maxLiveFiberCount,
                this,
                beforeWaitFireForTesting
        );
        if (dispatchController == null) {
            this.dispatchSession = null;
        } else {
            final FiberDispatchSession dispatchSession = dispatchController.openSession(this);
            if (dispatchSession == null) {
                throw new IllegalArgumentException("Fiber dispatch controller returned a null session");
            }
            this.dispatchSession = dispatchSession;
            quiesceListeners.add(dispatchSession);
        }
        for (int i = 0; i < LaunchResult.COUNT; i++) {
            launchCounts.add(new LongAdder());
        }
    }

    @TestOnly
    public static int calculateLocalQueueCapacityForTesting(int initialMaxLiveCount, int workerCount) {
        return FiberLocalRunQueue.calculateCapacity(initialMaxLiveCount, workerCount);
    }

    @TestOnly
    public static int getGlobalProbeIntervalForTesting() {
        return GLOBAL_PROBE_INTERVAL;
    }

    @TestOnly
    public static long getGlobalProbeRunNanosForTesting() {
        return GLOBAL_PROBE_RUN_NANOS;
    }

    @TestOnly
    public static long getOwnedDrainTimeBudgetNanosForTesting() {
        return OWNED_DRAIN_TIME_BUDGET_NANOS;
    }

    public void activateOwner(OwnerContext ownerContext) {
        final Shard shard = validateOwner(ownerContext);
        if (!shard.ownerState.compareAndSet(Shard.UNSTARTED, Shard.ACTIVE)) {
            throw new IllegalStateException("Fiber owner shard is not unstarted [workerId="
                    + shard.workerId + ", state=" + shard.ownerState.get() + ']');
        }
        shard.carrierScope = SuspensionScope.scope();
    }

    public int awaitCapacity() {
        return awaitCapacity(
                SuspensionScope.getCancellationSignal(),
                SuspensionScope.getCancellationSignalGeneration()
        );
    }

    public int awaitCapacity(
            @Nullable FiberCancellationSignal cancellationSignal,
            long cancellationSignalGeneration
    ) {
        if (state != FiberRuntimeState.OPEN) {
            return FiberWaitCoordinator.REASON_SHUTDOWN;
        }
        final Fiber fiber = Fiber.current();
        if (fiber == null || !Fiber.isMounted()) {
            return FiberWaitCoordinator.REASON_NONE;
        }
        final long token = fiber.tryBeginWaitBuild(cancellationSignal == null ? 1 : 2);
        if (token == Fiber.TOKEN_REFUSED) {
            return FiberWaitCoordinator.REASON_SHUTDOWN;
        }
        final FiberWaitCoordinator coordinator = fiber.getWaitCoordinator();
        boolean isWaitTornDown = false;
        try {
            if (!coordinator.armEvent(token, capacityWaitQueue)) {
                throw new IllegalStateException("fiber capacity wait registration failed");
            }
            if (cancellationSignal != null
                    && !coordinator.armCancellation(token, cancellationSignal, cancellationSignalGeneration)) {
                throw new IllegalStateException("fiber capacity cancellation registration failed");
            }
            if (state == FiberRuntimeState.OPEN && hasTaskCapacity(false)) {
                return coordinator.preferPendingCancel(token, FiberWaitCoordinator.REASON_CAPACITY);
            }
            return fiber.suspendWait(token, FiberWaitCoordinator.REASON_NONE);
        } catch (RuntimeException | Error th) {
            isWaitTornDown = true;
            try {
                coordinator.teardownWait(token);
            } catch (RuntimeException | Error cleanupFailure) {
                if (cleanupFailure != th) {
                    th.addSuppressed(cleanupFailure);
                }
            }
            try {
                capacityWaitQueue.fire();
            } catch (RuntimeException | Error cleanupFailure) {
                if (cleanupFailure != th) {
                    th.addSuppressed(cleanupFailure);
                }
            }
            throw th;
        } finally {
            if (!isWaitTornDown) {
                coordinator.teardownWait(token);
            }
        }
    }

    public void awaitClosed() {
        while (state != FiberRuntimeState.CLOSED) {
            tryClose();
            if (state != FiberRuntimeState.CLOSED) {
                closedLatch.await(1_000_000L);
            }
        }
    }

    public boolean awaitClosed(long deadlineNanos) {
        while (state != FiberRuntimeState.CLOSED) {
            tryClose();
            if (state == FiberRuntimeState.CLOSED) {
                return true;
            }
            final long remainingNanos = deadlineNanos - System.nanoTime();
            if (remainingNanos <= 0) {
                return false;
            }
            closedLatch.await(Math.min(remainingNanos, 1_000_000L));
        }
        return true;
    }

    public void beginQuiesce() {
        synchronized (this) {
            if (state != FiberRuntimeState.OPEN) {
                return;
            }
            while (true) {
                final long current = admission.get();
                if ((current & ADMISSION_OPEN) == 0
                        || admission.compareAndSet(current, current & ADMISSION_PERMIT_MASK)) {
                    break;
                }
            }
            isQuiesceListenerPassActive.set(true);
            state = FiberRuntimeState.QUIESCING;
            configurationListeners.clear();
        }
        try {
            wakeAllWorkers();
            beginQuiesceListeners();
            retryWaitingTasks();
            shutdownWaitQueue.shutdown();
            capacityWaitQueue.shutdown();
            ordinaryCapacityWaitQueue.shutdown();
        } finally {
            isQuiesceListenerPassActive.set(false);
            tryClose();
        }
    }

    @TestOnly
    public boolean claimLocalHeadForTesting(int workerId, long expectedHead) {
        return getShardForTesting(workerId).localQueue.claimHeadForTesting(expectedHead);
    }

    public void closeAfterDrained() {
        if (state != FiberRuntimeState.CLOSED) {
            throw new IllegalStateException("fiber runtime is not closed [state=" + state + ']');
        }
        fiberPool.clearRegistry();
    }

    /**
     * Consumes one additional ticket mount from the current owned Worker turn. Dispatch controllers
     * use this for in-place dispatch switches, which mount a new ticket without returning through
     * the drain loop. Renewing the current ticket does not consume a mount. Returns the number of
     * remaining mounts, or -1 outside an owned drain or when the turn has exhausted its budget.
     */
    public int consumeCurrentMountBudget() {
        final SuspensionScope.CarrierScope scope = SuspensionScope.scope();
        if (scope.fiberDrainRuntime != this || scope.fiber == null) {
            return -1;
        }
        final int mountLimit = Math.min(scope.fiberDrainMountLimit, configuration.mountBudget);
        if (scope.fiberDrainMountCount >= mountLimit) {
            return -1;
        }
        return mountLimit - ++scope.fiberDrainMountCount;
    }

    public int drain(int attemptBudget) {
        validateAttemptBudget(attemptBudget);
        if (bindingRole == BindingRole.POOL_BOUND && ownerWorkerCount > 0) {
            if (state == FiberRuntimeState.OPEN && hasStartedOwner()) {
                throw new IllegalStateException(
                        "detached drain requires a quiescing or unstarted pool-bound Fiber runtime"
                );
            }
            if (Worker.current() != null || Fiber.isMounted()
                    || SuspensionScope.hasAnyRoleSwitchLock(SuspensionScope.scope())) {
                throw new IllegalStateException("detached drain requires a clean non-Worker carrier");
            }
        } else if (SuspensionScope.hasAnyRoleSwitchLock(SuspensionScope.scope())) {
            tryClose();
            return 0;
        }
        retryWaitingTasks();
        int attempts = 0;
        long drainStartNanos = 0;
        while (attempts < attemptBudget) {
            final Fiber fiber = selectDetached();
            if (fiber == null) {
                break;
            }
            if (attempts == 0) {
                drainStartNanos = System.nanoTime();
            }
            attempts++;
            final int processResult = process(fiber, false, null);
            // Capture the yield reason before finalization can republish the fiber to another carrier.
            final boolean isCooperativeYield = processResult == PROCESS_OWNED
                    && fiber.isDispatchYield();
            if (processResult != PROCESS_TERMINATED) {
                finishProcessingAfterUnmount(fiber, processResult == PROCESS_OWNED, null);
            }
            if (isCooperativeYield && System.nanoTime() - drainStartNanos >= DRAIN_TIME_BUDGET_NANOS) {
                break;
            }
        }
        if (attempts == attemptBudget && hasQueuedWork()) {
            budgetExhaustionCount.increment();
        }
        tryClose();
        return attempts;
    }

    /**
     * Final pre-park search after the caller has removed its ready bit. It may process at most one
     * queued Fiber, preserving the Worker-loop mount budget from before the idle transition.
     */
    public boolean drainOneBeforePark(OwnerContext ownerContext) {
        final Shard shard = ownedShard(ownerContext);
        final SuspensionScope.CarrierScope scope = shard.carrierScope;
        if (SuspensionScope.hasAnyRoleSwitchLock(scope)) {
            return false;
        }
        if (scope.fiberDrainRuntime != null) {
            throw new IllegalStateException("owned Fiber drain cannot nest");
        }
        retryWaitingTasks();
        final Fiber fiber = selectBeforePark(shard);
        if (fiber == null) {
            tryClose();
            return false;
        }
        scope.fiberDrainLocalQueue = shard.localQueue;
        scope.fiberDrainMountCount = 1;
        scope.fiberDrainMountLimit = 1;
        scope.fiberDrainRuntime = this;
        try {
            processSelected(fiber, ownerContext);
        } finally {
            clearOwnedDrain(scope);
        }
        tryClose();
        return true;
    }

    public int drainOwned(OwnerContext ownerContext, int attemptBudget) {
        validateAttemptBudget(attemptBudget);
        final Shard shard = ownedShard(ownerContext);
        retryWaitingTasks();
        if (state == FiberRuntimeState.OPEN && taskSlots.get() == 0) {
            return 0;
        }
        final SuspensionScope.CarrierScope scope = shard.carrierScope;
        if (SuspensionScope.hasAnyRoleSwitchLock(scope)) {
            tryClose();
            return 0;
        }
        if (scope.fiberDrainRuntime != null) {
            throw new IllegalStateException("owned Fiber drain cannot nest");
        }
        scope.fiberDrainLocalQueue = shard.localQueue;
        scope.fiberDrainMountCount = 0;
        scope.fiberDrainMountLimit = attemptBudget;
        scope.fiberDrainRuntime = this;
        int attempts = 0;
        long drainStartNanos = 0;
        long runStartNanos = 0;
        try {
            while (hasCurrentMountBudget(scope)) {
                final Fiber fiber = selectOwned(shard);
                if (fiber == null) {
                    break;
                }
                if (attempts == 0) {
                    drainStartNanos = runStartNanos = System.nanoTime();
                }
                attempts++;
                scope.fiberDrainMountCount++;
                processSelected(fiber, ownerContext);
                final long runEndNanos = System.nanoTime();
                onOwnedRun(shard, runEndNanos - runStartNanos);
                runStartNanos = runEndNanos;
                if (runEndNanos - drainStartNanos >= OWNED_DRAIN_TIME_BUDGET_NANOS) {
                    ownedDrainTimeoutCount.increment();
                    break;
                }
            }
            if (!hasCurrentMountBudget(scope) && hasQueuedWork()) {
                budgetExhaustionCount.increment();
            }
        } finally {
            clearOwnedDrain(scope);
        }
        tryClose();
        return attempts;
    }

    public long getBudgetExhaustionCount() {
        return budgetExhaustionCount.sum();
    }

    @TestOnly
    public synchronized int getConfigurationListenerCountForTesting() {
        return configurationListeners.size();
    }

    public long getCreatedFiberCount() {
        return fiberPool.getCreatedCount();
    }

    public int getFinalizerCount() {
        return finalizerCount.get();
    }

    public long getGlobalPublicationCount() {
        return globalPublicationCount.sum();
    }

    public long getGlobalSelectionCount() {
        return globalSelectionCount.sum();
    }

    public long getInlineSuspendViolationCount() {
        return inlineSuspendViolationCount.sum();
    }

    public long getLaunchCount(LaunchResult result) {
        return launchCounts.getQuick(result.ordinal()).sum();
    }

    public int getLiveFiberCount() {
        return fiberPool.getLiveCount();
    }

    public long getLocalFallbackPublicationCount() {
        return localFallbackPublicationCount.sum();
    }

    public long getLocalPublicationCount() {
        return localPublicationCount.sum();
    }

    @TestOnly
    public int getLocalQueueCapacityForTesting(int workerId) {
        return getShardForTesting(workerId).localQueue.capacity();
    }

    @TestOnly
    public int getLocalQueueDepthForTesting(int workerId) {
        return getShardForTesting(workerId).localQueue.depth();
    }

    public long getLocalSelectionCount() {
        return localSelectionCount.sum();
    }

    public int getMaxLiveFiberCount() {
        return configuration.maxLiveFiberCount;
    }

    public int getMaxRetainedFiberCount() {
        return configuration.maxRetainedFiberCount;
    }

    public int getMountBudget() {
        return configuration.mountBudget;
    }

    public long getMountCount() {
        return mountCount.sum();
    }

    public int getMountedCount() {
        return mountedCount.intValue();
    }

    public long getOrphanedEntryRecoveryCount() {
        return orphanedEntryRecoveryCount.sum();
    }

    public long getOrphanedShardTransitionCount() {
        return orphanedShardTransitionCount.sum();
    }

    /**
     * The workers that run the fibers this runtime launches; a runtime without any runs a launched task only when
     * its owner drains it.
     */
    public int getOwnerWorkerCount() {
        return ownerWorkerCount;
    }

    public int getOutstandingTaskCount() {
        final long slots = taskSlots.get();
        return (int) slots + (int) (slots >>> Integer.SIZE);
    }

    public long getOwnedDrainTimeoutCount() {
        return ownedDrainTimeoutCount.sum();
    }

    public OwnerContext getOwnerContext(int workerId) {
        if (bindingRole != BindingRole.POOL_BOUND || workerId < 0 || workerId >= ownerWorkerCount) {
            throw new IllegalArgumentException("Fiber owner Worker id is out of range [workerId="
                    + workerId + ", workerCount=" + ownerWorkerCount + ']');
        }
        return ownerContexts.getQuick(workerId);
    }

    public int getParkedFiberCount() {
        return fiberPool.getParkedCount();
    }

    public int getQueuedCount() {
        long count = runQueue.depth();
        for (int i = 0, n = shards.size(); i < n; i++) {
            count += shards.getQuick(i).localQueue.depth();
            if (count >= Integer.MAX_VALUE) {
                return Integer.MAX_VALUE;
            }
        }
        return (int) count;
    }

    @TestOnly
    public synchronized int getQuiesceListenerCountForTesting() {
        return quiesceListeners.size();
    }

    public int getRetainedFiberCount() {
        return fiberPool.getRetainedCount();
    }

    public long getRetiredFiberCount() {
        return fiberPool.getRetiredCount();
    }

    @TestOnly
    public int getRunQueueCapacity() {
        return runQueue.capacity();
    }

    public long getSaturationCount() {
        return saturationCount.sum();
    }

    public long getStolenSelectionCount() {
        return stolenSelectionCount.sum();
    }

    public long getWakeClaimCount() {
        return wakeClaimCount.sum();
    }

    public boolean hasQueuedWork() {
        if (runQueue.hasAvailable()) {
            return true;
        }
        for (int i = 0, n = shards.size(); i < n; i++) {
            if (shards.getQuick(i).localQueue.hasAvailable()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Reports whether the current owned Worker turn can immediately service another Fiber. The
     * check covers the runtime-wide injection queue and this Worker's local queue without scanning
     * peer shards. Calls outside an owned drain conservatively report work.
     */
    public boolean hasQueuedWorkForCurrentOwner() {
        final SuspensionScope.CarrierScope scope = SuspensionScope.scope();
        return scope.fiberDrainRuntime != this
                || scope.fiber == null
                || runQueue.hasAvailable()
                || scope.fiberDrainLocalQueue.hasAvailable()
                || orphanedCount.get() != 0;
    }

    /**
     * Non-mutating half of the ready-Worker search. The caller keeps its ready bit published while
     * this checks every source, then clears that bit before calling {@link #drainOneBeforePark}.
     */
    public boolean hasWorkAfterReady(OwnerContext ownerContext) {
        final Shard shard = ownedShard(ownerContext);
        if (SuspensionScope.hasAnyRoleSwitchLock(shard.carrierScope)) {
            return false;
        }
        if (runQueue.hasAvailable() || shard.localQueue.hasAvailable()) {
            return true;
        }
        int workerId = shard.stealCursor;
        for (int i = 0; i < ownerWorkerCount; i++) {
            if (workerId != shard.workerId && shards.getQuick(workerId).localQueue.hasAvailable()) {
                return true;
            }
            if (++workerId == ownerWorkerCount) {
                workerId = 0;
            }
        }
        return false;
    }

    public void initializeCarrier() {
        SuspensionScope.initializeCarrier();
    }

    @TestOnly
    public void initializeLocalPositionForTesting(int workerId, long position) {
        getShardForTesting(workerId).localQueue.initializeEmptyPositionForTesting(position);
    }

    public boolean isCurrentFiberOwned() {
        if (!Fiber.isMounted()) {
            return false;
        }
        final Fiber fiber = Fiber.current();
        return fiber != null && !fiber.isForeignTo(this);
    }

    public TaskWaitRegistration awaitOrdinaryCapacity() {
        return new TaskWaitRegistration((coordinator, token) -> {
            if (!coordinator.armEvent(token, ordinaryCapacityWaitQueue)) {
                return false;
            }
            if (state != FiberRuntimeState.OPEN || hasTaskCapacity(false)) {
                coordinator.fire(token, state == FiberRuntimeState.OPEN ? FiberWaitCoordinator.REASON_CAPACITY : FiberWaitCoordinator.REASON_SHUTDOWN);
            }
            return true;
        });
    }

    public void signalAvailableCapacity() {
        if (ordinaryCapacityWaitQueue.hasWaiters() && state == FiberRuntimeState.OPEN && hasTaskCapacity(false)) {
            ordinaryCapacityWaitQueue.fire();
        }
    }

    public boolean hasDispatchController() {
        return dispatchSession != null;
    }

    public @Nullable HandoffGrant requestHandoffGrant(FiberTask task, Runnable wake) {
        if (!acquireAdmission()) {
            return null;
        }
        HandoffGrant grant = null;
        try {
            final FiberDispatchRequest request = newDispatchRequest(null);
            assert request != null;
            final Fiber source = Fiber.current();
            assert source != null;
            final long epoch = request.begin(FiberDispatchRoute.REQUEST_RUN, currentOwnerContext(), task, source.getDispatchContextForDispatch());
            grant = new HandoffGrant(request, epoch, wake);
            request.handoffGrant = grant;
            submitDispatch(request, epoch);
            if (!grant.isReady()) {
                grant.armShutdown();
            }
            return grant;
        } catch (Throwable th) {
            if (grant == null) {
                releaseAdmission();
            } else {
                grant.close();
            }
            throw th;
        }
    }

    public @Nullable Fiber tryReserveHandoff() {
        if (!hasTaskCapacity(false)) {
            saturationCount.increment();
            return null;
        }
        return tryReserveFiber();
    }

    /**
     * Submits bounded connection readiness or cleanup. The callback must neither wait nor run query work.
     */
    public boolean submitControl(Runnable action) {
        if (controlCapacity(configuration.maxLiveFiberCount) == 0) {
            return false;
        }
        final ControlTask task = new ControlTask(action);
        return launch(task) != LaunchResult.QUIESCING;
    }

    public LaunchResult launch(FiberTask task) {
        return launch(task, task.getIncarnation(), null);
    }

    public LaunchResult launch(FiberTask task, @Nullable FiberDispatchContext dispatchContext) {
        return launch(task, task.getIncarnation(), dispatchContext);
    }

    public LaunchResult launch(FiberTask task, long taskIncarnation) {
        return launch(task, taskIncarnation, null);
    }

    public LaunchResult launch(
            FiberTask task,
            long taskIncarnation,
            @Nullable FiberDispatchContext dispatchContext
    ) {
        return launch(task, taskIncarnation, dispatchContext, false);
    }

    /**
     * Launches the task, or keeps it claimed in a bounded queue while no fiber slot is free, never SATURATED. The
     * queued task learns of the wait through {@link FiberTask#onCapacityWait()} and runs once a slot is released.
     */
    public LaunchResult launchQueued(FiberTask task, @Nullable FiberDispatchContext dispatchContext) {
        return launch(task, task.getIncarnation(), dispatchContext, true);
    }

    private LaunchResult launch(
            FiberTask task,
            long taskIncarnation,
            @Nullable FiberDispatchContext dispatchContext,
            boolean isQueuedWhenSaturated
    ) {
        final LaunchResult result = preflight(task, taskIncarnation);
        if (result != null) {
            return record(result);
        }
        if (isQueuedWhenSaturated || dispatchSession != null || task instanceof ControlTask) {
            if (!acquireAdmission()) {
                return record(LaunchResult.QUIESCING);
            }
            final int claim = task.claim(taskIncarnation);
            if (claim != FiberTask.CLAIM_LAUNCHED) {
                releaseAdmission();
                return record(switch (claim) {
                    case FiberTask.CLAIM_ALREADY_OWNED, FiberTask.CLAIM_SIGNALLED -> LaunchResult.ALREADY_OWNED;
                    case FiberTask.CLAIM_STALE -> LaunchResult.STALE_INCARNATION;
                    default -> LaunchResult.TERMINAL;
                });
            }
            return record(requestTaskDispatch(task, dispatchContext));
        }
        final Fiber fiber;
        try {
            fiber = tryReserveFiber();
        } catch (Throwable th) {
            LOG.critical().$("fiber reservation failed [error=").$(th).I$();
            return record(LaunchResult.RESOURCE_FAILURE);
        }
        if (fiber == null) {
            return record(state == FiberRuntimeState.OPEN ? LaunchResult.SATURATED : LaunchResult.QUIESCING);
        }
        return launchReserved(fiber, fiber.getReservationEpoch(), task, taskIncarnation, dispatchContext);
    }

    /**
     * Consumes the matching fiber reservation before it starts the launch. The caller may always
     * attempt to release the same epoch afterward; a consumed or stale epoch is a no-op.
     */
    public LaunchResult launchReserved(
            Fiber fiber,
            long reservationEpoch,
            FiberTask task,
            long taskIncarnation
    ) {
        return launchReserved(fiber, reservationEpoch, task, taskIncarnation, null);
    }

    public LaunchResult launchReserved(
            Fiber fiber,
            long reservationEpoch,
            FiberTask task,
            long taskIncarnation,
            @Nullable FiberDispatchContext dispatchContext
    ) {
        return launchReserved(fiber, reservationEpoch, task, taskIncarnation, dispatchContext, false, null);
    }

    /**
     * Launches the reserved fiber inline when the caller is a scheduler-controlled carrier at a
     * clean mount boundary. The caller must not hold an intrinsic monitor across this call. With
     * lightweight locking, a continuation yield transfers the carrier's lock stack into the stack
     * chunk, which would detach an outer monitor from its matching {@code monitorexit}. When the
     * current execution owns a role-switch lock, this method queues the fiber instead.
     */
    public LaunchResult launchReservedDirect(
            Fiber fiber,
            long reservationEpoch,
            FiberTask task,
            long taskIncarnation
    ) {
        return launchReservedDirect(fiber, reservationEpoch, task, taskIncarnation, null);
    }

    public LaunchResult launchReservedDirect(
            Fiber fiber,
            long reservationEpoch,
            FiberTask task,
            long taskIncarnation,
            @Nullable FiberDispatchContext dispatchContext
    ) {
        // Direct mount nests no continuation and, per CARRIER_MONITOR.md, requires a clean
        // worker-loop boundary. The held-monitor half of that contract has no cheap runtime
        // check; this pins the half that does.
        assert !Fiber.isMounted() : "direct launch requires an unmounted carrier";
        final OwnerContext ownerContext = currentOwnerContext();
        final boolean isOwnerRequired = bindingRole == BindingRole.POOL_BOUND && ownerWorkerCount > 0;
        return launchReserved(
                fiber,
                reservationEpoch,
                task,
                taskIncarnation,
                dispatchContext,
                !SuspensionScope.hasAnyRoleSwitchLock(SuspensionScope.scope())
                        && (!isOwnerRequired || ownerContext != null),
                ownerContext
        );
    }

    @TestOnly
    public boolean offerLocalForTesting(int workerId, Fiber fiber) {
        return getShardForTesting(workerId).localQueue.offer(fiber);
    }

    public void onOwnerExit(OwnerContext ownerContext) {
        final Shard shard = validateOwner(ownerContext);
        final int targetState = state == FiberRuntimeState.CLOSED && !shard.localQueue.hasAvailable()
                ? Shard.STOPPED
                : Shard.ORPHANED;
        if (!shard.ownerState.compareAndSet(Shard.ACTIVE, targetState)) {
            throw new IllegalStateException("Fiber owner shard is not active [workerId="
                    + shard.workerId + ", state=" + shard.ownerState.get() + ']');
        }
        shard.carrierScope = null;
        if (targetState == Shard.ORPHANED) {
            orphanedShardTransitionCount.increment();
        }
        if (targetState == Shard.ORPHANED && shard.localQueue.hasAvailable()) {
            advertiseOrphan(shard);
        } else if (targetState == Shard.ORPHANED && runQueue.hasAvailable()) {
            // A prior global wake may have claimed this now-exiting owner, or no peer may have
            // been ready at commit time. Re-signal still-visible work after producer revocation.
            wakeAfterCommit(NO_WORKER);
        }
        tryClose();
    }

    public synchronized void registerConfigurationListener(FiberRuntimeConfigurationListener listener) {
        if (listener == null) {
            throw new IllegalArgumentException("fiber runtime configuration listener must not be null");
        }
        if (state != FiberRuntimeState.OPEN) {
            throw new IllegalStateException("fiber runtime is not open");
        }
        configurationListeners.add(listener);
        final Configuration currentConfiguration = configuration;
        try {
            listener.onConfigurationChanged(
                    currentConfiguration.maxLiveFiberCount,
                    currentConfiguration.maxRetainedFiberCount
            );
        } catch (Throwable th) {
            LOG.critical().$("fiber runtime configuration listener failed [error=").$(th).I$();
        }
    }

    public synchronized void registerQuiesceListener(FiberRuntimeQuiesceListener listener) {
        if (listener == null) {
            throw new IllegalArgumentException("fiber runtime quiesce listener must not be null");
        }
        if (state != FiberRuntimeState.OPEN) {
            throw new IllegalStateException("fiber runtime is not open");
        }
        quiesceListeners.add(listener);
    }

    @TestOnly
    public Fiber releaseLocalClaimForTesting(int workerId, long claimedHead) {
        return getShardForTesting(workerId).localQueue.releaseClaimForTesting(claimedHead);
    }

    public void releaseReservedFiber(Fiber fiber, long reservationEpoch) {
        if (fiber.isForeignTo(this)) {
            throw new IllegalArgumentException("fiber reservation does not belong to this runtime");
        }
        releaseReservation(fiber, reservationEpoch, true, false);
    }

    @TestOnly
    public void setAfterProcessForTesting(@Nullable Runnable afterProcessForTesting) {
        this.afterProcessForTesting = afterProcessForTesting;
    }

    @TestOnly
    public void setAfterReservationReleaseForTesting(@Nullable Runnable afterReservationReleaseForTesting) {
        this.afterReservationReleaseForTesting = afterReservationReleaseForTesting;
    }

    @TestOnly
    public void setBeforeGrantedDispatchPublicationForTesting(
            @Nullable Runnable beforeGrantedDispatchPublicationForTesting
    ) {
        this.beforeGrantedDispatchPublicationForTesting = beforeGrantedDispatchPublicationForTesting;
    }

    @TestOnly
    public void setRunQueueDepthForTesting(int depth) {
        runQueue.setDepthForTesting(depth);
    }

    public FiberRuntimeState state() {
        return state;
    }

    @TestOnly
    public @Nullable Fiber tryDequeueGlobalForTesting() {
        return runQueue.tryDequeue();
    }

    @TestOnly
    public @Nullable Fiber tryDequeueLocalForTesting(int workerId) {
        return getShardForTesting(workerId).localQueue.tryDequeue();
    }

    @Nullable
    public Fiber tryReserveFiber() {
        return tryReserveFiber(false);
    }

    private @Nullable Fiber tryReserveFiber(boolean control) {
        if (!acquireAdmission()) {
            return null;
        }
        boolean isReserved = false;
        try {
            while (true) {
                final long slots = taskSlots.get();
                if (!canReserve(slots, control)) {
                    capacityWaitQueue.fire();
                    saturationCount.increment();
                    return null;
                }
                if (taskSlots.compareAndSet(slots, slots + (control ? CONTROL_SLOT : 1))) {
                    break;
                }
            }
            isReserved = true;
            final Runnable hook = beforeFiberAcquireForTesting;
            if (hook != null) {
                hook.run();
            }
            final Fiber fiber = fiberPool.tryAcquire();
            if (fiber != null) {
                isReserved = false;
            } else {
                saturationCount.increment();
            }
            return fiber;
        } finally {
            if (isReserved) {
                releaseTaskSlot(control);
            }
            releaseAdmission();
        }
    }

    public synchronized boolean unregisterConfigurationListener(FiberRuntimeConfigurationListener listener) {
        if (listener == null) {
            throw new IllegalArgumentException("fiber runtime configuration listener must not be null");
        }
        for (int i = 0, n = configurationListeners.size(); i < n; i++) {
            if (configurationListeners.getQuick(i) == listener) {
                configurationListeners.remove(i);
                return true;
            }
        }
        return false;
    }

    public synchronized boolean unregisterQuiesceListener(FiberRuntimeQuiesceListener listener) {
        if (listener == null) {
            throw new IllegalArgumentException("fiber runtime quiesce listener must not be null");
        }
        if (state != FiberRuntimeState.OPEN) {
            return false;
        }
        for (int i = 0, n = quiesceListeners.size(); i < n; i++) {
            if (quiesceListeners.getQuick(i) == listener) {
                quiesceListeners.remove(i);
                return true;
            }
        }
        return false;
    }

    public void updateConfiguration(int maxLiveFiberCount, int retainedFiberCount, int mountBudget) {
        if (maxLiveFiberCount < 1) {
            throw new IllegalArgumentException("maxLiveFiberCount must be positive");
        }
        if (retainedFiberCount < 1) {
            throw new IllegalArgumentException("retainedFiberCount must be positive");
        }
        if (mountBudget < 1) {
            throw new IllegalArgumentException("mountBudget must be positive");
        }
        final int maxRetainedFiberCount = Math.min(maxLiveFiberCount, retainedFiberCount);
        final int previousMaxLiveFiberCount;
        synchronized (this) {
            if (state != FiberRuntimeState.OPEN) {
                return;
            }
            previousMaxLiveFiberCount = configuration.maxLiveFiberCount;
            configuration = new Configuration(maxLiveFiberCount, maxRetainedFiberCount, mountBudget);
            fiberPool.reconcileRetention();
            for (int i = 0, n = configurationListeners.size(); i < n; i++) {
                try {
                    configurationListeners.getQuick(i).onConfigurationChanged(
                            maxLiveFiberCount,
                            maxRetainedFiberCount
                    );
                } catch (Throwable th) {
                    LOG.critical().$("fiber runtime configuration listener failed [error=").$(th).I$();
                }
            }
        }
        retryWaitingTasks();
        if (maxLiveFiberCount > previousMaxLiveFiberCount) {
            capacityWaitQueue.fireAll();
            if (ordinaryCapacityWaitQueue.hasWaiters() && hasTaskCapacity(false)) {
                ordinaryCapacityWaitQueue.fireAll();
            }
        }
    }

    private static void clearOwnedDrain(SuspensionScope.CarrierScope scope) {
        scope.fiberDrainLocalQueue = null;
        scope.fiberDrainMountCount = 0;
        scope.fiberDrainMountLimit = 0;
        scope.fiberDrainRuntime = null;
    }

    private static void incrementAfterCommit(LongAdder counter) {
        try {
            counter.increment();
        } catch (RuntimeException | Error ignored) {
            // A diagnostic counter must not turn a committed queue publication into a failure.
        }
    }

    private static IllegalStateException mountInvariantFailed(int state) {
        return new IllegalStateException("fiber mount state invariant failed [state=" + state + ']');
    }

    private static void notifyDone(FiberTask task) {
        try {
            task.notifyDone();
        } catch (Throwable th) {
            LOG.error().$("fiber task completion callback failed [error=").$(th).I$();
        }
    }

    private static FiberDispatchRequest requireDispatchRequest(Fiber fiber) {
        final FiberDispatchRequest request = fiber.getDispatchRequest();
        if (request == null) {
            throw new IllegalStateException("controlled Fiber has no dispatch request");
        }
        return request;
    }

    private void advanceQuiesce() {
        if (state != FiberRuntimeState.QUIESCING
                || isPoolQuiesced
                || (admission.get() & ADMISSION_PERMIT_MASK) != 0
                || !isQuiesceListenerPassActive.compareAndSet(false, true)) {
            return;
        }
        try {
            if (state != FiberRuntimeState.QUIESCING
                    || isPoolQuiesced
                    || (admission.get() & ADMISSION_PERMIT_MASK) != 0
                    || !isListenerQuiesceComplete()) {
                return;
            }
            synchronized (this) {
                if (state == FiberRuntimeState.QUIESCING
                        && !isPoolQuiesced
                        && (admission.get() & ADMISSION_PERMIT_MASK) == 0
                        && isListenerQuiesced()) {
                    fiberPool.beginQuiesce();
                    quiesceListeners.clear();
                    isPoolQuiesced = true;
                }
            }
        } finally {
            isQuiesceListenerPassActive.set(false);
        }
    }

    private void advertiseOrphan(Shard shard) {
        final int wordIndex = shard.workerId >>> 6;
        final long bit = 1L << (shard.workerId & 63);
        orphanedCount.incrementAndGet();
        while (true) {
            final long current = Unsafe.arrayGetVolatile(orphanedWords, wordIndex);
            if ((current & bit) != 0) {
                orphanedCount.decrementAndGet();
                LOG.critical().$("Fiber shard is already advertised as orphaned [value=").$(shard.workerId).I$();
                assert false : "Fiber shard is already advertised as orphaned";
                return;
            }
            if (Unsafe.cas(orphanedWords, wordIndex, current, current | bit)) {
                if (shard.localQueue.hasAvailable()) {
                    wakeAfterCommit(NO_WORKER);
                } else {
                    clearOrphanIfEmpty(shard);
                }
                return;
            }
        }
    }

    private void beginMountOrThrow(Fiber fiber, @Nullable OwnerContext ownerContext) {
        if (!fiber.beginMount()) {
            throw mountInvariantFailed(fiber.getExecutionState());
        }
        fiber.setLastMountWorkerId(ownerContext != null ? ownerContext.workerId : NO_WORKER);
        mountedCount.increment();
        mountCount.increment();
    }

    private void beginQuiesceListeners() {
        for (int i = 0, n = quiesceListeners.size(); i < n; i++) {
            try {
                quiesceListeners.getQuick(i).beginQuiesce();
            } catch (Throwable th) {
                LOG.critical().$("fiber runtime quiesce listener failed [error=").$(th).I$();
            }
        }
    }

    private void clearOrphanIfEmpty(Shard shard) {
        if (shard.localQueue.hasAvailable()) {
            return;
        }
        final int wordIndex = shard.workerId >>> 6;
        final long bit = 1L << (shard.workerId & 63);
        while (true) {
            final long current = Unsafe.arrayGetVolatile(orphanedWords, wordIndex);
            if ((current & bit) == 0) {
                return;
            }
            if (Unsafe.cas(orphanedWords, wordIndex, current, current & ~bit)) {
                final int count = orphanedCount.decrementAndGet();
                if (count < 0) {
                    LOG.critical().$("Fiber orphaned shard count underflow [value=").$(count).I$();
                    assert false : "Fiber orphaned shard count underflow";
                }
                return;
            }
        }
    }

    private void completeAbandoned(FiberTask task, boolean isOwned) {
        releaseTaskSlot(task instanceof ControlTask);
        notifyAbandoned(task, isOwned);
    }

    private void notifyAbandoned(FiberTask task, boolean isOwned) {
        try {
            if (isOwned) {
                task.markCancelledFromOwned();
            }
        } catch (Throwable th) {
            LOG.error().$("fiber task terminal transition failed [error=").$(th).I$();
        }
        try {
            task.notifyAbandoned();
        } catch (Throwable th) {
            LOG.error().$("fiber task abandonment callback failed [error=").$(th).I$();
        }
        notifyDone(task);
    }

    private void completeDone(FiberTask task) {
        releaseTaskSlot(task instanceof ControlTask);
        try {
            task.markDoneFromOwned();
        } catch (Throwable th) {
            LOG.error().$("fiber task terminal transition failed [error=").$(th).I$();
        }
        notifyDone(task);
    }

    private void completeError(FiberTask task, Throwable th) {
        releaseTaskSlot(task instanceof ControlTask);
        notifyError(task, th);
    }

    private static void notifyCapacityWait(FiberTask task) {
        try {
            task.notifyCapacityWait();
        } catch (Throwable th) {
            LOG.error().$("fiber task capacity wait callback failed [error=").$(th).I$();
        }
    }

    private void notifyError(FiberTask task, Throwable th) {
        try {
            if (!task.isDone()) {
                task.markDoneFromOwned();
            }
        } catch (Throwable transitionError) {
            LOG.error().$("fiber task terminal transition failed [error=").$(transitionError).I$();
        }
        try {
            task.notifyError(th);
        } catch (Throwable callbackError) {
            LOG.error().$("fiber task error callback failed [error=").$(callbackError).I$();
        }
        notifyDone(task);
    }

    private void completePendingDispatch(Fiber fiber, Throwable driverFailure) {
        final long completedEpoch = fiber.getPendingDispatchEpoch();
        final FiberDispatchTicket ticket = fiber.takePendingDispatchTicket();
        if (ticket == null) {
            return;
        }
        try {
            assert dispatchSession != null;
            dispatchSession.completeDispatch(requireDispatchRequest(fiber), ticket, completedEpoch, true, false);
        } catch (Throwable th) {
            LOG.critical().$("fiber dispatch completion failed [error=").$(th).I$();
            if (th != driverFailure) {
                driverFailure.addSuppressed(th);
            }
        }
    }

    private @Nullable Throwable completeUnmount(
            FiberDispatchRequest request,
            FiberDispatchTicket ticket,
            long epoch,
            boolean wasMounted,
            @Nullable Throwable failure
    ) {
        try {
            if (dispatchSession != null) {
                dispatchSession.completeDispatch(request, ticket, epoch, wasMounted, false);
            }
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        try {
            request.complete(epoch, ticket);
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        return failure;
    }

    private @Nullable OwnerContext currentOwnerContext() {
        final Worker worker = Worker.current();
        if (worker == null) {
            return null;
        }
        final OwnerContext ownerContext = worker.getFiberOwnerContext();
        return ownerContext != null
                && ownerContext.runtime == this
                && ownerContext.shard.ownerState.get() == Shard.ACTIVE
                ? ownerContext
                : null;
    }

    private void finalizeOutcome(Fiber.Outcome outcome) {
        final FiberTask task = outcome.task;
        if (task == null) {
            return;
        }
        finalizerCount.incrementAndGet();
        try {
            switch (outcome.type) {
                case Fiber.OUTCOME_ABANDONED, Fiber.OUTCOME_PARKED -> completeAbandoned(task, true);
                case Fiber.OUTCOME_DONE -> completeDone(task);
                case Fiber.OUTCOME_ERROR -> completeError(task, outcome.error);
                default -> throw new IllegalStateException("missing fiber task outcome");
            }
        } catch (Throwable th) {
            LOG.error().$("fiber task finalization failed [error=").$(th).I$();
        } finally {
            finalizerCount.decrementAndGet();
        }
    }

    private void acceptHandoff(FiberTask task, @Nullable FiberDispatchContext context) {
        final HandoffGrant grant = task.takeHandoffGrant();
        Fiber reserved = task.takeHandoffReservation();
        if (reserved != null && dispatchSession != null && grant == null) {
            releaseReservedFiber(reserved, reserved.getReservationEpoch());
            reserved = null;
        }
        if (!acquireAdmission()) {
            Misc.free(grant);
            if (reserved != null) {
                releaseReservedFiber(reserved, reserved.getReservationEpoch());
            }
            notifyAbandoned(task, true);
        } else if (reserved == null) {
            assert grant == null;
            requestTaskDispatch(task, context);
        } else {
            final long epoch = reserved.getReservationEpoch();
            try {
                if (grant != null && !grant.attachTo(reserved)) {
                    releaseReservedFiber(reserved, epoch);
                    notifyAbandoned(task, true);
                    return;
                }
                reserved.stageAndRequestRun(task, epoch, context);
            } catch (Throwable th) {
                if (grant != null) {
                    reserved.detachDispatchRequest();
                    th = returnUnstartedGrant(grant.request, th);
                }
                releaseReservedFiber(reserved, epoch);
                notifyError(task, th);
            } finally {
                releaseAdmission();
            }
        }
    }

    private boolean finalizePark(Fiber fiber, FiberTask task, @Nullable FiberDispatchContext context) {
        finalizerCount.incrementAndGet();
        boolean hasFiberOwnership = true;
        try {
            if (!acquireAdmission()) {
                releaseFiber(fiber);
                completeAbandoned(task, true);
                return false;
            }
            try {
                task.preparePark();
                final FiberRuntime target = task.takeHandoffTarget();
                if (target != null) {
                    assert target != this;
                    fiber.detachDispatchRequest();
                    hasFiberOwnership = false;
                    releaseFiber(fiber);
                    releaseTaskSlot(task instanceof ControlTask);
                    target.acceptHandoff(task, context);
                    return false;
                }
                if (!task.beginArming()) {
                    throw new IllegalStateException("fiber task is not owned");
                }
                task.publishPark();
                fiber.detachDispatchRequest();
                final int result = task.resolveArming();
                if (result == FiberTask.PARK_IDLE) {
                    hasFiberOwnership = false;
                    releaseFiber(fiber);
                    releaseTaskSlot(task instanceof ControlTask);
                } else if (result == FiberTask.PARK_RELAUNCH) {
                    final boolean isControl = task instanceof ControlTask;
                    if (dispatchSession == null && (isControl ? waitingControlTasks : waitingTasks).isEmpty()) {
                        fiber.restageAndRequestRun(task);
                    } else {
                        hasFiberOwnership = false;
                        releaseFiber(fiber);
                        releaseTaskSlot(isControl);
                        if (acquireAdmission()) {
                            requestTaskDispatch(task, context);
                        } else {
                            notifyAbandoned(task, true);
                        }
                    }
                } else {
                    hasFiberOwnership = false;
                    releaseFiber(fiber);
                    completeAbandoned(task, false);
                }
            } catch (Throwable th) {
                final boolean isTaskOwned = task.abortArming();
                if (hasFiberOwnership) {
                    hasFiberOwnership = false;
                    releaseFiber(fiber);
                }
                if (isTaskOwned) {
                    terminalError(task, th);
                }
            } finally {
                releaseAdmission();
            }
            return hasFiberOwnership;
        } finally {
            finalizerCount.decrementAndGet();
        }
    }

    private void finishFiberRetirement(Fiber fiber) {
        try {
            fiberPool.onRetired(fiber);
        } catch (Throwable th) {
            LOG.critical().$("fiber retirement finalization failed [error=").$(th).I$();
        }
    }

    private void finishProcessingAfterUnmount(
            Fiber fiber,
            boolean hasFiberOwnership,
            @Nullable OwnerContext ownerContext
    ) {
        try {
            fiber.finishProcessing(ownerContext);
        } catch (Throwable th) {
            LOG.critical().$("fiber notification finalization failed [error=").$(th).I$();
            final Fiber.Outcome outcome = fiber.getOutcomeScratch();
            outcome.clear();
            final boolean hasCurrentOwnership = hasFiberOwnership
                    || fiber.getTaskAfterDriverFailure(outcome) != null;
            if (handleDriverFailure(fiber, outcome, hasCurrentOwnership, th)) {
                try {
                    fiber.finishTerminatedProcessing();
                } catch (Throwable notificationError) {
                    LOG.critical().$("fiber terminal notification finalization failed [error=")
                            .$(notificationError).I$();
                }
            }
            outcome.clear();
        }
    }

    private Shard getShardForTesting(int workerId) {
        if (workerId < 0 || workerId >= ownerWorkerCount) {
            throw new IllegalArgumentException("Fiber shard Worker id is out of range [workerId="
                    + workerId + ", workerCount=" + ownerWorkerCount + ']');
        }
        return shards.getQuick(workerId);
    }

    private boolean handleDriverFailure(
            Fiber fiber,
            Fiber.Outcome outcome,
            boolean hasFiberOwnership,
            Throwable th
    ) {
        completePendingDispatch(fiber, th);
        if (!hasFiberOwnership) {
            return false;
        }
        // terminal callbacks release the task slot, so they must run inside the finalizer guard
        // tryClose() checks
        finalizerCount.incrementAndGet();
        try {
            final FiberTask task = fiber.getTaskAfterDriverFailure(outcome);
            try {
                fiber.detachDispatchRequest();
                fiberPool.retireAfterDriverFailure(fiber, th);
            } catch (Throwable retirementError) {
                LOG.critical().$("fiber quarantine failed [error=").$(retirementError).I$();
                if (retirementError != th) {
                    th.addSuppressed(retirementError);
                }
            }
            if (task != null && task.abortArming()) {
                terminalError(task, th);
            }
        } finally {
            finalizerCount.decrementAndGet();
        }
        return true;
    }

    private boolean hasCurrentMountBudget(SuspensionScope.CarrierScope scope) {
        return scope.fiberDrainMountCount < Math.min(scope.fiberDrainMountLimit, configuration.mountBudget);
    }

    private boolean hasStartedOwner() {
        for (int i = 0; i < ownerWorkerCount; i++) {
            if (shards.getQuick(i).ownerState.get() != Shard.UNSTARTED) {
                return true;
            }
        }
        return false;
    }

    private boolean isActiveOwnerOnCurrentCarrier(OwnerContext ownerContext) {
        final Shard shard = validateActiveOwner(ownerContext);
        if (shard.carrierScope != SuspensionScope.scope()) {
            throw new IllegalStateException("owned drain requires the activating carrier [workerId="
                    + shard.workerId + ']');
        }
        return true;
    }

    private boolean isListenerQuiesceComplete() {
        boolean isComplete = true;
        for (int i = 0, n = quiesceListeners.size(); i < n; i++) {
            final FiberRuntimeQuiesceListener listener = quiesceListeners.getQuick(i);
            try {
                listener.progressQuiesce();
                isComplete &= listener.isQuiesced();
            } catch (Throwable th) {
                LOG.critical().$("fiber runtime quiesce listener failed [error=").$(th).I$();
                isComplete = false;
            }
        }
        return isComplete;
    }

    private boolean isListenerQuiesced() {
        for (int i = 0, n = quiesceListeners.size(); i < n; i++) {
            if (!quiesceListeners.getQuick(i).isQuiesced()) {
                return false;
            }
        }
        return true;
    }

    private LaunchResult launchReserved(
            Fiber fiber,
            long reservationEpoch,
            FiberTask task,
            long taskIncarnation,
            @Nullable FiberDispatchContext dispatchContext,
            boolean isDirectMountAllowed,
            @Nullable OwnerContext directOwnerContext
    ) {
        if (fiber.isForeignTo(this)) {
            throw new IllegalArgumentException("fiber reservation does not belong to this runtime");
        }
        if (fiber.isReservationStale(reservationEpoch)) {
            throw new IllegalArgumentException("fiber reservation is stale or already consumed");
        }
        Fiber directFiber = null;
        boolean hasAdmission = false;
        boolean hasFiberReservation = true;
        boolean hasTaskSlot = true;
        boolean isTaskClaimed = false;
        LaunchResult result;
        try {
            if (!acquireAdmission()) {
                result = LaunchResult.QUIESCING;
            } else {
                hasAdmission = true;
                // claim() folds the incarnation, ownership and terminal checks into its CAS loop
                final int claim = task.claim(taskIncarnation);
                switch (claim) {
                    case FiberTask.CLAIM_LAUNCHED -> {
                        isTaskClaimed = true;
                        if (isDirectMountAllowed) {
                            if (fiber.stageForDirectMountOrRequestRun(task, reservationEpoch, dispatchContext)) {
                                directFiber = fiber;
                            }
                        } else {
                            fiber.stageAndRequestRun(task, reservationEpoch, dispatchContext);
                        }
                        hasFiberReservation = false;
                        hasTaskSlot = false;
                        result = LaunchResult.LAUNCHED;
                    }
                    case FiberTask.CLAIM_ALREADY_OWNED, FiberTask.CLAIM_SIGNALLED ->
                            result = LaunchResult.ALREADY_OWNED;
                    case FiberTask.CLAIM_STALE -> result = LaunchResult.STALE_INCARNATION;
                    default -> result = LaunchResult.TERMINAL;
                }
            }
        } catch (Throwable e) {
            if (isTaskClaimed) {
                hasTaskSlot = false;
                try {
                    terminalError(task, e);
                } catch (Throwable terminalFailure) {
                    LOG.critical().$("fiber launch terminalization failed [error=").$(terminalFailure).I$();
                }
                result = LaunchResult.TERMINAL;
            } else {
                LOG.critical().$("fiber launch failed before task claim [error=").$(e).I$();
                result = LaunchResult.RESOURCE_FAILURE;
            }
        } finally {
            if (hasFiberReservation) {
                releaseReservation(fiber, reservationEpoch, hasTaskSlot, task instanceof ControlTask);
            }
            if (hasAdmission) {
                try {
                    releaseAdmission();
                } catch (Throwable th) {
                    LOG.critical().$("fiber launch admission release failed [error=").$(th).I$();
                }
            }
        }
        if (directFiber != null) {
            final int processResult = process(directFiber, true, directOwnerContext);
            if (processResult != PROCESS_TERMINATED) {
                finishProcessingAfterUnmount(
                        directFiber,
                        processResult == PROCESS_OWNED,
                        directOwnerContext
                );
            }
        }
        return record(result);
    }

    private void mountInPlace(Fiber fiber, FiberDispatchRequest request, long dispatchEpoch) {
        final FiberDispatchTicket ticket = request.consume();
        boolean isMounted = false;
        try {
            request.validateForMount();
            ticket.onMount(request);
            isMounted = true;
        } finally {
            if (!isMounted) {
                Throwable cleanupFailure = null;
                try {
                    ticket.onUnmount(request, false);
                } catch (Throwable th) {
                    cleanupFailure = th;
                }
                cleanupFailure = completeUnmount(request, ticket, dispatchEpoch, false, cleanupFailure);
                if (cleanupFailure != null) {
                    LOG.critical().$("in-place Fiber dispatch cleanup failed [error=").$(cleanupFailure).I$();
                }
            }
        }
        fiber.installMountedDispatchTicket(ticket);
        mountCount.increment();
    }

    private Shard nextVictim(Shard ownerShard) {
        int workerId = ownerShard.stealCursor;
        if (workerId == ownerShard.workerId && ++workerId == ownerWorkerCount) {
            workerId = 0;
        }
        final Shard victim = shards.getQuick(workerId);
        if (++workerId == ownerWorkerCount) {
            workerId = 0;
        }
        if (workerId == ownerShard.workerId && ++workerId == ownerWorkerCount) {
            workerId = 0;
        }
        ownerShard.stealCursor = workerId;
        return victim;
    }

    /**
     * Makes the global probe due once Fibers of other queues ran for {@link #GLOBAL_PROBE_RUN_NANOS}
     * since the last probe, and keeps the global queue's turn open until global Fibers have consumed
     * that same budget so dead or no-op global Fibers do not forfeit the turn to local queues.
     */
    private void onOwnedRun(Shard shard, long nanos) {
        if (!shard.isGlobalSelection) {
            shard.globalRunNanos = 0;
            if ((shard.runNanosSinceGlobalProbe += nanos) >= GLOBAL_PROBE_RUN_NANOS) {
                shard.globalProbeCountdown = 0;
            }
        } else if ((shard.globalRunNanos += nanos) < GLOBAL_PROBE_RUN_NANOS) {
            shard.globalProbeCountdown = 0;
        } else {
            shard.globalRunNanos = 0;
        }
    }

    private void onOwnedSelection(Shard shard) {
        shard.globalProbeCountdown--;
    }

    private Shard ownedShard(OwnerContext ownerContext) {
        assert isActiveOwnerOnCurrentCarrier(ownerContext);
        return ownerContext.shard;
    }

    private LaunchResult preflight(FiberTask task, long taskIncarnation) {
        while (true) {
            if (task.getIncarnation() != taskIncarnation) {
                return LaunchResult.STALE_INCARNATION;
            }
            final int scheduleState = task.getScheduleState();
            if (scheduleState == FiberTask.STATE_OWNED) {
                return LaunchResult.ALREADY_OWNED;
            }
            if (task.isDone()) {
                return LaunchResult.TERMINAL;
            }
            if (scheduleState == FiberTask.STATE_IDLE) {
                return null;
            }
            if (task.signalAxisA(taskIncarnation, FiberTask.SIGNAL_READY)) {
                return LaunchResult.ALREADY_OWNED;
            }
        }
    }

    private boolean prepareDirectDispatch(Fiber fiber, @Nullable OwnerContext ownerContext) {
        final FiberDispatchRequest request = requireDispatchRequest(fiber);
        final long dispatchEpoch = request.begin(FiberDispatchRoute.DIRECT, ownerContext);
        if (resolveDirectDispatch(request, dispatchEpoch)) {
            return true;
        }
        try {
            fiber.requestRun();
        } catch (Throwable th) {
            request.abort(dispatchEpoch);
            throw th;
        }
        return false;
    }

    private int process(Fiber fiber, boolean isDirectMount, @Nullable OwnerContext ownerContext) {
        if (!isDirectMount && !fiber.beginProcessing()) {
            LOG.critical().$("fiber queue invariant failed [state=").$(fiber.getNotificationState()).I$();
            return PROCESS_TERMINATED;
        }
        boolean hasFiberOwnership = true;
        boolean isTerminated = false;
        Fiber.Outcome outcome = fiber.getOutcomeScratch();
        outcome.clear();
        try {
            if (fiber.getDispatchRequest() == null) {
                runMount(fiber, ownerContext);
            } else {
                if (isDirectMount && !prepareDirectDispatch(fiber, ownerContext)) {
                    return PROCESS_OWNED;
                }
                final FiberDispatchRequest request = requireDispatchRequest(fiber);
                final FiberDispatchTicket ticket = request.consume();
                runControlledMount(fiber, ownerContext, request, ticket);
            }
            if (fiber.isDone()) {
                fiber.takeOutcome(outcome);
                fiber.beginRetirement();
                fiber.markRetired();
                fiber.detachDispatchRequest();
                finishFiberRetirement(fiber);
                hasFiberOwnership = false;
                finalizeOutcome(outcome);
            } else if (fiber.getYieldReason() == Fiber.YIELD_WAIT) {
                fiber.publishWaiting();
            } else if (fiber.isDispatchYield()) {
                fiber.publishDispatchYield();
            } else {
                fiber.takeOutcome(outcome);
                final FiberDispatchContext context = fiber.getDispatchContextForDispatch();
                if (!fiber.transitionMountedToFree()) {
                    throw new IllegalStateException("fiber did not unmount to free");
                }
                if (outcome.type == Fiber.OUTCOME_PARKED) {
                    hasFiberOwnership = finalizePark(fiber, outcome.task, context);
                } else {
                    releaseFiber(fiber);
                    hasFiberOwnership = false;
                    finalizeOutcome(outcome);
                }
            }
            final Runnable hook = afterProcessForTesting;
            if (hook != null) {
                hook.run();
            }
        } catch (Throwable th) {
            LOG.critical().$("fiber driver failed [error=").$(th).I$();
            isTerminated = handleDriverFailure(fiber, outcome, hasFiberOwnership, th);
        } finally {
            outcome.clear();
            if (isTerminated) {
                try {
                    fiber.finishTerminatedProcessing();
                } catch (Throwable th) {
                    LOG.critical().$("fiber terminal notification finalization failed [error=").$(th).I$();
                }
            }
        }
        return isTerminated
                ? PROCESS_TERMINATED
                : hasFiberOwnership ? PROCESS_OWNED : PROCESS_RELEASED;
    }

    private void processSelected(
            Fiber fiber,
            @Nullable OwnerContext ownerContext
    ) {
        final int processResult = process(fiber, false, ownerContext);
        if (processResult != PROCESS_TERMINATED) {
            finishProcessingAfterUnmount(fiber, processResult == PROCESS_OWNED, ownerContext);
        }
    }

    private void publish(Fiber fiber, @Nullable OwnerContext ownerContext, FiberDispatchRoute route) {
        // Only the carrier that owns the shard may use its single-producer local queue; a grant
        // completed elsewhere carries the request's captured owner context and must go global.
        final boolean isOwnerPublication = ownerContext != null && ownerContext == currentOwnerContext();
        // An owner that publishes from its worker loop selects the work next. One that publishes from a mounted Fiber
        // keeps its carrier for as long as that Fiber runs, which only the Fiber decides.
        final boolean isOwnerFree = isOwnerPublication && !Fiber.isMounted();
        if (route.isLocalPublicationAllowed
                && isOwnerPublication
                && ownerContext.shard.ownerState.get() == Shard.ACTIVE
                && ownerContext.shard.localQueue.offer(fiber)) {
            incrementAfterCommit(localPublicationCount);
            // A free owner keeps a single queued Fiber for locality. Any other local Fiber is work a parked peer can
            // take now instead of when its park times out: one queued behind another, which the owner runs later,
            // and one that waits for the Fiber holding the owner's carrier.
            if (!isOwnerFree || ownerContext.shard.localQueue.depth() > 1) {
                wakeAfterCommit(NO_WORKER);
            }
            return;
        }
        runQueue.put(fiber);
        // An external publisher cannot service this runtime. A normal owner publication reaches
        // this branch only after its bounded local queue is unavailable, which is the structural
        // backlog signal that justifies adding one parked peer. Owner-generated cleanup is forced
        // global to preserve FIFO behind injected work; a free owner services it and must not pay
        // an eager-wake penalty, while an owner inside a Fiber cannot service it until that Fiber
        // leaves.
        if (!isOwnerFree || route.isLocalPublicationAllowed) {
            wakeAfterCommit(!isOwnerPublication && route.isLastMountPreferenceAllowed
                    ? fiber.getLastMountWorkerId()
                    : NO_WORKER);
        }
        if (isOwnerPublication && route.isLocalPublicationAllowed) {
            incrementAfterCommit(localFallbackPublicationCount);
        } else {
            incrementAfterCommit(globalPublicationCount);
        }
    }

    private LaunchResult record(LaunchResult result) {
        launchCounts.getQuick(result.ordinal()).increment();
        return result;
    }

    private void recordStolenSelection(Shard shard) {
        stolenSelectionCount.increment();
        if (shard.ownerState.get() == Shard.ORPHANED) {
            orphanedEntryRecoveryCount.increment();
        }
    }

    private void releaseFiber(Fiber fiber) {
        fiber.detachDispatchRequest();
        try {
            fiberPool.release(fiber);
        } catch (Throwable th) {
            onFiberPoolReleaseFailure(th);
        }
    }

    private void releaseReservation(Fiber fiber, long reservationEpoch, boolean hasTaskSlot, boolean control) {
        if (!fiberPool.releaseReservation(fiber, reservationEpoch)) {
            return;
        }
        if (hasTaskSlot) {
            try {
                releaseTaskSlot(control);
            } catch (Throwable th) {
                LOG.critical().$("fiber reservation task slot release failed [error=").$(th).I$();
            }
        }
    }

    private void releaseTaskSlot(boolean control) {
        final long delta = control ? CONTROL_SLOT : 1;
        final long previous = taskSlots.getAndAdd(-delta);
        if ((control ? previous >>> Integer.SIZE : (int) previous) == 0) {
            taskSlots.addAndGet(delta);
            throw new IllegalStateException("fiber runtime task slot underflow");
        }
        try {
            signalCapacity();
        } catch (Throwable th) {
            LOG.critical().$("fiber capacity signal failed [error=").$(th).I$();
        }
    }

    /**
     * Asks the dispatch session for an immediate grant. Returns true once the request holds a
     * ticket or a recorded failure, false when the session left it pending.
     */
    private boolean resolveDirectDispatch(FiberDispatchRequest request, long dispatchEpoch) {
        final FiberDispatchTicket ticket;
        try {
            assert dispatchSession != null;
            ticket = dispatchSession.tryDispatchDirect(request);
        } catch (Throwable th) {
            if (!request.grantFailure(dispatchEpoch, th, FAILED_DISPATCH_TICKET)) {
                throw new IllegalStateException("Fiber direct dispatch failure could not be recorded", th);
            }
            return true;
        }
        if (ticket == null) {
            request.markDirectPending(dispatchEpoch);
            return false;
        }
        if (!request.grantDirect(dispatchEpoch, ticket)) {
            throw new IllegalStateException("Fiber direct dispatch request was resolved concurrently");
        }
        return true;
    }

    private void runControlledMount(
            Fiber fiber,
            @Nullable OwnerContext ownerContext,
            FiberDispatchRequest request,
            FiberDispatchTicket ticket
    ) throws Throwable {
        final long dispatchEpoch = request.getDispatchEpoch();
        boolean wasMounted = false;
        Throwable mountFailure = null;
        try {
            request.validateForMount();
            ticket.onMount(request);
            final Throwable dispatchFailure = request.getDispatchFailure();
            if (dispatchFailure != null) {
                throw dispatchFailure;
            }
            beginMountOrThrow(fiber, ownerContext);
            wasMounted = true;
            fiber.installMountedDispatchTicket(ticket);
            fiber.runMounted();
        } catch (Throwable th) {
            mountFailure = th;
            throw th;
        } finally {
            FiberDispatchTicket settledTicket = ticket;
            long settledEpoch = dispatchEpoch;
            if (wasMounted) {
                mountedCount.decrement();
                settledTicket = fiber.getMountedDispatchTicket();
                settledEpoch = request.getDispatchEpoch();
                if (settledTicket != null) {
                    fiber.clearMountedDispatchTicket(settledTicket);
                }
            }
            Throwable cleanupFailure = null;
            try {
                MemoryTracker.detachResourceMemoryCurrentThread();
            } catch (Throwable th) {
                cleanupFailure = th;
            }
            if (settledTicket != null) {
                try {
                    settledTicket.onUnmount(request, wasMounted);
                } catch (Throwable th) {
                    cleanupFailure = Misc.foldCleanupFailure(cleanupFailure, th);
                }
                if (cleanupFailure == null && wasMounted
                        && fiber.isDispatchYield() && !fiber.isShutdownRequested()) {
                    // Publication is not safe until finishProcessing has handed off notification
                    // ownership. Keep only the completed ticket identity across that boundary.
                    fiber.setPendingDispatchTicket(settledTicket, settledEpoch);
                    try {
                        request.complete(settledEpoch, settledTicket);
                    } catch (Throwable th) {
                        cleanupFailure = th;
                    }
                } else {
                    cleanupFailure = completeUnmount(request, settledTicket, settledEpoch, wasMounted, cleanupFailure);
                }
            }
            if (cleanupFailure != null) {
                if (mountFailure != null) {
                    if (mountFailure != cleanupFailure) {
                        mountFailure.addSuppressed(cleanupFailure);
                    }
                } else {
                    throw cleanupFailure;
                }
            }
        }
    }

    private void runMount(Fiber fiber, @Nullable OwnerContext ownerContext) {
        beginMountOrThrow(fiber, ownerContext);
        try {
            fiber.runMounted();
        } finally {
            try {
                MemoryTracker.detachResourceMemoryCurrentThread();
            } finally {
                mountedCount.decrement();
            }
        }
    }

    private @Nullable Fiber selectBeforePark(Shard ownerShard) {
        Fiber fiber = runQueue.tryDequeue();
        if (fiber != null) {
            onOwnedSelection(ownerShard);
            globalSelectionCount.increment();
            return fiber;
        }
        fiber = ownerShard.localQueue.tryDequeue();
        if (fiber != null) {
            onOwnedSelection(ownerShard);
            localSelectionCount.increment();
            return fiber;
        }
        for (int i = 1; i < ownerWorkerCount; i++) {
            final Shard victim = nextVictim(ownerShard);
            fiber = victim.localQueue.tryDequeue();
            if (victim.ownerState.get() == Shard.ORPHANED) {
                clearOrphanIfEmpty(victim);
            }
            if (fiber != null) {
                onOwnedSelection(ownerShard);
                recordStolenSelection(victim);
                return fiber;
            }
        }
        return null;
    }

    private @Nullable Fiber selectDetached() {
        final Fiber globalFiber = runQueue.tryDequeue();
        if (globalFiber != null || ownerWorkerCount == 0) {
            if (globalFiber != null) {
                globalSelectionCount.increment();
            }
            return globalFiber;
        }
        final int start = Math.floorMod(detachedStealCursor.getAndIncrement(), ownerWorkerCount);
        for (int i = 0; i < ownerWorkerCount; i++) {
            final int workerId = (int) (((long) start + i) % ownerWorkerCount);
            final Shard shard = shards.getQuick(workerId);
            final Fiber fiber = shard.localQueue.tryDequeue();
            if (shard.ownerState.get() == Shard.ORPHANED) {
                clearOrphanIfEmpty(shard);
            }
            if (fiber != null) {
                recordStolenSelection(shard);
                return fiber;
            }
        }
        return null;
    }

    private @Nullable Fiber selectGlobal(Shard ownerShard) {
        final Fiber fiber = runQueue.tryDequeue();
        if (fiber != null) {
            ownerShard.isGlobalSelection = true;
            ownerShard.runNanosSinceGlobalProbe = 0;
            onOwnedSelection(ownerShard);
            globalSelectionCount.increment();
        }
        return fiber;
    }

    private @Nullable Fiber selectOwned(Shard ownerShard) {
        Fiber fiber;
        ownerShard.isGlobalSelection = false;
        if (ownerShard.globalProbeCountdown <= 0) {
            ownerShard.globalProbeCountdown = GLOBAL_PROBE_INTERVAL;
            ownerShard.runNanosSinceGlobalProbe = 0;
            fiber = selectGlobal(ownerShard);
            if (fiber != null) {
                return fiber;
            }
            ownerShard.globalRunNanos = 0;
        }
        if (ownerWorkerCount > 1 && orphanedCount.get() != 0) {
            fiber = tryDequeueAdvertisedOrphan(ownerShard);
            if (fiber != null) {
                onOwnedSelection(ownerShard);
                return fiber;
            }
        }
        fiber = ownerShard.localQueue.tryDequeue();
        if (fiber != null) {
            onOwnedSelection(ownerShard);
            localSelectionCount.increment();
            return fiber;
        }
        // Invariant: an empty local queue always checks the global queue. The scheduled probe
        // counts down only on successful selections, so a Worker whose Jobs stay busy and whose
        // local queue is empty would otherwise never select injected work.
        fiber = selectGlobal(ownerShard);
        if (fiber != null) {
            return fiber;
        }
        if (ownerWorkerCount > 1) {
            final Shard victim = nextVictim(ownerShard);
            fiber = victim.localQueue.tryDequeue();
            if (victim.ownerState.get() == Shard.ORPHANED) {
                clearOrphanIfEmpty(victim);
            }
            if (fiber != null) {
                onOwnedSelection(ownerShard);
                recordStolenSelection(victim);
                return fiber;
            }
        }
        return null;
    }

    private void admitGrantedTask(FiberDispatchRequest grant) {
        final FiberTask task = grant.getTask();
        assert task != null;
        admitTask(task, grant.getDispatchContext(), grant);
    }

    private void admitTask(FiberTask task, @Nullable FiberDispatchContext context, @Nullable FiberDispatchRequest grant) {
        final boolean control = task instanceof ControlTask;
        final Fiber fiber;
        try {
            fiber = tryReserveFiber(control);
        } catch (Throwable th) {
            notifyError(task, grant == null ? th : returnUnstartedGrant(grant, th));
            releaseAdmission();
            return;
        }
        if (fiber == null) {
            final Throwable failure = grant == null ? null : returnUnstartedGrant(grant, grant.getDispatchFailure());
            if (failure != null) {
                notifyError(task, failure);
                releaseAdmission();
            } else if (state != FiberRuntimeState.OPEN) {
                notifyAbandoned(task, true);
                releaseAdmission();
            } else {
                task.retryDispatchContext = context;
                (control ? waitingControlTasks : waitingTasks).add(task);
                notifyCapacityWait(task);
                if (state != FiberRuntimeState.OPEN || hasTaskCapacity(control)) {
                    retryWaitingTasks();
                }
            }
            return;
        }
        final long epoch = fiber.getReservationEpoch();
        if (grant != null) {
            fiber.attachDispatchRequest(grant);
        }
        try {
            fiber.stageAndRequestRun(task, epoch, context);
        } catch (Throwable th) {
            fiber.detachDispatchRequest();
            releaseReservation(fiber, epoch, true, control);
            throw th;
        }
        releaseAdmission();
    }

    private boolean canReserve(long slots, boolean control) {
        final int max = configuration.maxLiveFiberCount;
        return control ? (int) (slots >>> Integer.SIZE) < controlCapacity(max) : (int) slots < max;
    }

    // control slots come on top of the configured live-fiber limit, which stays the ordinary capacity
    private int controlCapacity(int maxLiveFiberCount) {
        return Math.min(ownerWorkerCount, Math.max(1, maxLiveFiberCount / 4));
    }

    private boolean hasTaskCapacity(boolean control) {
        return canReserve(taskSlots.get(), control) && fiberPool.hasAvailableFiber();
    }

    private void retryWaitingTasks() {
        if (waitingTasks.isEmpty() && waitingControlTasks.isEmpty() || capacitySignals.getAndIncrement() != 0) {
            return;
        }
        int signals = 1;
        do {
            retryWaitingTasks(waitingControlTasks, true);
            retryWaitingTasks(waitingTasks, false);
            signals = capacitySignals.addAndGet(-signals);
        } while (signals != 0);
    }

    private void retryWaitingTasks(FiberTaskQueue ready, boolean control) {
        while (!ready.isEmpty() && (state != FiberRuntimeState.OPEN || hasTaskCapacity(control))) {
            final FiberTask task = ready.poll();
            if (task != null) {
                final FiberDispatchContext context = task.retryDispatchContext;
                task.retryDispatchContext = null;
                if (state == FiberRuntimeState.OPEN) {
                    requestTaskDispatch(task, context);
                } else {
                    notifyAbandoned(task, true);
                    releaseAdmission();
                }
            }
        }
    }

    private @Nullable Throwable returnUnstartedGrant(FiberDispatchRequest request, @Nullable Throwable failure) {
        final long epoch = request.getDispatchEpoch();
        final FiberDispatchTicket ticket = request.consume();
        try {
            ticket.onUnmount(request, false);
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        return completeUnmount(request, ticket, epoch, false, failure);
    }

    private LaunchResult requestTaskDispatch(FiberTask task, @Nullable FiberDispatchContext context) {
        try {
            task.captureCancellationBinding();
            if (dispatchSession == null) {
                admitTask(task, context, null);
            } else {
                final FiberDispatchRequest request = task.dispatchRequest(this);
                final FiberDispatchRoute route = task instanceof ControlTask
                        ? FiberDispatchRoute.SHUTDOWN_CLEANUP
                        : FiberDispatchRoute.REQUEST_RUN;
                final long epoch = request.begin(route, currentOwnerContext(), task, context);
                submitDispatch(request, epoch);
            }
            return LaunchResult.LAUNCHED;
        } catch (Throwable th) {
            notifyError(task, th);
            releaseAdmission();
            return LaunchResult.TERMINAL;
        }
    }

    private void submitDispatch(FiberDispatchRequest request, long dispatchEpoch) {
        final Fiber fiber = request.getFiber();
        final long completedEpoch = fiber != null ? fiber.getPendingDispatchEpoch() : 0;
        final FiberDispatchTicket completedTicket = fiber != null ? fiber.takePendingDispatchTicket() : null;
        try {
            assert dispatchSession != null;
            if (completedTicket != null) {
                dispatchSession.completeDispatch(request, completedTicket, completedEpoch, true, true);
            } else {
                dispatchSession.requestDispatch(request);
            }
        } catch (Throwable th) {
            if (!request.grantFailureAndPublish(dispatchEpoch, th, FAILED_DISPATCH_TICKET)) {
                LOG.critical().$("Fiber dispatch controller failed after resolving request [error=").$(th).I$();
            }
        }
    }

    private void terminalError(FiberTask task, Throwable th) {
        completeError(task, th);
    }

    private void tryClose() {
        if (state != FiberRuntimeState.QUIESCING) {
            return;
        }
        if (!isPoolQuiesced) {
            advanceQuiesce();
        }
        if (state == FiberRuntimeState.QUIESCING
                && isPoolQuiesced
                && taskSlots.get() == 0
                && finalizerCount.get() == 0
                && !hasQueuedWork()
                && fiberPool.getCreatedCount() == fiberPool.getRetiredCount()
                && !fiberPool.hasInFlightWaitRegistrations()) {
            state = FiberRuntimeState.CLOSED;
            closedLatch.countDown();
        }
    }

    private @Nullable Fiber tryDequeueAdvertisedOrphan(Shard ownerShard) {
        int workerId = ownerShard.stealCursor;
        for (int i = 0; i < ownerWorkerCount; i++) {
            final int wordIndex = workerId >>> 6;
            final long bit = 1L << (workerId & 63);
            if ((Unsafe.arrayGetVolatile(orphanedWords, wordIndex) & bit) != 0) {
                ownerShard.stealCursor = workerId + 1 == ownerWorkerCount ? 0 : workerId + 1;
                final Shard orphanedShard = shards.getQuick(workerId);
                final Fiber fiber = orphanedShard.localQueue.tryDequeue();
                clearOrphanIfEmpty(orphanedShard);
                if (fiber != null) {
                    recordStolenSelection(orphanedShard);
                }
                return fiber;
            }
            if (++workerId == ownerWorkerCount) {
                workerId = 0;
            }
        }
        return null;
    }

    private Shard validateActiveOwner(OwnerContext ownerContext) {
        final Shard shard = validateOwner(ownerContext);
        if (shard.ownerState.get() != Shard.ACTIVE) {
            throw new IllegalStateException("Fiber owner shard is not active [workerId="
                    + shard.workerId + ", state=" + shard.ownerState.get() + ']');
        }
        return shard;
    }

    private void validateAttemptBudget(int attemptBudget) {
        if (attemptBudget < 1) {
            throw new IllegalArgumentException("attemptBudget must be positive");
        }
    }

    private Shard validateOwner(OwnerContext ownerContext) {
        if (ownerContext == null
                || ownerContext.runtime != this
                || ownerContext.workerId < 0
                || ownerContext.workerId >= ownerWorkerCount
                || ownerContexts.getQuick(ownerContext.workerId) != ownerContext
                || shards.getQuick(ownerContext.workerId) != ownerContext.shard) {
            throw new IllegalArgumentException("Fiber owner context does not belong to this runtime");
        }
        return ownerContext.shard;
    }

    private void wakeAfterCommit(int preferredWorkerId) {
        try {
            if (wakeSink.wakeOne(preferredWorkerId)) {
                incrementAfterCommit(wakeClaimCount);
            }
        } catch (RuntimeException | Error th) {
            try {
                LOG.error().$("Fiber Worker wake failed after queue commit [error=").$(th).I$();
            } catch (RuntimeException | Error ignored) {
                // The Fiber is already visible; logging cannot roll publication back.
            }
        }
    }

    private void wakeAllWorkers() {
        try {
            wakeSink.wakeAll();
        } catch (RuntimeException | Error th) {
            LOG.error().$("Fiber Worker wake-all failed [error=").$(th).I$();
        }
    }

    void abandonPendingSwitch(Fiber fiber, long dispatchEpoch) {
        if (!requireDispatchRequest(fiber).abort(dispatchEpoch)) {
            throw new IllegalStateException("pending Fiber dispatch switch could not be abandoned");
        }
    }

    boolean acquireAdmission() {
        while (true) {
            final long current = admission.get();
            if ((current & ADMISSION_OPEN) == 0) {
                return false;
            }
            if ((current & ADMISSION_PERMIT_MASK) == ADMISSION_PERMIT_MASK) {
                throw new IllegalStateException("fiber runtime admission overflow");
            }
            if (admission.compareAndSet(current, current + 1)) {
                return true;
            }
        }
    }

    void enqueue(Fiber fiber) {
        final OwnerContext ownerContext = currentOwnerContext();
        if (fiber.getDispatchRequest() != null) {
            final FiberDispatchRoute route = fiber.isShutdownRequested()
                    ? FiberDispatchRoute.SHUTDOWN_CLEANUP
                    : FiberDispatchRoute.REQUEST_RUN;
            final FiberDispatchRequest request = requireDispatchRequest(fiber);
            if (request.isGranted()) {
                publishAttachedGrant(request);
                return;
            }
            final long dispatchEpoch = request.begin(route, ownerContext);
            submitDispatch(request, dispatchEpoch);
            return;
        }
        if (fiber.isShutdownRequested() || fiber.getAssignedTask() instanceof ControlTask) {
            // Retirement and runtime-shutdown continuations are cleanup, not affinity work. Keep
            // them on the global queue so they do not jump ahead of older injected tasks through
            // owner-local priority, and do not reuse a stale last-mounter wake hint.
            publish(fiber, ownerContext, FiberDispatchRoute.SHUTDOWN_CLEANUP);
            return;
        }
        publish(fiber, ownerContext, FiberDispatchRoute.REQUEST_RUN);
    }

    void enqueueAfterProcessing(Fiber fiber, @Nullable OwnerContext ownerContext) {
        if (ownerContext != null) {
            validateOwner(ownerContext);
        }
        if (fiber.getDispatchRequest() != null) {
            final FiberDispatchRequest request = requireDispatchRequest(fiber);
            if (request.isGranted()) {
                publishAttachedGrant(request);
                return;
            }
            final long dispatchEpoch = request.getDispatchEpoch();
            if (request.getRoute() == FiberDispatchRoute.DIRECT_PENDING && request.isPending(dispatchEpoch)) {
                submitDispatch(request, dispatchEpoch);
                return;
            }
            final FiberDispatchRoute route = fiber.isShutdownRequested()
                    ? FiberDispatchRoute.SHUTDOWN_CLEANUP
                    : switch (fiber.getYieldReason()) {
                case Fiber.YIELD_DISPATCH -> FiberDispatchRoute.DISPATCH_YIELD;
                case Fiber.YIELD_PREEMPTED -> FiberDispatchRoute.PREEMPTED;
                default -> FiberDispatchRoute.POST_PROCESS_RESIGNAL;
            };
            final long nextDispatchEpoch = request.begin(route, ownerContext);
            submitDispatch(request, nextDispatchEpoch);
            return;
        }
        if (fiber.isShutdownRequested()) {
            publish(fiber, ownerContext, FiberDispatchRoute.SHUTDOWN_CLEANUP);
            return;
        }
        // A null explicit context is DETACHED, not an arbitrary external publisher, so it must not
        // reuse the Fiber's previous owner as a wake preference.
        publish(fiber, ownerContext, FiberDispatchRoute.POST_PROCESS_RESIGNAL);
    }

    // the most fibers the pool may hold: every ordinary slot plus every control slot
    int getFiberCapacity() {
        final int max = configuration.maxLiveFiberCount;
        return max + controlCapacity(max);
    }

    @Nullable
    FiberDispatchRequest newDispatchRequest(@Nullable Fiber fiber) {
        final FiberDispatchSession dispatchSession = this.dispatchSession;
        if (dispatchSession != null) {
            return new FiberDispatchRequest(fiber, this, dispatchSession.createRequestState());
        }
        return null;
    }

    void onFiberPoolReleaseFailure(Throwable th) {
        LOG.critical().$("fiber pool release failed [error=").$(th).I$();
    }

    void onInlineSuspendViolation(CharSequence pinnedReason) {
        inlineSuspendViolationCount.increment();
        if (isInlineSuspendViolationLogged.compareAndSet(false, true)) {
            LOG.critical().$("fiber suspension refused, carrier is pinned [reason=").$(pinnedReason).I$();
        }
    }

    @TestOnly
    void onReservationReleasedForTesting() {
        final Runnable hook = afterReservationReleaseForTesting;
        if (hook != null) {
            hook.run();
        }
    }

    void publishFailedGrantedDispatch(FiberDispatchRequest request) {
        if (request.getRuntime() != this) {
            throw new IllegalArgumentException("Fiber dispatch request does not belong to this runtime");
        }
        // The normal route or owner-local queue may be the reason publication failed. A terminal
        // dispatch therefore uses the runtime's global queue directly and bypasses publication
        // test hooks. The original ticket still mounts and unmounts, so controller accounting is
        // settled symmetrically before the Fiber reports the publication failure.
        if (request.getFiber() == null) {
            admitGrantedTask(request);
        } else {
            publish(request.getFiber(), null, FiberDispatchRoute.POST_PROCESS_RESIGNAL);
        }
    }

    void publishGrantedDispatch(FiberDispatchRequest request) {
        if (request.getRuntime() != this) {
            throw new IllegalArgumentException("Fiber dispatch request does not belong to this runtime");
        }
        if (request.getFiber() == null) {
            admitGrantedTask(request);
            return;
        }
        publishAttachedGrant(request);
    }

    private void publishAttachedGrant(FiberDispatchRequest request) {
        if (request.getDispatchFailure() != null) {
            publish(request.getFiber(), null, FiberDispatchRoute.POST_PROCESS_RESIGNAL);
            return;
        }
        final FiberDispatchRoute route = request.getRoute();
        if (route == null) {
            throw new IllegalStateException("Fiber dispatch request has no route");
        }
        if (route == FiberDispatchRoute.DIRECT) {
            throw new IllegalStateException("direct Fiber dispatch cannot be queued as a direct route");
        }
        final Runnable publicationHook = beforeGrantedDispatchPublicationForTesting;
        if (publicationHook != null) {
            publicationHook.run();
        }
        publish(request.getFiber(), request.getOwnerContext(), route);
    }

    void releaseAdmission() {
        final long value = admission.decrementAndGet();
        if ((value & ADMISSION_PERMIT_MASK) == ADMISSION_PERMIT_MASK) {
            // the open flag is the sign bit: an unrestored underflow would close admission for good
            admission.incrementAndGet();
            throw new IllegalStateException("fiber runtime admission underflow");
        }
    }

    void signalCapacity() {
        if (!waitingTasks.isEmpty() || !waitingControlTasks.isEmpty()) {
            if (Thread.holdsLock(fiberPool) || Thread.holdsLock(this)) {
                wakeAllWorkers();
            } else {
                retryWaitingTasks();
            }
        }
        if (state == FiberRuntimeState.OPEN) {
            capacityWaitQueue.fire();
            signalAvailableCapacity();
        }
    }

    // 0: switched in place; negative: no mounted ticket; otherwise the epoch left DIRECT_PENDING
    long trySwitchMountedDispatch(Fiber fiber) {
        final FiberDispatchTicket mountedTicket = fiber.getMountedDispatchTicket();
        if (dispatchSession == null || mountedTicket == null) {
            return -1;
        }
        final FiberDispatchRequest request = requireDispatchRequest(fiber);
        final long mountedEpoch = request.getDispatchEpoch();
        fiber.clearMountedDispatchTicket(mountedTicket);
        Throwable failure = null;
        try {
            MemoryTracker.publishResourceMemoryCurrentThread();
        } catch (Throwable th) {
            failure = th;
        }
        try {
            mountedTicket.onUnmount(request, true);
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        failure = completeUnmount(request, mountedTicket, mountedEpoch, true, failure);
        if (failure instanceof RuntimeException runtimeException) {
            throw runtimeException;
        }
        if (failure instanceof Error error) {
            throw error;
        }
        if (failure != null) {
            throw new IllegalStateException("Fiber dispatch completion failed", failure);
        }
        final long dispatchEpoch = request.begin(FiberDispatchRoute.DIRECT, currentOwnerContext());
        if (!resolveDirectDispatch(request, dispatchEpoch)) {
            return dispatchEpoch;
        }
        mountInPlace(fiber, request, dispatchEpoch);
        return 0;
    }

    private enum BindingRole {
        POOL_BOUND,
        STANDALONE_TEST
    }

    private static final class ControlTask extends FiberTask {
        private Runnable action;

        private ControlTask(Runnable action) {
            this.action = action;
        }

        @Override
        protected void onAbandoned() {
            runStep();
        }

        @Override
        protected void onError(Throwable failure) {
            if (action != null) {
                runStep();
            } else {
                LOG.error().$("Fiber control callback failed [error=").$(failure).I$();
            }
        }

        @Override
        protected boolean runStep() {
            final Runnable callback = action;
            action = null;
            callback.run();
            return true;
        }
    }

    private record Configuration(int maxLiveFiberCount, int maxRetainedFiberCount, int mountBudget) {
    }

    public final class HandoffGrant implements QuietCloseable {
        private final long epoch;
        private final FiberDispatchRequest request;
        private final Runnable wake;
        private boolean closed;
        private volatile boolean ready;
        private @Nullable TaskWaitRegistration shutdown;

        private HandoffGrant(FiberDispatchRequest request, long epoch, Runnable wake) {
            this.request = request;
            this.epoch = epoch;
            this.wake = wake;
        }

        @Override
        public void close() {
            Misc.free(shutdown);
            synchronized (this) {
                if (closed) {
                    return;
                }
                closed = true;
                if (!ready) {
                    if (request.abort(epoch)) {
                        releaseAdmission();
                    }
                    return;
                }
            }
            discard();
        }

        public boolean isReady() {
            return ready;
        }

        private void armShutdown() {
            shutdown = new TaskWaitRegistration((coordinator, token) -> coordinator.armEvent(token, shutdownWaitQueue));
            shutdown.arm(() -> {
                close();
                wake.run();
            });
        }

        private boolean attachTo(Fiber fiber) {
            Misc.free(shutdown);
            synchronized (this) {
                if (closed) {
                    return false;
                }
                assert ready;
                closed = true;
                request.handoffGrant = null;
                fiber.attachDispatchRequest(request);
            }
            releaseAdmission();
            return true;
        }

        private void discard() {
            final Throwable failure = returnUnstartedGrant(request, request.getDispatchFailure());
            releaseAdmission();
            if (failure != null) {
                LOG.error().$("unused handoff ticket failed [error=").$(failure).I$();
            }
        }

        void publish() {
            synchronized (this) {
                if (!closed) {
                    ready = true;
                    wake.run();
                    return;
                }
            }
            discard();
        }
    }

    public static final class OwnerContext {
        private final FiberRuntime runtime;
        private final Shard shard;
        private final int workerId;

        private OwnerContext(FiberRuntime runtime, int workerId, Shard shard) {
            this.runtime = runtime;
            this.workerId = workerId;
            this.shard = shard;
        }

        public int getWorkerId() {
            return workerId;
        }

        public boolean isOwnedBy(FiberRuntime runtime) {
            return this.runtime == runtime;
        }
    }

    private static final class Shard {
        private static final int ACTIVE = 1;
        private static final int ORPHANED = 2;
        private static final int STOPPED = 3;
        private static final int UNSTARTED = 0;
        private final FiberLocalRunQueue localQueue;
        private final AtomicInteger ownerState = new AtomicInteger(UNSTARTED);
        private final int workerId;
        private SuspensionScope.CarrierScope carrierScope;
        private int globalProbeCountdown;
        private long globalRunNanos;
        // whether the owner took the Fiber it runs from the global queue
        private boolean isGlobalSelection;
        private long runNanosSinceGlobalProbe;
        private int stealCursor;

        private Shard(int workerId, int capacity, int globalProbeCountdown, int stealCursor) {
            this.workerId = workerId;
            this.localQueue = new FiberLocalRunQueue(capacity);
            this.globalProbeCountdown = globalProbeCountdown;
            this.stealCursor = stealCursor;
        }
    }
}
