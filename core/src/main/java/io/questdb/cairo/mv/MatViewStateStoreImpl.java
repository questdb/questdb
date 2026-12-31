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

package io.questdb.cairo.mv;

import io.questdb.Telemetry;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableToken;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.mp.ConcurrentQueue;
import io.questdb.mp.Queue;
import io.questdb.std.CarrierLocal;
import io.questdb.std.ConcurrentHashMap;
import io.questdb.std.FiberLocal;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.tasks.TelemetryMatViewTask;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

public class MatViewStateStoreImpl implements MatViewStateStore {
    private static final FiberLocal<MatViewTimerTask> tlTimerTask = new FiberLocal<>(MatViewTimerTask::new);
    // Not final: LogFactory.enableGuaranteedLogging() swaps in a logger that never drops a line, so a
    // test can assert a line the async log would drop when its ring is full.
    @SuppressWarnings("FieldMayBeFinal")
    private static Log LOG = LogFactory.getLog(MatViewStateStoreImpl.class);
    private final Function<CharSequence, AtomicLong> createLastNotifiedTxn;
    private final Function<CharSequence, AtomicLong> createLastTruncateTxn;
    private final CairoEngine engine;
    private final AtomicBoolean isPendingTaskReenqueueRequested = new AtomicBoolean();
    private final AtomicBoolean isPendingTaskReenqueueRunning = new AtomicBoolean();
    // Table name to last notified base table txn.
    // Flips to negative value once a refresh message is processed. Long.MIN_VALUE stands for "just invalidated" state.
    // The goal is to avoid sending excessive incremental refresh messages to the underlying queue.
    // Note: this map is grow-only, i.e. keys are never removed.
    private final ConcurrentHashMap<AtomicLong> lastNotifiedTxnByTableName = new ConcurrentHashMap<>(false);
    // Base table directory name to the seqTxn of the last TRUNCATE the WAL apply job applied to it. The directory
    // name tells a base dropped and re-created under the same name from the original. Kept only for tables some
    // view used as its base, see notifyBaseTableTruncate(), and removed when the table drops or REBASE WAL moves it to
    // another directory, see removeViewState().
    private final ConcurrentHashMap<AtomicLong> lastTruncateTxnByTableDirName = new ConcurrentHashMap<>();
    private final MicrosecondClock microsecondClock;
    private final ConcurrentHashMap<MatViewState> stateByTableDirName = new ConcurrentHashMap<>();
    private final CarrierLocal<MatViewRefreshTask> taskHolder = new CarrierLocal<>(MatViewRefreshTask::new);
    private final ConcurrentQueue<MatViewRefreshTask> taskQueue = ConcurrentQueue.createConcurrentQueue(MatViewRefreshTask::new);
    private final Telemetry<TelemetryMatViewTask> telemetry;
    private final MatViewTelemetryFacade telemetryFacade;
    private final Queue<MatViewTimerTask> timerTaskQueue;
    @TestOnly
    private volatile Runnable onPendingTaskReenqueueScanForTesting;
    @TestOnly
    private volatile Runnable onTaskQueueAppendForTesting;

    public MatViewStateStoreImpl(CairoEngine engine) {
        this.engine = engine;
        this.telemetry = engine.getTelemetryMatView();
        this.telemetryFacade = telemetry.isEnabled()
                ? this::storeMatViewTelemetry
                : (event, tableToken, baseTableTxn, errorMessage, latencyUs) -> { /* no-op */ };
        this.timerTaskQueue = engine.getMatViewTimerQueue();
        this.microsecondClock = engine.getConfiguration().getMicrosecondClock();
        this.createLastNotifiedTxn = name -> new AtomicLong();
        this.createLastTruncateTxn = name -> new AtomicLong(-1);
    }

    // kept public for tests
    public static boolean notifyBaseTableCommit(AtomicLong lastNotifiedBaseTableTxn, long seqTxn) {
        long lastNotified;
        boolean retry;
        do {
            lastNotified = lastNotifiedBaseTableTxn.get();
            retry = Math.abs(lastNotified) < seqTxn && !lastNotifiedBaseTableTxn.compareAndSet(lastNotified, seqTxn);
        } while (retry);
        // The job is allowed to send a notification once incremental refresh finishes.
        return lastNotified <= 0;
    }

    // kept public for tests
    public static boolean notifyOnBaseTableRefreshed(AtomicLong lastNotifiedTxn, long seqTxn) {
        // Flip the sign bit in the last notified base table txn number.
        lastNotifiedTxn.compareAndSet(seqTxn, -seqTxn);
        long lastNotified = lastNotifiedTxn.get();
        // No need to notify if the view was just invalidated or there is no newer txn.
        return lastNotified != Long.MIN_VALUE && lastNotified != -seqTxn;
    }

    // kept public for tests
    @Override
    public MatViewState addViewState(MatViewDefinition viewDefinition) {
        final TableToken viewToken = viewDefinition.getMatViewToken();
        final MatViewState state = new MatViewState(viewDefinition, telemetryFacade);

        final MatViewState prevState = stateByTableDirName.putIfAbsent(viewToken.getDirName(), state);
        // WAL table directories are unique, so we don't expect previous value
        if (prevState != null) {
            Misc.free(state);
            throw CairoException.critical(0).put("materialized view state already exists [dir=").put(viewToken.getDirName());
        }

        lastNotifiedTxnByTableName.computeIfAbsent(viewDefinition.getBaseTableName(), createLastNotifiedTxn);

        // Publish a timer creation task. Every view owns the refresh intervals update timer, which keeps the backlog
        // of an invalid view, see MatViewBacklog; the other timers depend on the refresh type and period.
        final MatViewTimerTask timerTask = tlTimerTask.get();
        timerTaskQueue.enqueue(timerTask.ofAdd(viewToken));

        return state;
    }

    @TestOnly
    public void clear() {
        close();
        isPendingTaskReenqueueRequested.set(false);
        isPendingTaskReenqueueRunning.set(false);
        onPendingTaskReenqueueScanForTesting = null;
        onTaskQueueAppendForTesting = null;
        taskQueue.clear();
        lastNotifiedTxnByTableName.clear();
        lastTruncateTxnByTableDirName.clear();
    }

    @Override
    public void close() {
        // Idempotent across SEQUENTIAL closes: a promote unwind frees a private, never-installed
        // store, and engine teardown later frees whatever delegate is installed; clearing the map
        // after the free loop makes any second (sequential) close a no-op instead of a double-free.
        // This method is not synchronized -- concurrent double-close is not a supported reach.
        for (MatViewState state : stateByTableDirName.values()) {
            Misc.free(state);
        }
        stateByTableDirName.clear();
    }

    @Override
    public void createViewState(MatViewDefinition viewDefinition) {
        addViewState(viewDefinition).init();
    }

    @Override
    public void enqueueAddRefreshRange(
            TableToken matViewToken,
            TableToken baseTableToken,
            long rangeFrom,
            long rangeTo,
            long baseTableTxn
    ) {
        final MatViewState state = stateByTableDirName.get(matViewToken.getDirName());
        if (state == null || state.isDropped()) {
            logDroppedRequest(matViewToken, state, MatViewRefreshTask.getRefreshOperationName(MatViewRefreshTask.ADD_REFRESH_RANGE));
            return;
        }
        final MatViewRefreshTask task = taskHolder.get();
        task.clear();
        task.matViewToken = matViewToken;
        task.baseTableToken = baseTableToken;
        task.baseTableTxn = baseTableTxn;
        task.operation = MatViewRefreshTask.ADD_REFRESH_RANGE;
        task.rangeFrom = rangeFrom;
        task.rangeTo = rangeTo;
        runTaskQueueAppendSeamForTesting();
        taskQueue.enqueue(task);
    }

    @Override
    public void enqueueFullRefresh(TableToken matViewToken) {
        enqueueFullRefresh(matViewToken, null);
    }

    @Override
    public void enqueueFullRefresh(TableToken matViewToken, @Nullable Object fullRefreshOwner) {
        final MatViewState state = stateByTableDirName.get(matViewToken.getDirName());
        if (state == null || state.isDropped()) {
            logDroppedRequest(matViewToken, state, MatViewRefreshTask.getRefreshOperationName(MatViewRefreshTask.FULL_REFRESH));
            return;
        }
        try {
            enqueueMatViewTask(
                    matViewToken,
                    null,
                    MatViewRefreshTask.FULL_REFRESH,
                    null,
                    null,
                    Numbers.LONG_NULL,
                    false,
                    fullRefreshOwner,
                    Numbers.LONG_NULL,
                    Numbers.LONG_NULL
            );
        } catch (Throwable th) {
            if (fullRefreshOwner != null) {
                requestPendingFullRefreshReenqueue(state);
            }
            throw th;
        }
    }

    @Override
    public void enqueueIncrementalRefresh(TableToken matViewToken) {
        enqueueTaskIfStateExists(matViewToken, MatViewRefreshTask.INCREMENTAL_REFRESH, null);
    }

    @Override
    public void enqueueInvalidate(TableToken matViewToken, String invalidationReason) {
        enqueueInvalidate0(matViewToken, invalidationReason, null, Numbers.LONG_NULL, true);
    }

    @Override
    public void enqueueInvalidate(
            TableToken matViewToken,
            String invalidationReason,
            @Nullable TableToken invalidationBaseTableToken,
            long invalidationBaseTxn,
            boolean isInvalidationForced
    ) {
        if (invalidationBaseTableToken == null
                && invalidationBaseTxn == Numbers.LONG_NULL
                && isInvalidationForced) {
            // Preserve the established two-argument extension point for direct/unknown invalidations.
            enqueueInvalidate(matViewToken, invalidationReason);
            return;
        }
        enqueueInvalidate0(
                matViewToken,
                invalidationReason,
                invalidationBaseTableToken,
                invalidationBaseTxn,
                isInvalidationForced
        );
    }

    @Override
    public void enqueueInvalidateDependentViews(TableToken baseTableToken, String invalidationReason) {
        enqueueMatViewTask(
                null,
                baseTableToken,
                MatViewRefreshTask.INVALIDATE,
                invalidationReason,
                null,
                Numbers.LONG_NULL,
                false,
                null,
                Numbers.LONG_NULL,
                Numbers.LONG_NULL
        );
    }

    @Override
    public void enqueueRangeRefresh(TableToken matViewToken, long rangeFrom, long rangeTo) {
        enqueueTaskIfStateExists(matViewToken, MatViewRefreshTask.RANGE_REFRESH, null, rangeFrom, rangeTo);
    }

    public void enqueueTaskIfStateExists(
            TableToken matViewToken,
            int operation,
            String invalidationReason,
            long rangeFrom,
            long rangeTo
    ) {
        final MatViewState state = stateByTableDirName.get(matViewToken.getDirName());
        if (state == null || state.isDropped()) {
            logDroppedRequest(matViewToken, state, MatViewRefreshTask.getRefreshOperationName(operation));
            return;
        }
        enqueueMatViewTask(
                matViewToken,
                null,
                operation,
                invalidationReason,
                null,
                Numbers.LONG_NULL,
                false,
                null,
                rangeFrom,
                rangeTo
        );
    }

    @Override
    public void enqueueUpdateRefreshIntervals(TableToken matViewToken) {
        enqueueTaskIfStateExists(matViewToken, MatViewRefreshTask.UPDATE_REFRESH_INTERVALS, null);
    }

    @Override
    public long getLastBaseTableTruncateTxn(TableToken baseTableToken) {
        final AtomicLong lastTruncateTxn = lastTruncateTxnByTableDirName.get(baseTableToken.getDirName());
        return lastTruncateTxn != null ? lastTruncateTxn.get() : -1;
    }

    @TestOnly
    public int getLastBaseTableTruncateRecordCount() {
        return lastTruncateTxnByTableDirName.size();
    }

    @TestOnly
    public Queue<MatViewRefreshTask> getTaskQueue() {
        return taskQueue;
    }

    @Override
    public MatViewState getViewState(TableToken matViewToken) {
        final MatViewState state = stateByTableDirName.get(matViewToken.getDirName());
        if (state != null) {
            if (state.isDropped()) {
                // Housekeeping
                stateByTableDirName.remove(matViewToken.getDirName(), state);
            }
            return state;
        }
        return null;
    }

    @Override
    public boolean isRefreshQueueEmpty() {
        return !taskQueue.hasAvailable();
    }

    @Override
    public void notifyBaseInvalidated(TableToken baseTableToken) {
        final AtomicLong lastNotifiedTxn = lastNotifiedTxnByTableName.get(baseTableToken.getTableName());
        if (lastNotifiedTxn != null) {
            lastNotifiedTxn.set(Long.MIN_VALUE);
        }
    }

    @Override
    public void notifyBaseRefreshed(MatViewRefreshTask task, long seqTxn) {
        final AtomicLong lastNotifiedTxn = lastNotifiedTxnByTableName.get(task.baseTableToken.getTableName());
        if (lastNotifiedTxn != null && notifyOnBaseTableRefreshed(lastNotifiedTxn, seqTxn)) {
            // While refreshing more txn were committed. Refresh will need to re-run.
            task.refreshTriggerTimestamp = microsecondClock.getTicks();
            taskQueue.enqueue(task);
        }
    }

    @Override
    public void notifyBaseTableCommit(MatViewRefreshTask task, long seqTxn) {
        final TableToken baseTableToken = task.baseTableToken;
        final AtomicLong lastNotifiedBaseTableTxn = lastNotifiedTxnByTableName.get(baseTableToken.getTableName());
        task.refreshTriggerTimestamp = microsecondClock.getTicks();
        // Always notify refresh job in case of mat view invalidation or full refresh.
        if (task.operation != MatViewRefreshTask.INCREMENTAL_REFRESH) {
            taskQueue.enqueue(task);
            LOG.debug().$("notified [baseTable=").$(baseTableToken)
                    .$(", op=").$(MatViewRefreshTask.getRefreshOperationName(task.operation))
                    .I$();
        } else if (lastNotifiedBaseTableTxn != null) {
            // For incremental refresh we check if we haven't already notified on the given txn.
            if (notifyBaseTableCommit(lastNotifiedBaseTableTxn, seqTxn)) {
                taskQueue.enqueue(task);
                LOG.debug().$("notified [baseTable=").$(baseTableToken)
                        .$(", op=incremental_refresh")
                        .I$();
            } else {
                LOG.debug().$("no need to notify to refresh job [baseTable=").$(baseTableToken).I$();
            }
        }
    }

    @Override
    public void notifyBaseTableTruncate(TableToken baseTableToken, long seqTxn) {
        if (lastNotifiedTxnByTableName.get(baseTableToken.getTableName()) == null) {
            // No view has used a table of this name as its base since the store was built, so no range of an
            // older operation on this table is queued.
            return;
        }
        final AtomicLong lastTruncateTxn = lastTruncateTxnByTableDirName.computeIfAbsent(baseTableToken.getDirName(), createLastTruncateTxn);
        // The WAL apply job applies a table's transactions one at a time, under the table's writer, in seqTxn order,
        // so the record only grows; a truncate applied again after a failed attempt keeps its seqTxn.
        if (seqTxn > lastTruncateTxn.get()) {
            lastTruncateTxn.set(seqTxn);
        }
        // The table drops after the registry marks it dropped, see CairoEngine.dropTableOrViewOrMatView(). A TRUNCATE
        // that the WAL apply job applies while the table drops can record it after the drop removed the record, so
        // the record goes again once the table is gone.
        if (engine.isTableDropped(baseTableToken)) {
            lastTruncateTxnByTableDirName.remove(baseTableToken.getDirName(), lastTruncateTxn);
        }
    }

    @Override
    public void notifyRefreshRetry(TableToken matViewToken, long retryAfterMicros) {
        final MatViewTimerTask timerTask = tlTimerTask.get();
        timerTaskQueue.enqueue(timerTask.ofRetry(matViewToken, retryAfterMicros));
    }

    @Override
    public void reenqueueFailedPendingTasks() {
        if (!isPendingTaskReenqueueRequested.get()
                || !isPendingTaskReenqueueRunning.compareAndSet(false, true)) {
            return;
        }

        try {
            // A failure that races this scan sets the signal again. Never clear it at the end.
            isPendingTaskReenqueueRequested.set(false);
            runPendingTaskReenqueueScanSeamForTesting();
            for (MatViewState state : stateByTableDirName.values()) {
                int remainingFlags = state.claimPendingTaskRetryFlags();
                if (remainingFlags == 0 || state.isDropped() || state.isClosed()) {
                    continue;
                }

                try {
                    final TableToken matViewToken = state.getViewDefinition().getMatViewToken();
                    if (engine.isTableFrozenReadOnly(matViewToken)) {
                        continue;
                    }
                    final Object pendingMarker = state.getPendingInvalidationMarker();
                    if ((remainingFlags & MatViewState.PENDING_TASK_RETRY_INVALIDATION) != 0) {
                        final String reason = state.getPendingInvalidationReason(pendingMarker);
                        if (reason != null && !state.isInvalid()) {
                            enqueueInvalidate(
                                    matViewToken,
                                    reason,
                                    state.getPendingInvalidationBaseTableToken(pendingMarker),
                                    state.getPendingInvalidationBaseTxn(pendingMarker),
                                    state.isPendingInvalidationForced(pendingMarker)
                            );
                        }
                        remainingFlags &= ~MatViewState.PENDING_TASK_RETRY_INVALIDATION;
                    }
                    if ((remainingFlags & MatViewState.PENDING_TASK_RETRY_FULL_REFRESH) != 0) {
                        final Object fullRefreshOwner = state.getPendingFullRefreshOwner(pendingMarker);
                        if (fullRefreshOwner != null) {
                            enqueueFullRefresh(matViewToken, fullRefreshOwner);
                        }
                        remainingFlags &= ~MatViewState.PENDING_TASK_RETRY_FULL_REFRESH;
                    }
                    if ((remainingFlags & MatViewState.PENDING_TASK_RETRY_INCREMENTAL_REFRESH) != 0) {
                        enqueueIncrementalRefresh(matViewToken);
                        remainingFlags &= ~MatViewState.PENDING_TASK_RETRY_INCREMENTAL_REFRESH;
                    }
                } catch (Throwable th) {
                    if (remainingFlags != 0) {
                        state.requestPendingTaskRetry(remainingFlags);
                    }
                    isPendingTaskReenqueueRequested.set(true);
                    throw th;
                }
            }
        } catch (Throwable th) {
            // The state collection view and iterator may allocate before any per-state flags are
            // claimed. Keep the store-wide driver armed for every failure in the scan, including
            // failures outside the per-state enqueue block.
            isPendingTaskReenqueueRequested.set(true);
            throw th;
        } finally {
            isPendingTaskReenqueueRunning.set(false);
        }
    }

    @Override
    public void reenqueuePendingOnResume(TableToken matViewToken) {
        // Mirror isViewWriteSuspended: with suspended writes allowed by config, the redelivered
        // task can complete, so a bare isWalApplySuspended check would park deliverable work.
        if (engine.isTableFrozenReadOnly(matViewToken)) {
            return;
        }
        if (engine.isWalApplySuspended(matViewToken) && engine.getConfiguration().isWalApplySuspendedWriteDenied()) {
            return;
        }

        final MatViewState state = getViewState(matViewToken);
        if (state == null || state.isDropped()) {
            return;
        }

        // The wake of the refreshes that deferred on a pending definition and the redelivery of the marker's facets are
        // each attempted even if the other throws, as the wakes of a lock holder's release are. Each records a retry
        // for whatever it could not deliver before it throws, and the marker's failure carries the wake's as a
        // suppressed exception.
        Throwable deferredRefreshWakeFailure = null;
        try {
            wakeDeferredDefinitionRefresh(matViewToken, state);
        } catch (Throwable th) {
            deferredRefreshWakeFailure = th;
            throw th;
        } finally {
            try {
                redeliverPendingMarker(matViewToken, state);
            } catch (Throwable th) {
                if (deferredRefreshWakeFailure != null && deferredRefreshWakeFailure != th) {
                    th.addSuppressed(deferredRefreshWakeFailure);
                }
                throw th;
            }
        }
    }

    @Override
    public void reenqueueRefreshTask(MatViewRefreshTask task) {
        try {
            runTaskQueueAppendSeamForTesting();
            taskQueue.enqueue(task);
        } catch (Throwable th) {
            if (task.matViewToken != null) {
                final MatViewState state = getViewState(task.matViewToken);
                if (state != null) {
                    if (task.operation == MatViewRefreshTask.FULL_REFRESH && task.fullRefreshOwner != null) {
                        requestPendingFullRefreshReenqueue(state);
                    } else if (task.operation == MatViewRefreshTask.INVALIDATE) {
                        requestPendingInvalidationReenqueue(state);
                    } else if (task.operation == MatViewRefreshTask.INCREMENTAL_REFRESH) {
                        // A lock holder's release enqueues one incremental refresh for every refresh
                        // that lost the lock during its hold, so losing this task loses all of them.
                        requestPendingIncrementalRefreshReenqueue(state);
                    }
                }
            }
            throw th;
        }
    }

    @Override
    public void removeViewState(TableToken matViewToken) {
        // The engine calls this for every dropped WAL table, and for the old directory of every table REBASE WAL moves.
        // No view refreshes from a dropped base or from a base's old directory, so the base's TRUNCATE record goes
        // too, and the records do not pile up over the drops, re-creates and rebases of a base.
        lastTruncateTxnByTableDirName.remove(matViewToken.getDirName());
        final MatViewState state = stateByTableDirName.remove(matViewToken.getDirName());
        if (state != null) {
            state.markAsDropped();
            state.tryCloseIfDropped();
            // Make sure to remove all timers associated with the mat view.
            final MatViewTimerTask timerTask = tlTimerTask.get();
            timerTaskQueue.enqueue(timerTask.ofRemove(matViewToken));
        }
    }

    @Override
    public void requestPendingFullRefreshReenqueue(MatViewState viewState) {
        viewState.requestPendingTaskRetry(MatViewState.PENDING_TASK_RETRY_FULL_REFRESH);
        isPendingTaskReenqueueRequested.set(true);
    }

    @Override
    public void requestPendingIncrementalRefreshReenqueue(MatViewState viewState) {
        viewState.requestPendingTaskRetry(MatViewState.PENDING_TASK_RETRY_INCREMENTAL_REFRESH);
        isPendingTaskReenqueueRequested.set(true);
    }

    @Override
    public void requestPendingInvalidationReenqueue(MatViewState viewState) {
        viewState.requestPendingTaskRetry(MatViewState.PENDING_TASK_RETRY_INVALIDATION);
        isPendingTaskReenqueueRequested.set(true);
    }

    /**
     * Test seam: runs once at the start of each {@code reenqueueFailedPendingTasks} scan, after the
     * store-wide retry signal clears but before it iterates the per-view states. Tests use it to race a
     * new retry request against an in-flight scan.
     * Persistent: fires on every pass until reset.
     */
    @TestOnly
    public void setOnPendingTaskReenqueueScanForTesting(Runnable onPendingTaskReenqueueScanForTesting) {
        this.onPendingTaskReenqueueScanForTesting = onPendingTaskReenqueueScanForTesting;
    }

    /**
     * Test seam: runs immediately before every append to the private refresh task queue -- both the
     * shared {@code enqueueMatViewTask} tail and {@code reenqueueRefreshTask}'s direct append. A
     * throwing seam stands in for a queue-growth allocation failure, driving the real recovery
     * catches that no wrapper can reach.
     * Persistent: fires on every append until reset.
     */
    @TestOnly
    public void setOnTaskQueueAppendForTesting(Runnable onTaskQueueAppendForTesting) {
        this.onTaskQueueAppendForTesting = onTaskQueueAppendForTesting;
    }

    @Override
    public void syncViewDefinition(
            @NotNull TableToken matViewToken,
            @NotNull MatViewState state,
            @NotNull MatViewDefinition expected,
            @NotNull MatViewDefinition updated
    ) {
        // Register the base table before publishing the definition via CAS so no thread observing
        // state.getViewDefinition() == updated can see a missing base-table notification entry.
        lastNotifiedTxnByTableName.computeIfAbsent(updated.getBaseTableName(), createLastNotifiedTxn);
        if (state.compareAndSetViewDefinition(expected, updated)) {
            final long sqlDefinitionSeqTxn = updated.getSqlDefinitionSeqTxn();
            if (sqlDefinitionSeqTxn >= 0) {
                state.recordAppliedColumnMappingDefinition(sqlDefinitionSeqTxn);
            }
            final MatViewTimerTask timerTask = tlTimerTask.get();
            timerTaskQueue.enqueue(timerTask.ofUpdate(matViewToken));
        }
    }

    @Override
    public boolean tryDequeueRefreshTask(MatViewRefreshTask task) {
        return taskQueue.tryDequeue(task);
    }

    @Override
    public void updateViewDefinition(@NotNull TableToken matViewToken, @NotNull MatViewDefinition newDefinition) {
        final MatViewState state = stateByTableDirName.get(matViewToken.getDirName());
        if (state == null) {
            // ALTER MATERIALIZED VIEW ... SET REFRESH has already reported success to the client by
            // now, and the new definition is on disk, but with no state there is nothing to publish
            // a timer task against, so nothing will ever schedule the view. Say so.
            LOG.info().$("materialized view state not found, timers not registered [view=").$(matViewToken).I$();
            return;
        }
        // ALTER MATERIALIZED VIEW ... WITH BASE moves the view to another base table, whose commits have to reach the
        // refresh job: an IMMEDIATE view on a base without other views would never refresh otherwise.
        lastNotifiedTxnByTableName.computeIfAbsent(newDefinition.getBaseTableName(), createLastNotifiedTxn);
        final long sqlDefinitionSeqTxn = newDefinition.getSqlDefinitionSeqTxn();
        if (sqlDefinitionSeqTxn >= 0) {
            state.recordAppliedColumnMappingDefinition(sqlDefinitionSeqTxn);
        }
        state.setViewDefinition(newDefinition);
        // Make sure to recreate all timers associated with the mat view.
        final MatViewTimerTask timerTask = tlTimerTask.get();
        timerTaskQueue.enqueue(timerTask.ofUpdate(matViewToken));
    }

    private void enqueueInvalidate0(
            TableToken matViewToken,
            String invalidationReason,
            @Nullable TableToken invalidationBaseTableToken,
            long invalidationBaseTxn,
            boolean isInvalidationForced
    ) {
        final MatViewState state = stateByTableDirName.get(matViewToken.getDirName());
        if (state == null || state.isDropped()) {
            logDroppedRequest(matViewToken, state, MatViewRefreshTask.getRefreshOperationName(MatViewRefreshTask.INVALIDATE));
            return;
        }
        try {
            enqueueMatViewTask(
                    matViewToken,
                    null,
                    MatViewRefreshTask.INVALIDATE,
                    invalidationReason,
                    invalidationBaseTableToken,
                    invalidationBaseTxn,
                    isInvalidationForced,
                    null,
                    Numbers.LONG_NULL,
                    Numbers.LONG_NULL
            );
        } catch (Throwable th) {
            requestPendingInvalidationReenqueue(state);
            throw th;
        }
    }

    private void enqueueMatViewTask(
            @Nullable TableToken matViewToken,
            @Nullable TableToken baseTableToken,
            int operation,
            String invalidationReason,
            @Nullable TableToken invalidationBaseTableToken,
            long invalidationBaseTxn,
            boolean isInvalidationForced,
            Object fullRefreshOwner,
            long rangeFrom,
            long rangeTo
    ) {
        final MatViewRefreshTask task = taskHolder.get();
        task.clear();
        task.matViewToken = matViewToken;
        task.baseTableToken = baseTableToken;
        task.fullRefreshOwner = fullRefreshOwner;
        task.invalidationBaseTableToken = invalidationBaseTableToken;
        task.invalidationBaseTxn = invalidationBaseTxn;
        task.invalidationReason = invalidationReason;
        task.isInvalidationForced = isInvalidationForced;
        task.operation = operation;
        task.rangeFrom = rangeFrom;
        task.rangeTo = rangeTo;
        if (MatViewRefreshTask.isRefreshOperation(operation)) {
            task.refreshTriggerTimestamp = microsecondClock.getTicks();
        }
        runTaskQueueAppendSeamForTesting();
        taskQueue.enqueue(task);
    }

    private void enqueueTaskIfStateExists(TableToken matViewToken, int operation, String invalidationReason) {
        enqueueTaskIfStateExists(matViewToken, operation, invalidationReason, Numbers.LONG_NULL, Numbers.LONG_NULL);
    }

    /**
     * Reports a refresh-related request the store had nowhere to put. A missing state gets an INFO
     * line: the caller -- REFRESH MATERIALIZED VIEW, a base table commit, a timer firing -- has
     * already reported success, and the request goes no further, which no other surface reveals. A
     * dropped state gets a DEBUG line instead: the view is on its way out, the drop is what makes
     * this correct, and the caller may repeat until the view leaves the dependency graph.
     */
    private void logDroppedRequest(TableToken matViewToken, @Nullable MatViewState state, CharSequence operationName) {
        if (state == null) {
            LOG.info().$("materialized view state not found, request dropped [view=").$(matViewToken)
                    .$(", op=").$(operationName)
                    .I$();
        } else {
            LOG.debug().$("materialized view is dropped, request dropped [view=").$(matViewToken)
                    .$(", op=").$(operationName)
                    .I$();
        }
    }

    // Re-publishes the facets of the view's pending marker: a retained invalidation of a valid view, and a full refresh
    // owner.
    private void redeliverPendingMarker(TableToken matViewToken, MatViewState state) {
        final Object pendingMarker = state.getPendingInvalidationMarker();
        if (pendingMarker == null) {
            return;
        }

        final String pendingInvalidationReason = state.getPendingInvalidationReason(pendingMarker);
        if (pendingInvalidationReason != null && !state.isInvalid()) {
            enqueueInvalidate(
                    matViewToken,
                    pendingInvalidationReason,
                    state.getPendingInvalidationBaseTableToken(pendingMarker),
                    state.getPendingInvalidationBaseTxn(pendingMarker),
                    state.isPendingInvalidationForced(pendingMarker)
            );
        }
        final Object fullRefreshOwner = state.getPendingFullRefreshOwner(pendingMarker);
        if (fullRefreshOwner != null) {
            enqueueFullRefresh(matViewToken, fullRefreshOwner);
        }
    }

    private void runPendingTaskReenqueueScanSeamForTesting() {
        final Runnable seam = onPendingTaskReenqueueScanForTesting;
        if (seam != null) {
            seam.run();
        }
    }

    private void runTaskQueueAppendSeamForTesting() {
        final Runnable seam = onTaskQueueAppendForTesting;
        if (seam != null) {
            seam.run();
        }
    }

    private void storeMatViewTelemetry(short event, TableToken tableToken, long baseTableTxn, CharSequence errorMessage, long latencyUs) {
        TelemetryMatViewTask.store(telemetry, event, tableToken.getTableId(), baseTableTxn, errorMessage, latencyUs);
    }

    // Enqueues one incremental refresh for the refreshes that deferred on a pending definition, once its event is
    // applied or skipped, see MatViewState.claimDeferredDefinitionRefresh(). On a failed enqueue the request goes to
    // the refresh job's retry scan, which delivers the refresh from there, so the wake logs a queue growth failure
    // (OutOfMemoryError) and does not rethrow it. Any other throwable is a defect, and the wake rethrows it.
    private void wakeDeferredDefinitionRefresh(TableToken matViewToken, MatViewState state) {
        final boolean wokeDefinition = state.claimDeferredDefinitionRefresh();
        final boolean wokeWal = state.claimDeferredRefreshWal();
        if (!wokeDefinition && !wokeWal) {
            return;
        }
        if (wokeDefinition) {
            LOG.info().$("materialized view definition is no longer pending, waking deferred refresh [view=").$(matViewToken).I$();
        } else {
            LOG.info().$("materialized view WAL is applied, waking deferred refresh [view=").$(matViewToken).I$();
        }
        try {
            enqueueIncrementalRefresh(matViewToken);
        } catch (Throwable th) {
            requestPendingIncrementalRefreshReenqueue(state);
            if (!(th instanceof OutOfMemoryError)) {
                throw th;
            }
            LOG.error().$("could not enqueue deferred incremental refresh, the retry scan delivers it [view=").$(matViewToken)
                    .$(", ex=").$(th)
                    .I$();
        }
    }
}
