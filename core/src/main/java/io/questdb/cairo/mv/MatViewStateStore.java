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

import io.questdb.cairo.TableToken;
import io.questdb.std.Mutable;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * Mat view state store serves {@link MatViewRefreshJob} synchronization and coordination needs.
 * It holds per-view states and a task queue.
 * <p>
 * The actual implementation may be no-op in case of disabled mat views or read-only replica.
 * Due to this, outside the refresh job the state should be accessed by reading the _mv.s file
 * instead of accessing the store - see {@link MatViewStateReader}.
 */
public interface MatViewStateStore extends QuietCloseable, Mutable {

    // Only creates the view state, no refresh initiated, no telemetry event logged.
    MatViewState addViewState(MatViewDefinition viewDefinition);

    // Called by WAL apply job once it committed a batch that attached partitions to the base table or rewrote
    // its rows with UPDATE. Queues the changed range, [rangeFrom, rangeTo] inclusive, for the view's
    // refresh-interval cache. baseTableTxn is the seqTxn of the newest such operation in the batch.
    void enqueueAddRefreshRange(
            TableToken matViewToken,
            TableToken baseTableToken,
            long rangeFrom,
            long rangeTo,
            long baseTableTxn
    );

    @TestOnly
    @Override
    void clear();

    // Creates the view state and logs telemetry event.
    void createViewState(MatViewDefinition viewDefinition);

    void enqueueFullRefresh(TableToken matViewToken);

    void enqueueFullRefresh(TableToken matViewToken, @Nullable Object fullRefreshOwner);

    void enqueueIncrementalRefresh(TableToken matViewToken);

    void enqueueInvalidate(TableToken matViewToken, String invalidationReason);

    void enqueueInvalidate(
            TableToken matViewToken,
            String invalidationReason,
            @Nullable TableToken invalidationBaseTableToken,
            long invalidationBaseTxn,
            boolean isInvalidationForced
    );

    void enqueueInvalidateDependentViews(TableToken baseTableToken, String invalidationReason);

    void enqueueRangeRefresh(TableToken matViewToken, long rangeFrom, long rangeTo);

    // Used to cache WAL txn intervals for manual and timer mat views.
    // That's to let WalPurgeJob make progress.
    void enqueueUpdateRefreshIntervals(TableToken matViewToken);

    // Returns the seqTxn of the last TRUNCATE that WAL apply job applied to the base table, or -1 when it applied
    // none since the store was built. In memory only.
    long getLastBaseTableTruncateTxn(TableToken baseTableToken);

    @Nullable
    MatViewState getViewState(TableToken matViewToken);

    // Called by the refresh job when its batch bound trips, to decide whether the pass reports
    // work left without dequeueing anything. Moment-in-time, like a failed tryDequeueRefreshTask:
    // a task may arrive right after a true.
    boolean isRefreshQueueEmpty();

    // Called by refresh job once it invalidated dependent mat views.
    void notifyBaseInvalidated(TableToken baseTableToken);

    // Called by refresh job once it incrementally refreshed dependent mat views.
    void notifyBaseRefreshed(MatViewRefreshTask task, long seqTxn);

    // Called by WAL apply job once it applied transaction(s) to the base table
    // and wants to send refresh job an incremental refresh message.
    void notifyBaseTableCommit(MatViewRefreshTask task, long seqTxn);

    // Called by WAL apply job before it applies a TRUNCATE to the base table, so that a range queued by
    // enqueueAddRefreshRange() for an older operation never outlives the truncate.
    void notifyBaseTableTruncate(TableToken baseTableToken, long seqTxn);

    // Called by refresh job once it deferred a refresh after a transient "table busy" error.
    // Wakes up the timer job at the given deadline to re-drive the deferred refresh.
    void notifyRefreshRetry(TableToken matViewToken, long retryAfterMicros);

    // Re-publishes marker facets whose previous queue publication failed.
    void reenqueueFailedPendingTasks();

    // Called after RESUME WAL succeeds, and by the WAL apply job at the end of each apply batch of the view and as soon as
    // it applied or skipped a definition event of the view. Wakes the refreshes that deferred on a pending definition
    // once it no longer waits, and re-publishes retained invalidation and full-refresh intent that a suspended view, or
    // one whose WAL was not applied, could not process.
    void reenqueuePendingOnResume(TableToken matViewToken);

    // Re-publishes a dequeued task verbatim so the refresh job can put one back when the
    // suspend gate is observed set after the dequeue (the promote window), letting the task
    // run after writes open instead of being refused and dropped.
    void reenqueueRefreshTask(MatViewRefreshTask task);

    void removeViewState(TableToken matViewToken);

    // Records allocation-free recovery intent after a marker-bearing queue publication fails.
    void requestPendingFullRefreshReenqueue(MatViewState viewState);

    // Records allocation-free recovery intent after a lock holder fails to publish the incremental
    // refresh that lost the view lock during its hold.
    void requestPendingIncrementalRefreshReenqueue(MatViewState viewState);

    void requestPendingInvalidationReenqueue(MatViewState viewState);

    default void syncViewDefinition(
            @NotNull TableToken matViewToken,
            @NotNull MatViewState state,
            @NotNull MatViewDefinition expected,
            @NotNull MatViewDefinition updated
    ) {
        if (state.compareAndSetViewDefinition(expected, updated)) {
            updateViewDefinition(matViewToken, updated);
        }
    }

    boolean tryDequeueRefreshTask(MatViewRefreshTask task);

    void updateViewDefinition(@NotNull TableToken matViewToken, @NotNull MatViewDefinition newDefinition);
}
