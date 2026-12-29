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

package io.questdb.cairo;

import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.locks.Lock;

/**
 * Coordinates multi-table commits across {@link StagedTableWriter}s so every writer is acquired
 * and staged outside {@code roleSwitchReadLock} before any table accepts inside the lock.
 *
 * <p>Avoids partial commits on contention (e.g. ILP/HTTP or QWP retrying after table 1 committed)
 * and AB-BA deadlocks by acquiring in ascending {@code tableId} order and releasing all held
 * writers before waiting on a contended blocker.
 *
 * <p>Lifecycle per request (reusable via {@link #clear()}): populate with {@link #addPrepared},
 * then call {@link #execute} with a reusable (non-capturing) {@link CommitCallback}.
 *
 * @param <T> caller tag attached to each writer (e.g. {@code WalTableUpdateDetails})
 */
public final class StagedTableWriterBatch<T> {
    private final ObjList<Entry<T>> entries = new ObjList<>();
    private boolean acceptedAny;
    private int count;

    public static @Nullable Throwable chainThrowable(@Nullable Throwable primary, @Nullable Throwable secondary) {
        if (primary == null) {
            return secondary;
        }
        if (secondary == null || secondary == primary) {
            return primary;
        }
        final Throwable winner = secondary instanceof Error && !(primary instanceof Error) ? secondary : primary;
        final Throwable loser = winner == primary ? secondary : primary;
        if (findThrowable(winner, loser, 256) != -1) {
            final int reverse = findThrowable(loser, winner, 256);
            if (reverse == -1 && (!(winner instanceof Error) || loser instanceof Error)) {
                return loser;
            }
            if (reverse >= 0) {
                winner.addSuppressed(loser);
            }
        }
        return winner;
    }

    public @Nullable Throwable abortPrepared(@Nullable Throwable failure) {
        final Throwable cleanupFailure = finishAll(failure);
        clear();
        return chainThrowable(failure, cleanupFailure);
    }

    public void addPrepared(StagedTableWriter writer, TableToken token, T tag) {
        final Entry<T> entry;
        if (count < entries.size()) {
            entry = entries.getQuick(count);
        } else {
            entry = new Entry<>();
            entries.add(entry);
        }
        entry.writer = writer;
        entry.token = token;
        entry.tag = tag;
        entry.state = EntryState.PENDING;
        count++;
    }

    public void clear() {
        for (int i = 0; i < count; i++) {
            entries.getQuick(i).clear();
        }
        count = 0;
        acceptedAny = false;
    }

    /**
     * Executes the full multi-table commit protocol:
     * <ol>
     *     <li>If staged writers were added: sort by ascending {@code tableId}, reject duplicates,
     *     and acquire + stage every writer outside {@code roleSwitchReadLock}.</li>
     *     <li>If every staged writer was evicted as dropped, run
     *     {@link CommitCallback#onAllStagedDropped()} without taking a batch-wide role lock.</li>
     *     <li>Otherwise take {@code roleSwitchReadLock}, re-check {@link CairoEngine#isReadOnlyMode()},
     *     commit non-staged writers via {@link CommitCallback#commitNonStagedUnderFence()}, and
     *     accept all staged writers.</li>
     *     <li>In {@code finally} (outside {@code roleSwitchReadLock}), finalize or roll back every
     *     staged writer in reverse order, run {@link CommitCallback#afterFinish}, and clear.</li>
     * </ol>
     */
    public void execute(
            CairoEngine engine,
            boolean ignoreDropped,
            @Nullable ObjList<T> droppedSink,
            boolean pinCarrierThread,
            CommitCallback<T> callback
    ) throws Throwable {
        final boolean hadStaged = count > 0;
        Throwable primaryFailure = null;
        try {
            if (hadStaged) {
                sortAndCheckDuplicates();
                acquireAndStage(engine, ignoreDropped, droppedSink, pinCarrierThread, callback);
                if (count == 0) {
                    callback.onAllStagedDropped();
                    return;
                }
            }
            final Lock roleLock = engine.getRoleSwitchReadLock();
            roleLock.lock();
            try {
                if (engine.isReadOnlyMode()) {
                    throw CairoException.readOnlyAccess();
                }
                callback.commitNonStagedUnderFence();
                if (count > 0) {
                    acceptAll(ignoreDropped, droppedSink);
                }
            } finally {
                roleLock.unlock();
            }
        } catch (Throwable th) {
            primaryFailure = th;
        } finally {
            Throwable cleanupFailure = finishAll(primaryFailure);
            try {
                cleanupFailure = chainThrowable(cleanupFailure, callback.afterFinish(this, primaryFailure));
            } catch (Throwable th) {
                cleanupFailure = chainThrowable(cleanupFailure, th);
            }
            clear();
            if (cleanupFailure != null) {
                primaryFailure = chainThrowable(primaryFailure, cleanupFailure);
            }
        }
        if (primaryFailure != null) {
            throw primaryFailure;
        }
    }

    public T getTag(int index) {
        return entries.getQuick(index).tag;
    }

    public boolean hasAcceptedAny() {
        return acceptedAny;
    }

    public boolean isAccepted(int index) {
        return entries.getQuick(index).state == EntryState.ACCEPTED;
    }

    public int size() {
        return count;
    }

    private static int findThrowable(@Nullable Throwable node, Throwable target, int budget) {
        if (node == null) return budget;
        if (node == target) return -1;
        if (budget <= 0) return -2;
        int remaining = findThrowable(node.getCause(), target, budget - 1);
        if (remaining >= 0) {
            final Throwable[] suppressed = node.getSuppressed();
            for (int i = 0, n = suppressed.length; remaining >= 0 && i < n; i++) {
                remaining = findThrowable(suppressed[i], target, remaining);
            }
        }
        return remaining;
    }

    private static <T> void recordDropped(@Nullable ObjList<T> droppedSink, T tag) {
        if (droppedSink != null) {
            droppedSink.add(tag);
        }
    }

    /**
     * Accepts all staged writers inside {@code roleSwitchReadLock}. Dropped tables are marked
     * {@link EntryState#DROPPED} rather than evicted inline so {@code finishStagedCommit} still
     * runs outside the lock in {@link #finishAll}.
     */
    private void acceptAll(boolean ignoreDropped, @Nullable ObjList<T> droppedSink) {
        for (int i = 0; i < count; i++) {
            final Entry<T> entry = entries.getQuick(i);
            try {
                entry.writer.acceptAndPublishStagedCommit();
                entry.state = EntryState.ACCEPTED;
                acceptedAny = true;
            } catch (CairoException ex) {
                if (!entry.writer.hasAcceptedStagedCommit() && ex.isTableDropped()) {
                    recordDropped(droppedSink, entry.tag);
                    if (ignoreDropped) {
                        entry.state = EntryState.DROPPED;
                        continue;
                    }
                }
                throw ex;
            } finally {
                if (entry.state == EntryState.PENDING && entry.writer.hasAcceptedStagedCommit()) {
                    acceptedAny = true;
                }
            }
        }
    }

    private void acquireAll(
            CairoEngine engine,
            boolean ignoreDropped,
            @Nullable ObjList<T> droppedSink,
            CommitCallback<T> callback
    ) {
        final long deadline = System.nanoTime() + engine.getConfiguration().getWriterAsyncCommandMaxTimeout() * 1_000_000L;
        while (count > 0) {
            if (engine.isReadOnlyMode()) {
                throw CairoException.readOnlyAccess();
            }
            callback.beforeAcquirePass();
            StagedTableWriter blocker = null;
            int acquiredCount = 0;
            boolean droppedOne = false;
            for (int i = 0; i < count; i++) {
                final StagedTableWriter dw = entries.getQuick(i).writer;
                final boolean acquired;
                try {
                    acquired = dw.tryAcquireStagedPublication();
                } catch (CairoException ex) {
                    if (ex.isTableDropped()) {
                        if (ignoreDropped) {
                            for (int j = acquiredCount - 1; j >= 0; j--) {
                                entries.getQuick(j).writer.releaseAcquiredStagedPublication();
                            }
                            evictDroppedAt(i, ex, droppedSink);
                            droppedOne = true;
                            break;
                        }
                        recordDropped(droppedSink, entries.getQuick(i).tag);
                    }
                    throw ex;
                }
                if (!acquired) {
                    blocker = dw;
                    break;
                }
                acquiredCount = i + 1;
            }
            if (droppedOne) {
                continue;
            }
            if (blocker == null) {
                break;
            }
            // Release every acquired exclusive writer before waiting so no TableWriter is held across waits.
            for (int i = acquiredCount - 1; i >= 0; i--) {
                entries.getQuick(i).writer.releaseAcquiredStagedPublication();
            }
            try {
                blocker.awaitStagedPublicationRetry(deadline);
            } catch (CairoException ex) {
                if (ex.isTableDropped()) {
                    final int idx = indexOfWriter(blocker);
                    if (idx >= 0) {
                        if (ignoreDropped) {
                            evictDroppedAt(idx, ex, droppedSink);
                            continue;
                        }
                        recordDropped(droppedSink, entries.getQuick(idx).tag);
                    }
                }
                throw ex;
            }
        }
    }

    /**
     * Acquires all exclusive writers (releasing any acquired ones before waiting on a blocker)
     * and stages every prepared commit outside {@code roleSwitchReadLock}. Evicts dropped tables
     * immediately when {@code ignoreDropped} is true.
     */
    private void acquireAndStage(
            CairoEngine engine,
            boolean ignoreDropped,
            @Nullable ObjList<T> droppedSink,
            boolean pinCarrierThread,
            CommitCallback<T> callback
    ) {
        if (pinCarrierThread) {
            // WriterPool checks owning OS thread id on close; prevent carrier migration while a non-WAL
            // TableWriter is parked alongside staged writers.
            final SuspensionScope.CarrierScope scope = SuspensionScope.scope();
            final SuspensionScope.Mode previousMode = SuspensionScope.enterBlocking(scope);
            try {
                acquireAll(engine, ignoreDropped, droppedSink, callback);
            } finally {
                SuspensionScope.restoreMode(scope, previousMode);
            }
        } else {
            acquireAll(engine, ignoreDropped, droppedSink, callback);
        }
        for (int i = 0; i < count; ) {
            if (engine.isReadOnlyMode()) {
                throw CairoException.readOnlyAccess();
            }
            try {
                entries.getQuick(i).writer.stagePreparedCommit();
                i++;
            } catch (CairoException ex) {
                if (ex.isTableDropped()) {
                    if (ignoreDropped) {
                        evictDroppedAt(i, ex, droppedSink);
                        continue;
                    }
                    recordDropped(droppedSink, entries.getQuick(i).tag);
                }
                throw ex;
            }
        }
    }

    private void evictDroppedAt(int index, Throwable cause, @Nullable ObjList<T> droppedSink) {
        final Entry<T> evicted = entries.getQuick(index);
        final StagedTableWriter dw = evicted.writer;
        final T tag = evicted.tag;
        evicted.clear();
        for (int i = index + 1; i < count; i++) {
            entries.setQuick(i - 1, entries.getQuick(i));
        }
        count--;
        entries.setQuick(count, evicted);
        recordDropped(droppedSink, tag);
        dw.finishStagedCommit(cause);
    }

    /**
     * Finalizes or rolls back every remaining writer in reverse order (must run outside
     * {@code roleSwitchReadLock}). Accepted and dropped entries receive {@code null} so an
     * unrelated failure on another table does not attach to or poison them.
     */
    private @Nullable Throwable finishAll(@Nullable Throwable primaryFailure) {
        Throwable cleanupFailure = null;
        for (int i = count - 1; i >= 0; i--) {
            final Entry<T> entry = entries.getQuick(i);
            final Throwable writerFailure = (entry.state == EntryState.ACCEPTED || entry.state == EntryState.DROPPED)
                    ? null
                    : primaryFailure;
            try {
                entry.writer.finishStagedCommit(writerFailure);
            } catch (Throwable th) {
                cleanupFailure = chainThrowable(cleanupFailure, th);
            }
        }
        return cleanupFailure;
    }

    private int indexOfWriter(StagedTableWriter writer) {
        for (int i = 0; i < count; i++) {
            if (entries.getQuick(i).writer == writer) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Sorts by ascending {@code tableId} and rejects duplicate table IDs (e.g. rename alias).
     */
    private void sortAndCheckDuplicates() throws TableReferenceOutOfDateException {
        // Insertion sort avoids allocation; all entries are still EntryState.PENDING.
        for (int i = 1; i < count; i++) {
            final Entry<T> entry = entries.getQuick(i);
            final int tableId = entry.token.getTableId();
            int j = i - 1;
            while (j >= 0 && entries.getQuick(j).token.getTableId() > tableId) {
                entries.setQuick(j + 1, entries.getQuick(j));
                j--;
            }
            entries.setQuick(j + 1, entry);
        }
        for (int i = 1; i < count; i++) {
            if (entries.getQuick(i).token.getTableId() == entries.getQuick(i - 1).token.getTableId()) {
                throw TableReferenceOutOfDateException.of(entries.getQuick(i).token);
            }
        }
    }

    public interface CommitCallback<T> {
        default @Nullable Throwable afterFinish(StagedTableWriterBatch<T> batch, @Nullable Throwable primaryFailure) {
            return null;
        }

        default void beforeAcquirePass() {
        }

        void commitNonStagedUnderFence() throws Throwable;

        default void onAllStagedDropped() throws Throwable {
        }
    }

    private enum EntryState {
        ACCEPTED,
        DROPPED,
        PENDING
    }

    private static final class Entry<T> {
        EntryState state = EntryState.PENDING;
        T tag;
        TableToken token;
        StagedTableWriter writer;

        void clear() {
            writer = null;
            token = null;
            tag = null;
            state = EntryState.PENDING;
        }
    }
}
