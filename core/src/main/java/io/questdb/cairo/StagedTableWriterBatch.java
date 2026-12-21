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
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Coordinates multi-table commits across {@link StagedTableWriter}s so every writer is acquired
 * and staged outside {@code roleSwitchReadLock} before any table accepts inside the lock.
 *
 * <p>Avoids partial commits on contention (e.g. ILP/HTTP retrying after table 1 committed) and
 * AB-BA deadlocks by acquiring in ascending {@code tableId} order and releasing all held writers
 * before waiting on a contended blocker.
 *
 * <p>Lifecycle per request (reusable via {@link #clear()}):
 * {@link #addPrepared} -> {@link #sortAndCheckDuplicates} -> {@link #acquireAndStage} ->
 * {@link #acceptAll} (under {@code roleSwitchReadLock}) -> {@link #finishAll} (in {@code finally},
 * outside {@code roleSwitchReadLock}).
 *
 * @param <T> caller tag attached to each writer (e.g. {@code WalTableUpdateDetails})
 */
public final class StagedTableWriterBatch<T> {
    private static final int STATE_ACCEPTED = 1;
    private static final int STATE_DROPPED = -1;
    private static final int STATE_PENDING = 0;

    private final IntList states = new IntList();
    private final ObjList<T> tags = new ObjList<>();
    private final ObjList<TableToken> tokens = new ObjList<>();
    private final ObjList<StagedTableWriter> writers = new ObjList<>();

    /**
     * Accepts all staged writers inside {@code roleSwitchReadLock}. Dropped tables are marked
     * {@code STATE_DROPPED} rather than evicted inline so {@code finishStagedCommit} still runs
     * outside the lock in {@link #finishAll}.
     */
    public boolean acceptAll(boolean ignoreDropped, @Nullable ObjList<T> droppedSink) {
        boolean acceptedAny = false;
        for (int i = 0, n = writers.size(); i < n; i++) {
            try {
                writers.getQuick(i).acceptAndPublishStagedCommit();
                states.setQuick(i, STATE_ACCEPTED);
                acceptedAny = true;
            } catch (CairoException ex) {
                if (ignoreDropped && ex.isTableDropped()) {
                    states.setQuick(i, STATE_DROPPED);
                    if (droppedSink != null) {
                        droppedSink.add(tags.getQuick(i));
                    }
                } else {
                    throw ex;
                }
            }
        }
        return acceptedAny;
    }

    /**
     * Acquires all exclusive writers (releasing any acquired ones before waiting on a blocker)
     * and stages every prepared commit outside {@code roleSwitchReadLock}. Evicts dropped tables
     * immediately when {@code ignoreDropped} is true.
     */
    public void acquireAndStage(CairoEngine engine, boolean ignoreDropped, @Nullable ObjList<T> droppedSink) {
        acquireAndStage(engine, ignoreDropped, droppedSink, false, null);
    }

    /**
     * Acquires all exclusive writers (releasing any acquired ones before waiting on a blocker)
     * and stages every prepared commit outside {@code roleSwitchReadLock}. Evicts dropped tables
     * immediately when {@code ignoreDropped} is true.
     *
     * @param pinCarrierThread   pins the carrier thread while awaiting contention so parked non-WAL
     *                           {@link TableWriter}s keep their owning OS thread identity
     * @param beforeAcquireCheck optional callback invoked before each acquire pass (e.g. to validate
     *                           co-committed WAL writers across retries)
     */
    public void acquireAndStage(
            CairoEngine engine,
            boolean ignoreDropped,
            @Nullable ObjList<T> droppedSink,
            boolean pinCarrierThread,
            @Nullable Runnable beforeAcquireCheck
    ) {
        final long deadline = System.nanoTime() + engine.getConfiguration().getWriterAsyncCommandMaxTimeout() * 1_000_000L;
        while (writers.size() > 0) {
            if (engine.isReadOnlyMode()) {
                throw CairoException.readOnlyAccess();
            }
            if (beforeAcquireCheck != null) {
                beforeAcquireCheck.run();
            }
            StagedTableWriter blocker = null;
            int acquiredCount = 0;
            boolean droppedOne = false;
            for (int i = 0, n = writers.size(); i < n; i++) {
                final StagedTableWriter dw = writers.getQuick(i);
                final boolean acquired;
                try {
                    acquired = dw.tryAcquireStagedPublication();
                } catch (CairoException ex) {
                    if (ignoreDropped && ex.isTableDropped()) {
                        for (int j = acquiredCount - 1; j >= 0; j--) {
                            writers.getQuick(j).releaseAcquiredStagedPublication();
                        }
                        evictDroppedAt(i, ex, droppedSink);
                        droppedOne = true;
                        break;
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
                writers.getQuick(i).releaseAcquiredStagedPublication();
            }
            try {
                awaitStagedPublicationRetry(blocker, deadline, pinCarrierThread);
            } catch (CairoException ex) {
                if (ignoreDropped && ex.isTableDropped()) {
                    final int idx = writers.indexOf(blocker);
                    if (idx >= 0) {
                        evictDroppedAt(idx, ex, droppedSink);
                        continue;
                    }
                }
                throw ex;
            }
        }
        for (int i = 0; i < writers.size(); ) {
            if (engine.isReadOnlyMode()) {
                throw CairoException.readOnlyAccess();
            }
            try {
                writers.getQuick(i).stagePreparedCommit();
                i++;
            } catch (CairoException ex) {
                if (ignoreDropped && ex.isTableDropped()) {
                    evictDroppedAt(i, ex, droppedSink);
                    continue;
                }
                throw ex;
            }
        }
    }

    public void addPrepared(StagedTableWriter writer, TableToken token, T tag) {
        writers.add(writer);
        tokens.add(token);
        tags.add(tag);
        states.add(STATE_PENDING);
    }

    public void clear() {
        writers.clear();
        tokens.clear();
        tags.clear();
        states.clear();
    }

    /**
     * Finalizes or rolls back every remaining writer in reverse order (must run outside
     * {@code roleSwitchReadLock}). Accepted and dropped entries receive {@code null} so an
     * unrelated failure on another table does not attach to or poison them.
     */
    public @Nullable Throwable finishAll(@Nullable Throwable primaryFailure) {
        Throwable cleanupFailure = null;
        for (int i = writers.size() - 1; i >= 0; i--) {
            final int state = states.getQuick(i);
            final Throwable writerFailure = (state == STATE_ACCEPTED || state == STATE_DROPPED) ? null : primaryFailure;
            try {
                writers.getQuick(i).finishStagedCommit(writerFailure);
            } catch (Throwable th) {
                cleanupFailure = chainThrowable(cleanupFailure, th);
            }
        }
        return cleanupFailure;
    }

    public T getTag(int index) {
        return tags.getQuick(index);
    }

    public boolean isAccepted(int index) {
        return states.getQuick(index) == STATE_ACCEPTED;
    }

    public int size() {
        return writers.size();
    }

    /**
     * Sorts by ascending {@code tableId} and rejects duplicate table IDs (e.g. rename alias).
     */
    public void sortAndCheckDuplicates() throws TableReferenceOutOfDateException {
        // Insertion sort avoids allocation; all entries are still STATE_PENDING.
        for (int i = 1, n = writers.size(); i < n; i++) {
            final StagedTableWriter dw = writers.getQuick(i);
            final TableToken tok = tokens.getQuick(i);
            final T tag = tags.getQuick(i);
            final int tableId = tok.getTableId();
            int j = i - 1;
            while (j >= 0 && tokens.getQuick(j).getTableId() > tableId) {
                writers.setQuick(j + 1, writers.getQuick(j));
                tokens.setQuick(j + 1, tokens.getQuick(j));
                tags.setQuick(j + 1, tags.getQuick(j));
                j--;
            }
            writers.setQuick(j + 1, dw);
            tokens.setQuick(j + 1, tok);
            tags.setQuick(j + 1, tag);
        }
        for (int i = 1, n = tokens.size(); i < n; i++) {
            if (tokens.getQuick(i).getTableId() == tokens.getQuick(i - 1).getTableId()) {
                throw TableReferenceOutOfDateException.of(tokens.getQuick(i));
            }
        }
    }

    private static void awaitStagedPublicationRetry(
            StagedTableWriter blocker,
            long deadlineNanos,
            boolean pinCarrierThread
    ) {
        if (!pinCarrierThread) {
            blocker.awaitStagedPublicationRetry(deadlineNanos);
            return;
        }
        // WriterPool checks owning OS thread id on close; prevent carrier migration while a non-WAL
        // TableWriter is parked alongside staged writers.
        final SuspensionScope.CarrierScope scope = SuspensionScope.scope();
        final SuspensionScope.Mode previousMode = SuspensionScope.enterBlocking(scope);
        try {
            blocker.awaitStagedPublicationRetry(deadlineNanos);
        } finally {
            SuspensionScope.restoreMode(scope, previousMode);
        }
    }

    private static Throwable chainThrowable(@Nullable Throwable primary, Throwable secondary) {
        if (primary == null) {
            return secondary;
        }
        if (secondary != null && secondary != primary) {
            primary.addSuppressed(secondary);
        }
        return primary;
    }

    private void evictDroppedAt(int index, Throwable cause, @Nullable ObjList<T> droppedSink) {
        final StagedTableWriter dw = writers.getQuick(index);
        final T tag = tags.getQuick(index);
        writers.remove(index);
        tokens.remove(index);
        tags.remove(index);
        states.removeIndex(index);
        if (droppedSink != null) {
            droppedSink.add(tag);
        }
        dw.finishStagedCommit(cause);
    }
}
