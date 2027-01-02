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

import org.jetbrains.annotations.Nullable;

/**
 * Optional two-phase publication contract for multi-writer tables (such as Delta tables)
 * that acquire exclusive table ownership and stage payloads outside the role-switch read lock
 * before accepting inside a short role-switch fence.
 */
public interface StagedTableWriter {
    /**
     * Prepares the writer's open transaction outside any exclusive table writer or role-switch
     * lock and returns the current table token, or {@code null} when the writer has no pending
     * uncommitted rows and is not in a failed state.
     */
    @Nullable TableToken prepareForStagedCommit();

    /**
     * Non-blocking attempt to acquire exclusive publication ownership and pass any admission gate
     * (such as Run pressure) without holding the role-switch lock.
     *
     * @return {@code true} if exclusive publication ownership was acquired, {@code false} if contended
     */
    boolean tryAcquireStagedPublication();

    /**
     * Non-blocking attempt to acquire exclusive publication ownership; when
     * {@code bypassWaitingCommands} is {@code true}, the commit does not yield behind waiting
     * DDL commands (used by mixed non-WAL + Delta transactions that already hold a non-WAL writer).
     */
    default boolean tryAcquireStagedPublication(boolean bypassWaitingCommands) {
        return tryAcquireStagedPublication();
    }

    /**
     * Releases an acquired (but not yet staged) exclusive publication handle without discarding
     * the prepared transaction.
     */
    void releaseAcquiredStagedPublication();

    /**
     * Waits (cooperatively parking when running on a mounted fiber) outside all exclusive writers
     * and role locks for contention or Run pressure on this table to clear, up to {@code deadlineNanos}.
     * Throws {@link EntryUnavailableException} when {@code deadlineNanos} expires or
     * {@link CairoException} when the engine becomes read-only.
     */
    void awaitStagedPublicationRetry(long deadlineNanos);

    /**
     * Waits outside all exclusive writers and role locks for contention or Run pressure to clear;
     * when {@code bypassWaitingCommands} is {@code true}, parks only for an active writer or Run
     * pressure without yielding behind waiting DDL commands.
     */
    default void awaitStagedPublicationRetry(long deadlineNanos, boolean bypassWaitingCommands) {
        awaitStagedPublicationRetry(deadlineNanos);
    }

    /**
     * Stages the prepared transaction under the held exclusive writer (outside the role-switch
     * read lock), running recovery, symbol binding, transaction reservation, payload writes/syncs,
     * and event log append while checking {@code engine.isReadOnlyMode()} between phases.
     */
    void stagePreparedCommit();

    /**
     * Accepts the staged transaction in the sequencer and publishes {@code _txn} while the caller
     * holds {@link CairoEngine#getRoleSwitchReadLock()} and has verified {@code !engine.isReadOnlyMode()}.
     */
    void acceptAndPublishStagedCommit();

    /**
     * Returns whether the current staged commit crossed sequencer acceptance before any throw.
     */
    default boolean hasAcceptedStagedCommit() {
        return false;
    }

    /**
     * Finalizes a staged commit outside the role-switch read lock: clears committed buffers and
     * refreshes metadata on success, or rolls back staged payloads, symbol tails, and sequencer
     * reservations on failure, and always releases the exclusive table writer.
     */
    void finishStagedCommit(@Nullable Throwable failure);
}
