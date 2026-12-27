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

import io.questdb.cairo.sql.TableRecordMetadata;
import io.questdb.griffin.engine.ops.AlterOperation;
import io.questdb.griffin.engine.ops.UpdateOperation;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.io.Closeable;
import java.util.concurrent.locks.Lock;

public interface TableWriterAPI extends Closeable {

    void addColumn(@NotNull CharSequence columnName, int columnType, @Nullable SecurityContext securityContext);

    /**
     * Adds new column to table, which can be either empty or can have data already. When existing columns
     * already have data this function will create ".top" file in addition to column files. ".top" file contains
     * size of partition at the moment of column creation. It must be used to accurately position inside new
     * column when either appending or reading.
     * <p>
     * <b>Failures</b>
     * Adding new column can fail in many situations. None of the failures affect integrity of data that is already in
     * the table but can leave instance of TableWriter in inconsistent state. When this happens function will throw CairoError.
     * Calling code must close TableWriter instance and open another when problems are rectified. Those problems would be
     * either with disk or memory or both.
     * <p>
     * Whenever function throws CairoException application code can continue using TableWriter instance and may attempt to
     * add columns again.
     * <p>
     * <b>Transactions</b>
     * <p>
     * Pending transaction will be committed before function attempts to add column. Even when function is unsuccessful it may
     * still have committed transaction.
     *
     * @param columnName              of column either ASCII or UTF8 encoded.
     * @param columnType              {@link ColumnType}
     * @param symbolCapacity          when column columnType is SYMBOL this parameter specifies approximate capacity for symbol map.
     *                                It should be equal to number of unique symbol values stored in the table and getting this
     *                                value badly wrong will cause performance degradation. Must be power of 2
     * @param symbolCacheFlag         when set to true, symbol values will be cached on Java heap.
     * @param indexType               column index type, see {@link IndexType}
     * @param indexValueBlockCapacity approximation of number of rows for single index key, must be power of 2
     * @param isSequential            unused, should be false
     * @param securityContext         security context of the caller
     */
    void addColumn(
            CharSequence columnName,
            int columnType,
            int symbolCapacity,
            boolean symbolCacheFlag,
            byte indexType,
            int indexValueBlockCapacity,
            boolean isSequential,
            @Nullable SecurityContext securityContext);

    long apply(AlterOperation alterOp, boolean contextAllowsAnyStructureChanges) throws AlterTableContextException;

    /**
     * Applies the UPDATE, or, for a WAL table, records it for every node to apply. The caller runs
     * {@link UpdateOperation#validate()} before this call: the WAL writer records the statement without evaluating
     * it, so an error the statement's bind values raise would otherwise surface only when the WAL applies it.
     */
    long apply(UpdateOperation operation);

    /**
     * Waits outside a shared role-switch fence for any table-level barrier required before
     * executing a fenced operation (such as draining a write buffer or waiting for an
     * exclusive table writer before a DDL command).
     */
    default void awaitPublicationReady() {
    }

    @Override
    void close();

    void commit();

    /**
     * Commits ingress data while excluding a role change. Writers that wait for a
     * mode transition must perform that wait before acquiring the role fence.
     */
    default void commitWithRoleFence(CairoEngine engine, boolean withLag) {
        // Cheap early-out: if the node is already read-only before we attempt to acquire the lock, skip the
        // lock acquire entirely. This is NOT the authoritative refusal -- the in-lock re-check below is.
        if (engine.isReadOnlyMode()) {
            throw CairoException.readOnlyAccess();
        }
        // Hold the role-switch READ lock across the authoritative re-check and the actual commit. The role-flip
        // path in EntCairoEngine acquires the WRITE side of this lock around the REPLICA flag publish, so either:
        //   (a) the flip runs first: we see REPLICA on the in-lock re-check and refuse without committing; or
        //   (b) we run first: we commit as PRIMARY and the flip waits; when the flip publishes REPLICA
        //       afterwards the row is already safely committed on the (still-PRIMARY-at-that-moment) node.
        // This closes the TOCTOU window between the gate-read and the commit, while concurrent commits on other
        // tables/protocols share the read side and never serialize against each other.
        final Lock lock = engine.getRoleSwitchReadLock();
        lock.lock();
        try {
            if (engine.isReadOnlyMode()) {
                throw CairoException.readOnlyAccess();
            }
            if (withLag) {
                ic();
            } else {
                commit();
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Makes the uncommitted rows go to the same table under its new name. A writer that ties its rows to the table's
     * name otherwise refuses to commit them.
     */
    default void followRename(TableToken renamedToken) {
    }

    /**
     * Returns this writer's optional synchronous columnar append capability.
     * Batches share the existing transaction and never commit implicitly.
     */
    default @Nullable ColumnarRowAppender getColumnarRowAppender() {
        return null;
    }

    /**
     * Returns the sequencer txn assigned to the most recent commit on this writer,
     * or -1 if no commit has happened yet or the writer does not participate in a
     * sequencer (non-WAL writers).
     */
    default long getLastSeqTxn() {
        return -1L;
    }

    default int getSegmentId() {
        return -1;
    }

    default int getWalId() {
        return -1;
    }

    TableRecordMetadata getMetadata();

    /**
     * Returns table structure version. Implementations must be thread-safe.
     *
     * @return table structure version
     */
    long getMetadataVersion();

    /**
     * Returns safe watermark for the symbol count stored in the given column.
     * The purpose of the watermark is to let ILP I/O threads (SymbolCache) to
     * use symbol codes when serializing row data to be handled by the writer.
     * <p>
     * If the implementation doesn't require symbol count watermarks (e.g.
     * TableWriter), it should return <code>-1</code>.
     * </p>
     * Implementations must be thread-safe.
     *
     * @param columnIndex column index
     * @return watermark for the symbol count
     */
    int getSymbolCountWatermark(int columnIndex);

    @NotNull
    TableToken getTableToken();

    /**
     * Returns the native bytes that the uncommitted rows hold, or 0 for a writer without a byte limit.
     */
    default long getUncommittedBytes() {
        return 0;
    }

    long getUncommittedRowCount();

    /**
     * Returns whether this writer holds uncommitted rows or pending out-of-order lag that should be
     * committed before closing.
     */
    default boolean hasPendingDataToCommit() {
        return getUncommittedRowCount() > 0;
    }

    /**
     * Intermediate commit. It provides the best effort guarantee to commit as much data from the RSS to storage.
     * However, it also takes into account O3 data overlap from the previous intermediate commits and adjust
     * the internal "lag" to absorb merges while data is in RSS rather than disk.
     * <p>
     * When data is in order and O3 area is empty, ic() equals to commit().
     */
    void ic();

    void ic(long o3MaxLag);

    /**
     * Returns true when committing this writer would currently block on exclusive table writer
     * contention (for example, a Delta table with an active DDL/index build).
     */
    default boolean isCommitContended(CairoEngine engine) {
        return false;
    }

    /**
     * Returns true when this writer encountered an unrecoverable error and must be discarded
     * rather than reused.
     */
    default boolean isDistressed() {
        return false;
    }

    /**
     * Returns whether one more row may take the uncommitted rows over the writer's transaction or
     * write-buffer byte/row limit, shared with {@code otherBytes} held by other deferred writers of
     * the table. A commit past the limit fails and loses the rows.
     */
    default boolean isUncommittedBytesLimitNear(long otherBytes) {
        return false;
    }

    TableWriter.Row newRow();

    TableWriter.Row newRow(long timestamp);

    /**
     * Brings a cached writer's metadata in line with committed table structure changes
     * when no uncommitted rows are open. Returns true when metadata is up to date.
     */
    default boolean refreshMetadata() {
        return true;
    }

    void rollback();

    /**
     * When write buffering is active on this writer, controls whether {@link #commit()} waits for
     * the flush that publishes the handed-off rows (so {@link #getLastSeqTxn()} reflects that flush
     * immediately, e.g. for durable-ack QWP connections). Writers without write buffering ignore this.
     */
    default void setAwaitBufferedCommit(boolean await) {
    }

    /**
     * Enables transaction-budget-aware retries for a producer whose existing
     * contract permits independent intermediate commits. Call only with no
     * uncommitted rows. Writers without adaptive batching ignore this hint.
     */
    default void setBatchAdaptive(boolean isAdaptive) {
    }

    /**
     * Selects preparation for a producer that guarantees nondecreasing designated
     * timestamps across the next transaction. Call only with no uncommitted rows.
     * The default preserves existing writers' behavior. Equal timestamps are valid.
     */
    default void setBatchOrdered(boolean isOrdered) {
    }

    /**
     * Applies {@code waitLimit} to every later wait for a busy table, until the writer returns to its pool. Null leaves
     * only the writer's own timeout. Writers that never wait ignore it.
     */
    default void setWaitLimit(@Nullable WaitLimit waitLimit) {
    }

    /**
     * Declares type of behavior of the implementing class.
     *
     * @return true when multiple writers of this type can be used simultaneously against the same table, false otherwise.
     */
    boolean supportsMultipleWriters();

    /**
     * Truncates non-WAL table. This method has to be called when the
     * {@link CairoEngine#lockReaders(TableToken)} lock is held, i.e. when there are no readers reading from the table.
     *
     * @throws UnsupportedOperationException when called a WAL table.
     */
    void truncate();

    /**
     * Truncates table, but keeps symbol tables, i.e. internal symbol string to symbol int code maps.
     * Sometimes the symbols should be kept to make sure that DETACH/ATTACH PARTITION does not lose data
     * for symbol columns. For non-WAL tables, this method has to be called when the
     * {@link CairoEngine#lockReaders(TableToken)} lock is held, i.e. when there are no readers reading from the table.
     */
    void truncateSoft();

    /**
     * Attempts to commit ingress data while excluding a role change without blocking on
     * exclusive table writer contention. Returns {@code true} if committed, or {@code false}
     * if the writer is currently contended and buffered rows were kept intact for retry.
     */
    default boolean tryCommitWithRoleFence(CairoEngine engine, boolean withLag) {
        commitWithRoleFence(engine, withLag);
        return true;
    }

    /**
     * Non-blocking variant of {@link #commitWithRoleFence(CairoEngine, boolean)} that optionally
     * allows a zero-wait inline flush attempt when background flush workers have already halted
     * (e.g. during scheduler shutdown).
     */
    default boolean tryCommitWithRoleFence(CairoEngine engine, boolean withLag, boolean allowInlineFlush) {
        return tryCommitWithRoleFence(engine, withLag);
    }

    /**
     * Runs any pre-commit validation on user rows in {@code [minTimestamp, maxTimestamp]}
     * without committing or mutating the writer. No-op for writers without a pre-commit validator.
     */
    default void validateUserRows(long minTimestamp, long maxTimestamp) {
    }

    /**
     * Limits the waits of a writer for a busy table on behalf of the client whose rows it holds.
     */
    @FunctionalInterface
    interface WaitLimit {
        /**
         * Returns the {@link System#nanoTime()} at which a wait that starts now has to end, given the time at which
         * the writer itself would end it.
         */
        long getDeadlineNanos(long writerDeadlineNanos);

        /**
         * Called after each few milliseconds of waiting, right before the writer tries again. Throws to end the wait.
         */
        default void onWaited(long nanos) {
        }

        /**
         * Records elapsed wait time against the caller's request budget without running peer-disconnect
         * checks (used post-handoff when rows cannot roll back and a valid half-closed HTTP client
         * would look like EOF to {@code testConnection}).
         */
        default void onWaitedBudgetOnly(long nanos) {
        }
    }
}
