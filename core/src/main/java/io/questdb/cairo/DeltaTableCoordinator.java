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

import io.questdb.cairo.sql.OperationFuture;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.cairo.wal.seq.WalTxnFiberWait;
import io.questdb.griffin.ReadOnlyStatementGate;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.ops.AlterOperation;
import io.questdb.griffin.engine.ops.CreateTableOperation;
import io.questdb.griffin.engine.ops.Operation;
import io.questdb.mp.SCSequence;
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Coordinates Delta table lifecycle transitions (creation validation, WAL-to-Delta switch
 * validation/fencing/completion, view-base refusal, rename sequencing, and role-fenced
 * DDL/publication retries) on behalf of {@link CairoEngine}.
 */
public final class DeltaTableCoordinator {
    // Leaf DDL exclusion lock (canonical order: roleSwitchReadLock -> ddlGateLock -> sequencer.writeLock).
    // Never acquired by ApplyWal2TableJob, MatViewRefreshJob, or hot write paths.
    private final ReentrantLock ddlGateLock = new ReentrantLock();
    private final CairoEngine engine;

    DeltaTableCoordinator(CairoEngine engine) {
        this.engine = engine;
    }

    public static boolean isPublicationRetry(Throwable th) {
        return th == PublicationRetry.INSTANCE;
    }

    /**
     * Signal thrown when a Delta publication or DDL barrier must wait for contention or Run
     * pressure while holding {@link CairoEngine#getRoleSwitchReadLock()}. Caught by the outermost
     * {@link #runUnderRoleFence} holder so the read lock is never held across waits.
     */
    public static RuntimeException publicationRetry() {
        return PublicationRetry.INSTANCE;
    }

    public static void validateTableLayoutForSwitch(
            CairoConfiguration configuration,
            TableToken tableToken,
            TableMetadata metadata,
            TxReader tx,
            Path scratch
    ) {
        if (!PartitionBy.isPartitioned(metadata.getPartitionBy()) || metadata.getTimestampIndex() < 0) {
            throw CairoException.nonCritical().put("Delta tables require partitioning and a designated timestamp");
        }
        if (metadata.getTtlHoursOrMonths() != 0) {
            throw CairoException.nonCritical().put("TTL is not supported for Delta tables");
        }
        if (tx.hasDeltaState()) {
            throw CairoException.nonCritical().put("Delta conversion requires a local table without cold-storage or Delta partition state");
        }
        for (int i = 0, n = tx.getPartitionCount(); i < n; i++) {
            final long timestamp = tx.getPartitionTimestampByIndex(i);
            scratch.of(configuration.getDbRoot()).concat(tableToken);
            TableUtils.setPathForNativePartition(scratch, metadata.getTimestampType(), metadata.getPartitionBy(),
                    timestamp, tx.getPartitionNameTxn(i));
            if (tx.isPartitionRemotelyServed(i) || tx.isPartitionReadOnly(i) || configuration.getFilesFacade().isSoftLink(scratch.$())) {
                throw CairoException.nonCritical().put("Delta conversion requires local partition sources [partition=")
                        .put(timestamp).put(']');
            }
            if (!tx.canNormalizePartitionForDelta(i)) {
                throw CairoException.nonCritical().put("Delta conversion cannot normalize this partition layout [partition=")
                        .put(timestamp).put(']');
            }
        }
    }

    public long beginSwitch(TableToken tableToken) {
        return runSwitchUnderGate(tableToken, true);
    }

    public void checkSupportedViewBase(@Nullable TableToken baseTableToken) {
        TableModeGate.checkNotDeltaOrSwitchPending(
                engine,
                baseTableToken,
                "Delta tables are not allowed as base tables; live and materialized views are not supported for Delta tables"
        );
    }

    /**
     * Executes a DDL {@link Operation} fenced against demotion. Delta CTAS owns narrower fences for
     * metadata creation and each commit so Delta publication waits release the role fence between
     * batches. WAL CTAS and other DDL retain their operation-wide fence and read-only DROP exemption.
     */
    public OperationFuture executeDdlFenced(
            SqlExecutionContext sqlExecutionContext,
            int sqlType,
            Operation op,
            @Nullable SCSequence eventSubSequence
    ) throws SqlException {
        if (engine.isReadOnlyMode()
                && ReadOnlyStatementGate.isRefusedOnReadOnly(sqlType, op, engine.getConfiguration())) {
            throw CairoException.readOnlyAccess();
        }
        // Delta CTAS fences its metadata creation and individual commits, so publication waits can release the role fence.
        if (op instanceof CreateTableOperation create
                && create.getWriteMode() == TableWriteMode.DELTA_RUNS
                && create.isWalEnabled()
                && create.getSelectText() != null) {
            return op.execute(sqlExecutionContext, eventSubSequence);
        }
        final boolean outerRoleLockHeld = SuspensionScope.hasAnyRoleSwitchLock();
        final Lock lock = engine.getRoleSwitchReadLock();
        final long deadline = System.nanoTime() + engine.getConfiguration().getWriterAsyncCommandMaxTimeout() * 1_000_000L;
        while (true) {
            lock.lock();
            boolean retry = false;
            try {
                if (engine.isReadOnlyMode()
                        && ReadOnlyStatementGate.isRefusedOnReadOnly(sqlType, op, engine.getConfiguration())) {
                    throw CairoException.readOnlyAccess();
                }
                return op.execute(sqlExecutionContext, eventSubSequence);
            } catch (Throwable th) {
                if (!outerRoleLockHeld && isPublicationRetry(th)) {
                    retry = true;
                } else {
                    throw th;
                }
            } finally {
                lock.unlock();
            }
            if (retry) {
                if (System.nanoTime() - deadline >= 0) {
                    throw EntryUnavailableException.instance("Delta publication");
                }
                WalTxnFiberWait.sleepOrPark(engine, 10);
            }
        }
    }

    public void finishSwitch(TableToken tableToken) {
        final TableToken current = engine.getUpdatedTableToken(tableToken);
        if (current == null || engine.isTableDropped(current)) {
            return;
        }
        if (!engine.isDeltaTableSupported()) {
            throw CairoException.nonCritical().put("Delta table writer is not available");
        }
        // Close idle pre-switch tenants without marking pools dropped so future lookups keep pooling.
        engine.releaseIdlePoolsForDeltaSwitch(current);
        try (TableWriterAPI ignored = engine.createDeltaTableWriter(current, "Delta table switch")) {
            // Initialize the Delta writer provider while TableModeState is still SwitchPending.
        }
        final TableToken live = engine.getUpdatedTableToken(current);
        if (live == null || engine.isTableDropped(live)) {
            return;
        }
        // Persist tables.d FLAG_DELTA and hydrate MetadataCache BEFORE exposing DeltaRuns live.
        engine.getTableNameRegistry().persistDeltaFlag(live);
        engine.hydrateMetadataCache(live);
        engine.getTableNameRegistry().setTableModeState(live, TableModeState.DeltaRuns.INSTANCE);
        engine.releaseIdlePoolsForDeltaSwitch(live);
    }

    public Lock getDdlGateLock() {
        return ddlGateLock;
    }

    public boolean isSwitchComplete(TableToken tableToken, long switchTxn) {
        final TableToken current = engine.getUpdatedTableToken(tableToken);
        if (current == null || engine.isTableDropped(current)) {
            return false;
        }
        if (!engine.getTableModeState(current).isDelta()) {
            return false;
        }
        if (switchTxn < 0) {
            return true;
        }
        final long writerTxn = engine.getTableSequencerAPI().getTxnTracker(current).getWriterTxn();
        if (writerTxn >= switchTxn) {
            return true;
        }
        if (writerTxn != SeqTxnTracker.UNINITIALIZED_TXN) {
            return false;
        }
        // Cold boot or backup restore before any writer has initialized SeqTxnTracker:
        // read the verified durable seqTxn directly from _txn without touching ReaderPool.
        final CairoConfiguration configuration = engine.getConfiguration();
        try (TxReader txReader = new TxReader(configuration.getFilesFacade()); Path path = new Path()) {
            path.of(configuration.getDbRoot()).concat(current).concat(TableUtils.TXN_FILE_NAME);
            return txReader.ofRO(path.$(), ColumnType.TIMESTAMP, PartitionBy.NONE).unsafeLoadAll()
                    && txReader.getSeqTxn() >= switchTxn;
        }
    }

    // A Delta table sequences its rename through its own writer, like any other structural change.
    public long renameTable(TableToken fromTableToken, String toTableName, SecurityContext securityContext) {
        try (
                TableWriterAPI writer = engine.getTableWriterAPI(fromTableToken, "rename");
                AlterOperation operation = new AlterOperation()
        ) {
            operation.ofRenameTable(fromTableToken, toTableName);
            operation.withSecurityContext(securityContext);
            return writer.apply(operation, true);
        }
    }

    /**
     * Executes {@code action} under {@link CairoEngine#getRoleSwitchReadLock()}. When this is the
     * outermost role-switch read-lock holder and {@code action} signals {@link #publicationRetry()},
     * unlocks the fence, runs {@code onRetry} outside the lock, and retries until
     * {@code cairo.writer.async.command.max.timeout}. Nested callers let the signal propagate to
     * the outermost holder so waits never run with any role-switch read lock held.
     */
    public <T, E extends Throwable> T runUnderRoleFence(
            RoleFenceAction<T, E> action,
            Runnable onRetry
    ) throws E {
        final boolean outerRoleLockHeld = SuspensionScope.hasAnyRoleSwitchLock();
        final Lock lock = engine.getRoleSwitchReadLock();
        final long deadline = System.nanoTime() + engine.getConfiguration().getWriterAsyncCommandMaxTimeout() * 1_000_000L;
        while (true) {
            lock.lock();
            boolean retry = false;
            try {
                return action.run();
            } catch (Throwable th) {
                if (!outerRoleLockHeld && isPublicationRetry(th)) {
                    retry = true;
                } else {
                    throw th;
                }
            } finally {
                lock.unlock();
            }
            if (retry) {
                if (System.nanoTime() - deadline >= 0) {
                    throw EntryUnavailableException.instance("Delta publication");
                }
                onRetry.run();
            }
        }
    }

    public void validateSwitchOnly(TableToken tableToken) {
        runSwitchUnderGate(tableToken, false);
    }

    public void validateTableStructure(TableStructure struct) {
        if (struct.getWriteMode() != TableWriteMode.DELTA_RUNS) {
            throw CairoException.nonCritical().put("unsupported table write mode: ").put(struct.getWriteMode());
        }
        if (!struct.isWalEnabled() || !PartitionBy.isPartitioned(struct.getPartitionBy()) || struct.getTimestampIndex() < 0) {
            throw CairoException.nonCritical().put("Delta tables require WAL sequencing, partitioning and a designated timestamp");
        }
        if (struct.isView() || struct.isMatView() || struct.isLiveView()) {
            throw CairoException.nonCritical().put("Delta mode is only supported for regular tables");
        }
        if (struct.getTtlHoursOrMonths() != 0) {
            throw CairoException.nonCritical().put("TTL is not supported for Delta tables");
        }
        engine.validateDeltaTableCreation(struct);
    }

    private long runSwitchUnderGate(TableToken tableToken, boolean commitSwitch) {
        final Lock roleLock = engine.getRoleSwitchReadLock();
        roleLock.lock();
        try {
            ddlGateLock.lock();
            try {
                final TableToken current = validateSwitchBasic(tableToken);
                final TableModeState modeState = engine.getTableModeState(current);
                if (modeState.isDelta()) {
                    return 0;
                }
                if (modeState instanceof TableModeState.SwitchPending(long switchTxn)) {
                    if (commitSwitch) {
                        engine.getTableSequencerAPI().ensureDeltaTableSwitchBoundary(current, switchTxn);
                    }
                    return switchTxn;
                }
                engine.validateDeltaTableSwitchEnabled();
                final long[] appliedSeqTxn = new long[1];
                final long validatedStructureVersion = validateSwitchPreconditionsLocked(current, appliedSeqTxn);
                if (commitSwitch) {
                    return engine.getTableSequencerAPI().beginDeltaTableSwitch(current, validatedStructureVersion, appliedSeqTxn[0]);
                }
                final long lastTxn = engine.getTableSequencerAPI().lastTxn(current);
                if (appliedSeqTxn[0] != lastTxn) {
                    throw CairoException.nonCritical()
                            .put("cannot convert table to Delta while WAL transactions are pending [table=")
                            .put(current.getTableName())
                            .put(", appliedTxn=").put(appliedSeqTxn[0])
                            .put(", lastTxn=").put(lastTxn)
                            .put(']');
                }
                return 0;
            } finally {
                ddlGateLock.unlock();
            }
        } finally {
            roleLock.unlock();
        }
    }

    private TableToken validateSwitchBasic(TableToken tableToken) {
        final TableToken current = engine.verifyTableToken(tableToken);
        if (engine.isReadOnlyMode()) {
            throw CairoException.readOnlyAccess();
        }
        if (!current.isWal() || current.isView() || current.isMatView() || current.isLiveView()
                || current.isSystem() || current.isProtected()) {
            throw CairoException.nonCritical().put("Delta conversion requires an ordinary WAL table");
        }
        if (!engine.isDeltaTableSupported()) {
            throw CairoException.nonCritical().put("Delta table writer is not available");
        }
        return current;
    }

    private long validateSwitchPreconditionsLocked(TableToken current, long[] outAppliedSeqTxn) {
        if (engine.getCheckpointStatus().isInProgress()) {
            throw CairoException.tableModeTransition()
                    .put("cannot convert table to Delta while checkpoint is in progress [table=").put(current).put(']');
        }
        final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTracker(current);
        if (tracker.isSuspended() || engine.isWalApplySuspended(current, tracker)) {
            throw CairoException.nonCritical()
                    .put("cannot convert a suspended table to Delta, resume WAL first [table=")
                    .put(current.getTableName()).put(", error=").put(tracker.getErrorMessage()).put(']');
        }
        engine.validateDeltaTableSwitchDependencies(current);
        final CairoConfiguration configuration = engine.getConfiguration();
        try (TableReader reader = engine.getReader(current); Path path = new Path()) {
            final TxReader tx = reader.getTxFile();
            // Checked only here: neither may stop a node from applying an accepted SWITCH. The apply clears an upload
            // mark, and a leftover conversion request never touches a Delta table.
            if (configuration.getFilesFacade().exists(
                    path.of(configuration.getDbRoot()).concat(current).concat(WalUtils.CONVERT_FILE_NAME).$()
            )) {
                throw CairoException.nonCritical().put("table already has a pending type conversion");
            }
            if (tx.hasUploadedPartitions()) {
                throw CairoException.nonCritical().put("Delta conversion requires a local table without cold-storage or Delta partition state");
            }
            validateTableLayoutForSwitch(configuration, current, reader.getMetadata(), tx, path);
            outAppliedSeqTxn[0] = tx.getSeqTxn();
            return tx.getColumnStructureVersion();
        }
    }

    @FunctionalInterface
    public interface RoleFenceAction<T, E extends Throwable> {
        T run() throws E;
    }

    private static final class PublicationRetry extends RuntimeException {
        private static final PublicationRetry INSTANCE = new PublicationRetry();

        private PublicationRetry() {
            super(null, null, false, false);
        }
    }
}
