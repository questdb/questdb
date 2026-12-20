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

import io.questdb.cairo.wal.WalUtils;
import io.questdb.griffin.engine.ops.AlterOperation;
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Coordinates Delta table lifecycle transitions (creation validation, WAL-to-Delta switch
 * validation/fencing/completion, rename sequencing, and role-fenced publication retries) on
 * behalf of {@link CairoEngine}.
 */
public final class DeltaTableCoordinator {
    private final CairoEngine engine;
    private final ReentrantReadWriteLock switchFenceLock = new ReentrantReadWriteLock();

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

    public void finishSwitch(TableToken tableToken) {
        final TableToken current = engine.getUpdatedTableToken(tableToken);
        if (current == null || engine.isTableDropped(current)) {
            return;
        }
        final TableToken delta = current.isDelta() ? current : current.withDelta();
        if (!engine.isDeltaTableSupported()) {
            throw CairoException.nonCritical().put("Delta table writer is not available");
        }
        // Old borrowers keep their snapshots/buffers; close idle metadata tenants without marking dropped,
        // so converted Delta tables continue pooling metadata normally.
        engine.releaseIdlePoolsForDeltaSwitch(current);
        try (TableWriterAPI ignored = engine.createDeltaTableWriter(delta, "Delta table switch")) {
            // Initialize the real provider while legacy admission remains closed.
        }
        final TableToken liveDelta = engine.replaceTableToken(delta);
        if (liveDelta == null || engine.isTableDropped(liveDelta)) {
            return;
        }
        engine.hydrateMetadataCache(liveDelta);
        engine.getTableSequencerAPI().completeDeltaTableSwitch(liveDelta);
    }

    public Lock getSwitchFenceReadLock() {
        return switchFenceLock.readLock();
    }

    public Lock getSwitchFenceWriteLock() {
        return switchFenceLock.writeLock();
    }

    /**
     * Race-free check against {@link #finishSwitch}, which flips the registry token to
     * {@code isDelta} before clearing the pending switch state in the sequencer. Checking pending
     * first and re-reading the live token ensures neither state can be missed across the flip.
     */
    public boolean isDeltaOrSwitchPending(@Nullable TableToken token) {
        if (token == null) {
            return false;
        }
        if (token.isDelta()) {
            return true;
        }
        if (token.isWal() && engine.getTableSequencerAPI().getPendingDeltaTableSwitch(token) > 0) {
            return true;
        }
        final TableToken current = engine.getUpdatedTableToken(token);
        return current != null && current.isDelta();
    }

    public boolean isSwitchComplete(TableToken tableToken, long switchTxn) {
        final TableToken current = engine.getUpdatedTableToken(tableToken);
        if (current == null || engine.isTableDropped(current)) {
            return false;
        }
        return current.isDelta() && engine.getTableSequencerAPI().getPendingDeltaTableSwitch(current) < 0
                && (switchTxn < 0 || engine.getTableSequencerAPI().getTxnTracker(current).getWriterTxn() >= switchTxn);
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

    /**
     * Returns the applied structure version, which the sequencer matches when no schema change is pending.
     */
    public long validateSwitch(TableToken tableToken) {
        return validateSwitch(tableToken, null);
    }

    /**
     * Returns the applied structure version, and writes the applied seqTxn into {@code outSeqTxn[0]} when provided.
     */
    public long validateSwitch(TableToken tableToken, @Nullable long[] outSeqTxn) {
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
        engine.validateDeltaTableSwitchDependencies(current);
        final CairoConfiguration configuration = engine.getConfiguration();
        try (TableReader reader = engine.getReader(current); Path path = new Path()) {
            final TableReaderMetadata metadata = reader.getMetadata();
            if (!PartitionBy.isPartitioned(metadata.getPartitionBy()) || metadata.getTimestampIndex() < 0) {
                throw CairoException.nonCritical().put("Delta tables require partitioning and a designated timestamp");
            }
            if (metadata.getTtlHoursOrMonths() != 0) {
                throw CairoException.nonCritical().put("TTL is not supported for Delta tables");
            }
            final TxReader tx = reader.getTxFile();
            validateSwitchPartitions(current, metadata, tx, path);
            if (configuration.getFilesFacade().exists(path.of(configuration.getDbRoot()).concat(current).concat(WalUtils.CONVERT_FILE_NAME).$())) {
                throw CairoException.nonCritical().put("table already has a pending type conversion");
            }
            if (outSeqTxn != null) {
                outSeqTxn[0] = tx.getSeqTxn();
            }
            return tx.getColumnStructureVersion();
        }
    }

    public void validateSwitchPartitions(TableToken tableToken) {
        try (TableReader reader = engine.getReader(tableToken); Path path = new Path()) {
            validateSwitchPartitions(tableToken, reader.getMetadata(), reader.getTxFile(), path);
        }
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
        if (!engine.isDeltaTableSupported()) {
            throw CairoException.nonCritical().put("Delta table writer is not available");
        }
    }

    private void validateSwitchPartitions(TableToken current, TableReaderMetadata metadata, TxReader tx, Path path) {
        final CairoConfiguration configuration = engine.getConfiguration();
        for (int i = 0, n = tx.getPartitionCount(); i < n; i++) {
            final long timestamp = tx.getPartitionTimestampByIndex(i);
            path.of(configuration.getDbRoot()).concat(current);
            TableUtils.setPathForNativePartition(path, metadata.getTimestampType(), metadata.getPartitionBy(),
                    timestamp, tx.getPartitionNameTxn(i));
            // Reject remotely served or read-only (cold-sealed / soft-link) partitions. Local unsealed
            // partitions with UPLOADED=1 stay allowed because UPLOADED is manager-local and not replicated.
            if (tx.isPartitionRemotelyServed(i) || tx.isPartitionReadOnly(i) || configuration.getFilesFacade().isSoftLink(path.$())) {
                throw CairoException.nonCritical().put("Delta conversion requires local partition sources");
            }
            if (!tx.canNormalizePartitionForDelta(i)) {
                throw CairoException.nonCritical().put("Delta conversion cannot normalize this partition layout");
            }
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
