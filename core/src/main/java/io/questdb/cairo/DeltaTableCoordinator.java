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
import io.questdb.cairo.wal.seq.WalTxnFiberWait;
import io.questdb.griffin.ReadOnlyStatementGate;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.ops.AlterOperation;
import io.questdb.griffin.engine.ops.CreateTableOperation;
import io.questdb.griffin.engine.ops.Operation;
import io.questdb.mp.SCSequence;
import io.questdb.mp.continuation.SuspensionScope;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.locks.Lock;

/**
 * Coordinates Delta table creation validation, view-base refusal, rename sequencing, and
 * role-fenced DDL/publication retries on behalf of {@link CairoEngine}.
 */
public final class DeltaTableCoordinator {
    private final CairoEngine engine;

    DeltaTableCoordinator(CairoEngine engine) {
        this.engine = engine;
    }

    public static void checkSupportedViewBase(@Nullable TableToken baseTableToken) {
        if (baseTableToken != null && baseTableToken.isDelta()) {
            throw CairoException.nonCritical()
                    .put("Delta tables are not allowed as base tables; live and materialized views are not supported for Delta tables [table=")
                    .put(baseTableToken.getTableName())
                    .put(']');
        }
    }

    public static boolean isPublicationRetry(Throwable th) {
        return th instanceof PublicationRetry;
    }

    /**
     * Signal thrown when a Delta publication or DDL barrier must wait for contention or Run
     * pressure while holding {@link CairoEngine#getRoleSwitchReadLock()}. Caught by the outermost
     * {@link #runUnderRoleFence} holder so the read lock is released across waits (except for
     * {@code ADD INDEX} builds over compacted bases, which hold the read lock while remaining
     * interruptible by a role switch).
     */
    public static RuntimeException publicationRetry() {
        return PublicationRetry.ANONYMOUS;
    }

    /**
     * Signal thrown when a Delta command must wait for {@code targetToken}'s active writer or
     * publication outside {@link CairoEngine#getRoleSwitchReadLock()}. The outermost
     * {@link #runUnderRoleFence} holder announces the waiting command on {@code targetToken} so
     * new commits yield until the command completes.
     */
    public static RuntimeException publicationRetry(TableToken targetToken) {
        return new PublicationRetry(targetToken);
    }

    /**
     * Executes a DDL {@link Operation} fenced against demotion. Delta CTAS owns narrower fences for
     * metadata creation and each commit so Delta publication waits release the role fence between
     * batches. WAL CTAS and other DDL retain their operation-wide fence and read-only DROP exemption.
     * <p>
     * Both refusal checks consult the SAME ReadOnlyStatementGate predicate the pre-execution gate uses --
     * NOT a blanket isReadOnlyMode() refusal -- because the gate carries the one DDL exemption a read-only
     * replica must keep: the admin's DROP of the HTTP parquet exporter's leftover temp table. A blanket
     * refusal here would refuse the exempted DROP the pre-gate just allowed through.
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
        return runUnderRoleFence(
                () -> {
                    // Authoritative in-lock re-check against the role flip, which holds the WRITE side of this
                    // lock around the REPLICA flag publish. op.execute() runs inside the read hold so the flip
                    // cannot interleave (its write acquire waits), while other commits share the read side.
                    if (engine.isReadOnlyMode()
                            && ReadOnlyStatementGate.isRefusedOnReadOnly(sqlType, op, engine.getConfiguration())) {
                        throw CairoException.readOnlyAccess();
                    }
                    return op.execute(sqlExecutionContext, eventSubSequence);
                },
                null
        );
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
     * unlocks the fence, announces any waiting command target, runs {@code onRetry} (or waits for
     * publication release when {@code onRetry} is null) outside the lock, and retries until
     * {@code cairo.writer.async.command.max.timeout}. Nested callers let the signal propagate to
     * the outermost holder so waits never run with any role-switch read lock held.
     */
    public <T, E extends Throwable> T runUnderRoleFence(
            RoleFenceAction<T, E> action,
            @Nullable Runnable onRetry
    ) throws E {
        final boolean outerRoleLockHeld = SuspensionScope.hasAnyRoleSwitchLock();
        final Lock lock = engine.getRoleSwitchReadLock();
        final long deadline = System.nanoTime() + engine.getConfiguration().getWriterAsyncCommandMaxTimeout() * 1_000_000L;
        int announcedTableId = -1;
        Object announcedHandle = null;
        try {
            while (true) {
                lock.lock();
                PublicationRetry retry = null;
                try {
                    return action.run();
                } catch (Throwable th) {
                    if (!outerRoleLockHeld && th instanceof PublicationRetry pr) {
                        retry = pr;
                    } else {
                        throw th;
                    }
                } finally {
                    lock.unlock();
                }
                if (System.nanoTime() - deadline >= 0) {
                    throw EntryUnavailableException.instance("Delta publication");
                }
                final TableToken targetToken = retry.targetToken;
                if (targetToken != null) {
                    if (announcedHandle != null && announcedTableId != targetToken.getTableId()) {
                        engine.withdrawDeltaCommand(announcedHandle);
                        announcedHandle = null;
                        announcedTableId = -1;
                    }
                    if (announcedHandle == null) {
                        announcedHandle = engine.announceDeltaCommand(targetToken);
                        if (announcedHandle != null) {
                            announcedTableId = targetToken.getTableId();
                        }
                    }
                }
                if (onRetry != null) {
                    onRetry.run();
                } else if (targetToken == null || !engine.awaitDeltaPublicationReady(targetToken, deadline)) {
                    WalTxnFiberWait.sleepOrPark(engine, 10);
                }
            }
        } finally {
            if (announcedHandle != null) {
                engine.withdrawDeltaCommand(announcedHandle);
            }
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
        engine.validateDeltaTableCreation(struct);
    }

    @FunctionalInterface
    public interface RoleFenceAction<T, E extends Throwable> {
        T run() throws E;
    }

    private static final class PublicationRetry extends RuntimeException {
        private static final PublicationRetry ANONYMOUS = new PublicationRetry(null);
        private final @Nullable TableToken targetToken;

        private PublicationRetry(@Nullable TableToken targetToken) {
            super(null, null, false, false);
            this.targetToken = targetToken;
        }
    }
}
