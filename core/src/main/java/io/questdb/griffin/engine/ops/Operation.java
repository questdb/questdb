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

package io.questdb.griffin.engine.ops;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.OperationFuture;
import io.questdb.griffin.ReadOnlyStatementGate;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.SCSequence;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.locks.Lock;

/**
 * Operation represents immutable user request to execute a DDL against the database. It aims to
 * separate compilation and execution phases of SQL query processing. Compilation phase is
 * text parsing with parse results stored in the Operation object. Execution phase is a process
 * of applying the request to the current context. Operation can be executed multiple times.
 * <p>
 * When operation is no longer needed, it must be closed to release resources.
 */
public interface Operation extends QuietCloseable {

    /**
     * Executes a DDL {@link Operation} behind the shared read-only / role-switch fence:
     * fast-refuses when read-only, runs {@link #beforeExecute(SqlExecutionContext, boolean)}
     * outside the fence, re-checks {@link ReadOnlyStatementGate#isRefusedOnReadOnly} under
     * the role-switch read lock, and runs {@link #rollbackBeforeExecute} if execution aborts
     * before {@link #execute} is entered. If {@link #execute} throws
     * {@link RetryBeforeExecuteException} on the first attempt (for example, when a catalog
     * or replication-gate change between {@link #beforeExecute} and {@link #execute}
     * requires pre-fence preparation), {@code executeFenced} releases the role-switch read lock
     * and retries once with {@code force = true}. If the retry also conflicts, it fails with a
     * non-critical {@link CairoException}.
     */
    static OperationFuture executeFenced(
            Operation op,
            int sqlType,
            CairoEngine engine,
            SqlExecutionContext sqlExecutionContext,
            @Nullable SCSequence eventSubSequence
    ) throws SqlException {
        for (int attempt = 0; ; attempt++) {
            if (engine.isReadOnlyMode()
                    && ReadOnlyStatementGate.isRefusedOnReadOnly(sqlType, op, engine)) {
                throw CairoException.readOnlyAccess();
            }
            op.beforeExecute(sqlExecutionContext, attempt > 0);
            boolean executeEntered = false;
            try {
                final Lock lock = engine.getRoleSwitchReadLock();
                lock.lock();
                try {
                    // Authoritative in-lock re-check against the role flip, which holds the WRITE side of this
                    // lock around the read-only flag publish. op.execute() runs inside the read hold so the flip
                    // cannot interleave (its write acquire waits), while other commits share the read side.
                    if (engine.isReadOnlyMode()
                            && ReadOnlyStatementGate.isRefusedOnReadOnly(sqlType, op, engine)) {
                        throw CairoException.readOnlyAccess();
                    }
                    executeEntered = true;
                    return op.execute(sqlExecutionContext, eventSubSequence);
                } finally {
                    lock.unlock();
                }
            } catch (RetryBeforeExecuteException e) {
                if (attempt > 0) {
                    throw CairoException.nonCritical()
                            .put("operation conflicted with concurrent role or schema change, please retry");
                }
            } finally {
                if (!executeEntered) {
                    try {
                        op.rollbackBeforeExecute();
                    } catch (Throwable ignored) {
                        // Do not mask the primary failure.
                    }
                }
            }
        }
    }

    /**
     * Runs preparatory work (such as external I/O) before acquiring the role-switch fence for
     * {@link #execute(SqlExecutionContext, SCSequence)}.
     */
    default void beforeExecute(SqlExecutionContext sqlExecutionContext) throws SqlException, CairoException {
    }

    /**
     * Runs preparatory work (such as external I/O) before acquiring the role-switch fence for
     * {@link #execute(SqlExecutionContext, SCSequence)}.
     *
     * @param force when {@code true}, {@link #executeFenced} is retrying after a
     *              {@link RetryBeforeExecuteException} and implementations must bypass
     *              optimistic mutable catalog fast-path skips
     */
    default void beforeExecute(SqlExecutionContext sqlExecutionContext, boolean force) throws SqlException, CairoException {
        beforeExecute(sqlExecutionContext);
    }

    /**
     * Executes the operation. Typically, to execute an operation a compiler
     * infrastructure is going to be required. Operation objects are kept lightweight and
     * rely on shared compilers to execute. To keep things simple, compiler instance is
     * retrieved from the execution context.
     * <p>
     * Execution will typically cast the operation to the type it is familiar with using the
     * operation code.
     *
     * @param sqlExecutionContext execution context, which encapsulates security context and cairo engine
     * @param eventSubSeq         sequence to notify of operation completion
     * @return future that represents the result of the operation
     * @throws SqlException   if execution fails validation, for example creating table that already exists
     * @throws CairoException if execution fails are runtime, OS error etc.
     */
    OperationFuture execute(
            SqlExecutionContext sqlExecutionContext,
            @Nullable SCSequence eventSubSeq
    ) throws SqlException, CairoException;

    /**
     * Code of the operation to chose code execution branch. One can think of this code as a lambda,
     * expect the lambda would be hardcoded somewhere in the code.
     *
     * @return one of the operation codes
     * @see io.questdb.cairo.OperationCodes
     */
    int getOperationCode();

    OperationFuture getOperationFuture();

    /**
     * Rolls back state acquired by {@link #beforeExecute(SqlExecutionContext)} when execution is
     * aborted before {@link #execute(SqlExecutionContext, SCSequence)} is entered (for example,
     * if the in-lock read-only re-check refuses the statement). Runs outside the role-switch lock.
     */
    default void rollbackBeforeExecute() {
    }

    /**
     * Stackless control-flow signal thrown from {@link #execute} when an optimistic fast-path skip
     * in {@link #beforeExecute(SqlExecutionContext, boolean)} raced a concurrent catalog mutation
     * and the operation must release the role-switch read lock and re-run forced pre-fence
     * preparation via {@link #beforeExecute(SqlExecutionContext, boolean)}.
     */
    final class RetryBeforeExecuteException extends RuntimeException {
        public static final RetryBeforeExecuteException INSTANCE = new RetryBeforeExecuteException();

        private RetryBeforeExecuteException() {
        }

        @Override
        public Throwable fillInStackTrace() {
            return this;
        }
    }
}
