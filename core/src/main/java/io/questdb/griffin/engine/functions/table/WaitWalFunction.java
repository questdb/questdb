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

package io.questdb.griffin.engine.functions.table;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionSuspension;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.HeldWork;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.RecordFreeFunctionFactory;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.mp.continuation.TaskWalWait;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.Os;
import org.jetbrains.annotations.Nullable;

public class WaitWalFunction extends BooleanFunction implements HeldWork.Held, RecordFreeFunctionFactory.Bool {
    protected final Function seqTxnArg;
    private final TaskWalWait savedWait = new TaskWalWait();
    private final CharSequence tableName;
    // without a target of the execution, the open whose waiting step bound the target this function captured
    private @Nullable BatchOpen boundOpen;
    private long boundOpenGeneration;
    private SqlExecutionContext executionContext;
    private boolean isHeld;
    private boolean isSavedWaitEnabled;
    private boolean isSavedWaitPending;
    private long seqTxn;
    private SeqTxnTracker seqTxnTracker;
    private TableToken tableToken;
    private Target target;

    WaitWalFunction(CharSequence tableName, @Nullable Function seqTxnArg) {
        this.tableName = tableName;
        this.seqTxnArg = seqTxnArg;
    }

    @Override
    public void close() {
        closePending();
        Misc.free(savedWait);
        if (seqTxnArg != null) {
            seqTxnArg.close();
        }
    }

    /**
     * Closes any pending saved-state WAL wait without throwing, used when a driver leaves a morsel early or when a
     * {@link HeldWork} producer hands back work.
     */
    public void closePending() {
        if (isSavedWaitPending) {
            isSavedWaitPending = false;
            if (isHeld) {
                isHeld = false;
                HeldWork.unhold(this);
            }
            savedWait.close();
        }
    }

    @Override
    public void cursorClosed() {
        closePending();
        boundOpen = null;
        if (seqTxnArg != null) {
            seqTxnArg.cursorClosed();
        }
        super.cursorClosed();
    }

    public void enableSavedWait(Target target) {
        isSavedWaitEnabled = true;
        this.target = target;
    }

    @Override
    public boolean getBool(Record rec) {
        return getBool();
    }

    @Override
    public boolean getBool() {
        if (seqTxnTracker == null) {
            return true;
        }

        if (isSavedWaitPending) {
            closePending();
            executionContext.getCircuitBreaker().statefulThrowExceptionIfTrippedNoThrottleOrYield();
            final int reason = savedWait.getReason();
            if (reason == FiberWaitCoordinator.REASON_CANCEL || savedWait.isCancelled()) {
                throw CairoException.queryCancelled();
            }
            if (reason == FiberWaitCoordinator.REASON_SHUTDOWN) {
                throw abortedException();
            }
            throwIfTerminated();
        }
        if (seqTxnTracker.getWriterTxn() >= seqTxn) {
            return true;
        }

        // the waiting step of an open that bound the target also takes the wait of a function no instantiator binds,
        // such as a table function's argument, see init
        final TaskWait.Sink sink = TaskWait.current();
        if (sink != null && (isSavedWaitEnabled || sink == boundOpen && boundOpen.getGeneration() == boundOpenGeneration)) {
            executionContext.getCircuitBreaker().statefulThrowExceptionIfTrippedNoThrottleOrYield();
            throwIfTerminated();
            savedWait.ofTarget(seqTxnTracker, seqTxn);
            executionContext.bindTaskWait(savedWait);
            isSavedWaitPending = true;
            try {
                sink.accept(savedWait);
            } catch (Throwable th) {
                closePending();
                throw th;
            }
            isHeld = HeldWork.hold(this);
            throw QueryPendingException.INSTANCE;
        }

        if (SqlExecutionSuspension.currentFiber() != null) {
            awaitInPlace();
            return true;
        }

        // Legacy polling fallback.
        for (int i = 0; seqTxnTracker.getWriterTxn() < seqTxn; i++) {
            Os.sleep(1);
            executionContext.getCircuitBreaker().statefulThrowExceptionIfTrippedTimeThrottledOrYield();
            if (i % 1000 == 0) {
                throwIfTerminated();
            }
        }
        executionContext.getCircuitBreaker().statefulThrowExceptionIfTrippedNoThrottleOrYield();
        throwIfTerminated();
        return true;
    }

    @Override
    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
        closePending();
        if (seqTxnArg != null) {
            seqTxnArg.init(symbolTableSource, executionContext);
        }
        if (target != null) {
            target.bind(this, executionContext);
        } else {
            // the step that runs again after a wait keeps the target the open bound, as a target of the execution does
            final BatchOpen open = BatchOpen.current();
            if (open == null || open != boundOpen || open.getGeneration() != boundOpenGeneration) {
                bindTarget(executionContext);
                boundOpen = open;
                boundOpenGeneration = open != null ? open.getGeneration() : 0;
            }
        }
        super.init(symbolTableSource, executionContext);
    }

    @Override
    public boolean isNonDeterministic() {
        // The result depends on live WAL apply progress, not just the arguments, so the
        // function must not be folded or admitted where non-deterministic functions are
        // forbidden (e.g. materialized-view definitions, where a parked wait would stall refresh).
        return true;
    }

    @Override
    public boolean isRuntimeConstant() {
        return true;
    }

    @Override
    public boolean isStableWithinExecution() {
        return true;
    }

    @Override
    public @Nullable Throwable letGo(@Nullable Throwable failure) {
        try {
            closePending();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        return failure;
    }

    @Override
    public void offerStateTo(Function that) {
        if (seqTxnArg != null && that instanceof WaitWalFunction other) {
            seqTxnArg.offerStateTo(other.seqTxnArg);
        }
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.val("wait_wal_table(").val(tableName);
        if (seqTxnArg != null) {
            sink.val(", ").val(seqTxnArg);
        }
        sink.val(')');
    }

    @Override
    public void toTop() {
        if (seqTxnArg != null) {
            seqTxnArg.toTop();
        }
    }

    private CairoException abortedException() {
        return CairoException.waitFailure()
                .put("wait_wal_table aborted, connection closing [tableName=")
                .put(tableName)
                .put(']')
                .setInterruptionReason(SqlExecutionCircuitBreaker.STATE_BROKEN_CONNECTION);
    }

    /**
     * Waits for the writer to reach the target, keeping the fiber's stack, see {@link TaskWait#awaitInPlace}: the WAL
     * progress, the query's cancellation or the periodic control check fires each wait.
     */
    private void awaitInPlace() {
        while (seqTxnTracker.getWriterTxn() < seqTxn) {
            executionContext.getCircuitBreaker().statefulThrowExceptionIfTrippedNoThrottleOrYield();
            throwIfTerminated();
            savedWait.ofTarget(seqTxnTracker, seqTxn);
            executionContext.bindTaskWait(savedWait);
            final int reason;
            try {
                reason = TaskWait.awaitInPlace(savedWait);
            } finally {
                savedWait.close();
            }
            if (reason == FiberWaitCoordinator.REASON_SHUTDOWN) {
                throw abortedException();
            }
            if (reason == FiberWaitCoordinator.REASON_CANCEL || savedWait.isCancelled()) {
                executionContext.getCircuitBreaker().statefulThrowExceptionIfTrippedNoThrottleOrYield();
                throw CairoException.queryCancelled();
            }
        }
        executionContext.getCircuitBreaker().statefulThrowExceptionIfTrippedNoThrottleOrYield();
        throwIfTerminated();
    }

    private void bindTarget(SqlExecutionContext executionContext) {
        final TableToken tt = executionContext.getCairoEngine().verifyTableName(tableName);
        // A table the principal may not see fails exactly like a missing one. Like the other WAL
        // diagnostics, it may show a protected table to the operators allowed to recover it.
        if (!executionContext.getSecurityContext().isWalTableVisible(tt)) {
            throw CairoException.tableDoesNotExist(tableName);
        }
        if (tt.isWal()) {
            seqTxnTracker = executionContext.getCairoEngine().getTableSequencerAPI().getTxnTracker(tt);
            // NULL argument behaves like the no-arg form: wait for the seqTxn observed at call time.
            long providedSeqTxn = seqTxnArg != null ? seqTxnArg.getLong(null) : Numbers.LONG_NULL;
            seqTxn = providedSeqTxn != Numbers.LONG_NULL ? providedSeqTxn : seqTxnTracker.getSeqTxn();
            tableToken = tt;
            this.executionContext = executionContext;
        } else {
            seqTxnTracker = null;
            tableToken = tt;
            this.executionContext = null;
        }
    }

    private void throwIfTerminated() {
        if (seqTxnTracker.isSuspended()) {
            throw CairoException.tableSuspended(tableName);
        }
        if (seqTxnTracker.isDropped()) {
            throw CairoException.tableDoesNotExist(tableToken.getTableName());
        }
    }

    public static final class Target {
        private TableToken table;
        private SeqTxnTracker tracker;
        private long txn;

        public synchronized void reset() {
            table = null;
            tracker = null;
        }

        private synchronized void bind(WaitWalFunction wait, SqlExecutionContext context) {
            if (table == null) {
                wait.bindTarget(context);
                table = wait.tableToken;
                tracker = wait.seqTxnTracker;
                txn = wait.seqTxn;
            } else {
                wait.tableToken = table;
                wait.seqTxnTracker = tracker;
                wait.seqTxn = txn;
                wait.executionContext = tracker == null ? null : context;
            }
        }
    }

    static final class WithSeqTxn extends WaitWalFunction implements UnaryFunction {

        WithSeqTxn(CharSequence tableName, Function seqTxnArg) {
            super(tableName, seqTxnArg);
        }

        @Override
        public Function getArg() {
            return seqTxnArg;
        }

        @Override
        public boolean isConstant() {
            return false;
        }

        @Override
        public boolean isStableWithinExecution() {
            return true;
        }

        @Override
        public boolean isThreadSafe() {
            return false;
        }
    }
}
