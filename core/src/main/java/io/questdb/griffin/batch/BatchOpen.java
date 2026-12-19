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

package io.questdb.griffin.batch;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The open of an execution: its steps run in evaluation order. {@link #then} runs a step, which waits in place, without
 * a task-wait sink; {@link #await} a step that evaluates a value that can wait. A waiting step runs under the open as its
 * task-wait sink, and a wait it meets registers with the open and throws {@link QueryPendingException}. The open is then
 * pending: it runs that step again first, and defers the steps registered after it. A waiting step changes nothing before
 * its wait, and what it completed before the wait stays done: the values it computed stay memoized or bound, and a
 * sub-query it read stays read, as its batch reader keeps the cursor and the rows it read until the execution releases it
 * and continues the read when the step runs again. So running the step again repeats only the evaluation the wait
 * interrupted. A reader that keeps no rows, which reads a cursor row by row, reads the rows in place in a waiting step,
 * once the sub-query's own open has completed under the open, see {@link #openSubquery}.
 * <p>
 * A cursor's open stops at its first wait and returns the cursor; the consumer resumes it, see {@link #resume}. Any
 * other open completes in {@link #finish} and waits in place.
 */
public final class BatchOpen implements TaskWait.Sink, QuietCloseable {
    // Most opens run synchronously. Allocate the step array only on the first wait.
    private final ObjList<Step> deferred = new ObjList<>(0);
    private final SqlExecutionContext executionContext;
    // the pending injection of the engine's test hooks for a cursor's open, which alone resumes at a consumer, or null
    private final @Nullable BatchTestHooks.PendingInjection injection;
    // the segments of a cursor's open
    private final @Nullable ObjList<DriverSegment> segments;
    private @Nullable TaskWait captured;
    // the cursor of the sub-query whose open waits, which the waiting step that opened it takes back when it runs again
    private @Nullable RecordCursor heldCursor;
    private @Nullable RecordCursorFactory heldFactory;
    // the scan access of the input of the stage whose open runs, which the pipeline that opens the stage sets
    private @Nullable ScanAccess inputScanAccess;
    private int insertAt;
    private boolean isWaiting;
    private int next;

    public BatchOpen(SqlExecutionContext executionContext) {
        this(executionContext, null);
    }

    BatchOpen(SqlExecutionContext executionContext, @Nullable ObjList<DriverSegment> segments) {
        this.executionContext = executionContext;
        this.segments = segments;
        this.injection = segments != null ? executionContext.getCairoEngine().getBatchTestHooks().getPendingInjection() : null;
    }

    /**
     * Whether an open that evaluates {@code expression} and {@code other} can suspend at their waits: one of them waits
     * for WAL progress, also through a sub-query it reads.
     */
    public static boolean canSuspend(@Nullable BoundExpression expression, @Nullable BoundExpression other) {
        return waitsForWal(expression) || waitsForWal(other);
    }

    /**
     * Whether an open that evaluates every one of {@code expressions} can suspend at their waits, see
     * {@link #canSuspend(BoundExpression, BoundExpression)}.
     */
    public static boolean canSuspend(ObjList<? extends BoundExpression> expressions) {
        for (int i = 0, n = expressions.size(); i < n; i++) {
            if (waitsForWal(expressions.getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    /**
     * The open whose waiting step runs on this thread, or null: it runs the step again after a wait, so an evaluation
     * in it keeps for that run what it bound, see {@link #await}.
     */
    public static @Nullable BatchOpen current() {
        return TaskWait.current() instanceof BatchOpen open ? open : null;
    }

    /** Opens a source synchronously, including the steps it defers. */
    public static void openInPlace(BatchSource source, SqlExecutionContext context) throws SqlException {
        try (BatchOpen open = new BatchOpen(context)) {
            source.beginOpen(open);
            open.finish();
        }
    }

    /** Opens an operator synchronously, including the steps it defers. */
    public static void openInPlace(BatchOperator operator, SymbolTableSource input, long inputSize, SqlExecutionContext context) throws SqlException {
        try (BatchOpen open = new BatchOpen(context)) {
            operator.beginOpen(input, inputSize, open);
            open.finish();
        }
    }

    /**
     * A cursor of {@code factory}, a sub-query that a reader which keeps no rows reads row by row, which the caller
     * owns. In a waiting step of an open the sub-query's own open completes first: a wait of that open registers with
     * the open, which holds the cursor while it is pending, and the step that runs again after the wait takes the cursor
     * back, so the sub-query continues its open with the work it completed and the WAL targets it bound rather than
     * opening again. The reader then reads the rows in place, as the last part of the step that can wait, or keeps the
     * value it read for the open, so a step that runs again does not read them again.
     */
    public static RecordCursor openSubquery(RecordCursorFactory factory, SqlExecutionContext executionContext) throws SqlException {
        final BatchOpen open = current();
        return open != null ? open.openHeld(factory, executionContext) : factory.getCursor(executionContext);
    }

    private static boolean waitsForWal(@Nullable BoundExpression expression) {
        return expression != null && SqlExecutionRequirements.requiresLiveWalProgress(expression);
    }

    /**
     * Waits for {@code wait} to fire, keeping the stack, see {@link TaskWait#awaitInPlace}. The wait fires on its event,
     * the query's cancellation or the periodic control check, which the step that runs next observes.
     */
    private static void awaitInPlace(TaskWait wait) {
        try {
            if (TaskWait.awaitInPlace(wait) == FiberWaitCoordinator.REASON_SHUTDOWN) {
                throw abortedException();
            }
        } finally {
            wait.close();
        }
    }

    private static CairoException abortedException() {
        return CairoException.nonCritical().put("query aborted, connection closing");
    }

    @Override
    public void accept(TaskWait wait) {
        assert captured == null;
        captured = wait;
    }

    /**
     * Runs a step that evaluates a value that can wait, or defers it after the steps the pending open defers.
     */
    public void await(Step step) throws SqlException {
        if (isWaiting) {
            defer(new Waiting(step));
        } else {
            runWaiting(step);
        }
    }

    /**
     * Abandons the open: the components it opened are released apart, and a wait and a sub-query's cursor it holds are
     * closed.
     */
    @Override
    public void close() {
        deferred.clear();
        next = insertAt = 0;
        isWaiting = false;
        final TaskWait wait = captured;
        final RecordCursor cursor = heldCursor;
        captured = null;
        heldFactory = null;
        heldCursor = null;
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(Misc.freeBestEffort(null, wait), cursor));
    }

    /**
     * Runs the deferred steps, waiting in place for each wait.
     */
    public void finish() throws SqlException {
        resume(null);
    }

    public SqlExecutionContext getExecutionContext() {
        return executionContext;
    }

    public boolean isPending() {
        return isWaiting;
    }

    /**
     * Runs a step, or defers it after the steps the pending open defers.
     */
    public void then(Step step) throws SqlException {
        if (isWaiting) {
            defer(step);
        } else {
            runStep(step);
        }
    }

    /**
     * Runs the deferred steps of a pending open at its consumer, which parks on its waits through {@code sink}: a wait
     * passes to the sink and the call throws {@link QueryPendingException}, to be called again once the wait fires.
     * Without a sink each wait is awaited in place.
     */
    void resume(@Nullable TaskWait.Sink sink) throws SqlException {
        try {
            while (next < deferred.size()) {
                if (isWaiting) {
                    final TaskWait wait = captured;
                    captured = null;
                    if (wait != null) {
                        if (sink != null) {
                            sink.accept(wait);
                            throw QueryPendingException.INSTANCE;
                        }
                        awaitInPlace(wait);
                    }
                    isWaiting = false;
                }
                final Step step = deferred.getQuick(next++);
                insertAt = next;
                runStep(step);
            }
        } catch (QueryPendingException e) {
            throw e;
        } catch (Throwable th) {
            Misc.free(this, th);
            throw th;
        }
        // a waiting step that runs again reads its sub-queries as it read them before its wait
        assert heldCursor == null;
        deferred.clear();
        next = insertAt = 0;
    }

    /**
     * The access of the stage whose open runs to the scan its input reads in order, see {@link ScanAccess}, or null:
     * the pipeline that opens the stage sets it for the call that opens the stage, which reads it before any step it
     * defers.
     */
    @Nullable ScanAccess getInputScanAccess() {
        return inputScanAccess;
    }

    void setInputScanAccess(@Nullable ScanAccess access) {
        inputScanAccess = access;
    }

    void register(DriverSegment segment) {
        if (segments != null) {
            segments.add(segment);
        }
    }

    private void defer(Step step) {
        deferred.insert(insertAt++, 1, step);
    }

    private RecordCursor openHeld(RecordCursorFactory factory, SqlExecutionContext executionContext) throws SqlException {
        final RecordCursor cursor;
        if (heldFactory == factory) {
            cursor = heldCursor;
            heldFactory = null;
            heldCursor = null;
        } else {
            cursor = factory.getCursor(executionContext);
        }
        final ResultBatch result = ResultBatch.of(cursor, this);
        final boolean isPending;
        try {
            // a failed open fails the reader's first read
            isPending = result != null && result.settleOpen() == ResultBatch.Status.PENDING;
        } catch (Throwable th) {
            Misc.free(cursor, th);
            throw th;
        }
        if (isPending) {
            // the open pends at this wait alone, and the step that held a cursor took it back as it ran again
            assert heldCursor == null;
            heldFactory = factory;
            heldCursor = cursor;
            throw QueryPendingException.INSTANCE;
        }
        return cursor;
    }

    /**
     * Whether the hook of {@link BatchTestHooks#setPendingInjection} paused the open of a cursor before its next step.
     */
    private boolean injectPending() {
        try {
            ProgressWait.injectPending(injection, null, this, BatchTestHooks.OPEN_STEP);
            return false;
        } catch (QueryPendingException e) {
            assert captured != null;
            isWaiting = true;
            return true;
        }
    }

    private void runStep(Step step) throws SqlException {
        if (step instanceof Waiting waiting) {
            runWaiting(waiting.step);
        } else if (injectPending()) {
            defer(step);
        } else {
            // a wait the step meets waits in place: the open does not run it again
            final TaskWait.Sink previous = TaskWait.enter(null);
            try {
                step.run(this);
            } finally {
                TaskWait.enter(previous);
            }
        }
    }

    private void runWaiting(Step step) throws SqlException {
        final TaskWait.Sink previous = TaskWait.enter(this);
        try {
            if (!injectPending()) {
                step.run(this);
                return;
            }
        } catch (QueryPendingException e) {
            assert captured != null : "a waiting step registered its wait with another sink";
            isWaiting = true;
        } finally {
            TaskWait.enter(previous);
        }
        defer(new Waiting(step));
    }

    @FunctionalInterface
    public interface Step {
        void run(BatchOpen open) throws SqlException;
    }

    private record Waiting(Step step) implements Step {
        @Override
        public void run(BatchOpen open) {
            throw new UnsupportedOperationException();
        }
    }
}
