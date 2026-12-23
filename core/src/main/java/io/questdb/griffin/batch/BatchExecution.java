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

import io.questdb.cairo.AbstractPartitionFrameCursorFactory;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.NoRandomAccessRecordCursor;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.table.WaitWalFunction;
import io.questdb.griffin.engine.lv.LiveViewRouting;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.IntObjHashMap;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.function.Consumer;

/**
 * One execution of a batch plan: the pipeline a generation of the plan built, and everything an execution of it
 * changes, its open, its cursor, the snapshots of the tables it reads and the failure it reported. A consumer holds the
 * execution while its cursor or its frames are open, and the execution runs under a context of its own meanwhile,
 * which keeps the memory tracker and the circuit breaker of the query the consumer opened it for, see
 * {@link CursorContext}. A plan that is not prepared serves its one execution; a prepared plan takes each execution
 * from its {@link BatchExecutionPool}, and an execution a consumer holds outlives the plan.
 */
public final class BatchExecution implements QuietCloseable {
    // the context the execution runs under while a consumer holds it
    private final CursorContext context = new CursorContext();
    // the drivers each parallel segment of the execution runs, see ExecutionScope#getDriverCount
    private final int driverCount;
    // what EXPLAIN samples the adaptive indexes of the plan on in this execution
    private final ExplainSampling explainSampling;
    private final @Nullable TableScan frameScan;
    private final Frames frames = new Frames();
    private final ResultBatch.Output output;
    private final BatchPipeline pipeline;
    // The failure the open execution reported to its consumer: every later pull reports it again.
    private final AsyncQueryErrorState reportedFailure = new AsyncQueryErrorState();
    private final ObjList<DriverSegment> segments = new ObjList<>();
    private RowView cursor;
    // the open of the execution while it is pending at a wait, which the cursor's consumer resumes
    private @Nullable BatchOpen pendingOpen;
    // the pool of the prepared plan, which takes the execution back when its consumer closes it
    private @Nullable BatchExecutionPool<BatchExecution> pool;
    private ObjList<AbstractPartitionFrameCursorFactory.Snapshot> snapshots;
    private ObjList<WaitWalFunction.Target> walTargets;

    /**
     * Takes {@code output}, what a consumer reads of the rows of {@code pipeline}. {@code driverCount}: the drivers each
     * parallel segment of {@code pipeline} runs. {@code frameScan}: the scan whose page frames hold the rows of the
     * execution, or null.
     */
    BatchExecution(BatchPipeline pipeline, int driverCount, @Nullable TableScan frameScan, ResultBatch.Output output, ExplainSampling explainSampling) {
        assert output.pipeline == pipeline;
        this.pipeline = pipeline;
        this.driverCount = driverCount;
        this.frameScan = frameScan;
        this.output = output;
        this.explainSampling = explainSampling;
        if (pipeline.source instanceof DriverSegment segment) {
            segment.allowSingleFrame(pipeline.operators);
        }
    }

    /**
     * Adds the evidence of the ordered gathers, the scans and the driver segments of the execution whose open cursor
     * {@code cursor} is, a cursor of a batch plan's factory, to {@code sink}.
     */
    @TestOnly
    public static void readExchangeEvidence(RecordCursor cursor, ExchangeEvidence sink) {
        ((RowView) cursor).execution().readExchangeEvidence(sink);
    }

    @Override
    public void close() {
        Throwable failure = Misc.freeBestEffort(null, output);
        failure = Misc.freeBestEffort(failure, pipeline);
        failure = Misc.freeBestEffort(failure, context);
        CairoException.rethrowCleanupFailure(releaseSnapshots(failure));
    }

    /**
     * The drivers each parallel segment of the execution runs, which an execution for another context may not match,
     * see {@link BatchRuntime#executionDriverCount}.
     */
    int getDriverCount() {
        return driverCount;
    }

    ExplainSampling getExplainSampling() {
        return explainSampling;
    }

    BatchPipeline getPipeline() {
        return pipeline;
    }

    /**
     * Whether the page frames of the execution's frame scan hold its rows, see {@link #openFrames}.
     */
    boolean hasFrameRows() {
        return frameScan != null;
    }

    @TestOnly
    boolean hasOpenLiveViewFrames() {
        for (int i = 0; i < segments.size(); i++) {
            if (segments.getQuick(i).hasOpenLiveViewFrames()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Opens the execution for a cursor of the query whose tracker and circuit breaker {@code executionContext} holds,
     * under the execution's own context, see {@link #open}.
     */
    RecordCursor openCursor(SqlExecutionContext executionContext) throws SqlException {
        checkIdle();
        context.of(executionContext);
        return open(context, new RowView());
    }

    /**
     * Opens the frames of the execution's frame scan, apart from its pipeline, under the execution's own context, see
     * {@link Frames}.
     */
    Frames openFrames(SqlExecutionContext executionContext) throws SqlException {
        assert frameScan != null;
        checkIdle();
        context.of(executionContext);
        try {
            frameScan.open(context);
        } catch (Throwable th) {
            final Throwable cleanup = releaseFrameScan(null);
            if (cleanup != null) {
                Misc.foldCleanupFailure(th, cleanup);
            }
            throw th;
        }
        frames.isOpen = true;
        return frames;
    }

    /**
     * Adds the evidence of the ordered gathers, the scans and the driver segments of the open execution, and of the
     * operators of its result pipeline, to {@code sink}.
     */
    @TestOnly
    void readExchangeEvidence(ExchangeEvidence sink) {
        for (int i = 0, n = segments.size(); i < n; i++) {
            final DriverSegment segment = segments.getQuick(i);
            sink.addSegment(segment.getDriverCount());
            segment.readSegmentEvidence(sink);
        }
        pipeline.readEvidence(sink);
    }

    /**
     * Releases the snapshots of the tables the execution reads; returns {@code failure} with the cleanup failures
     * folded in.
     */
    @Nullable Throwable releaseSnapshots(@Nullable Throwable failure) {
        return Misc.freeObjListAndKeepObjectsBestEffort(failure, snapshots);
    }

    /**
     * Ends the hold of the consumer that closed the execution's cursor or frames, or whose open of them failed: the
     * execution lets go of the consumer's context, and the pool of a prepared plan takes it back. Returns
     * {@code cleanup} with the failure of a discard folded in.
     */
    @Nullable Throwable returnToPlan(boolean isFailed, @Nullable Throwable cleanup) {
        context.clear();
        return pool != null ? pool.release(this, isFailed, cleanup) : cleanup;
    }

    void setPool(BatchExecutionPool<BatchExecution> pool) {
        this.pool = pool;
    }

    void setWalTargets(ObjList<WaitWalFunction.Target> targets) {
        walTargets = targets;
    }

    /**
     * Gives the scans of the tables that several scans of the execution read, or that a scan reads under a snapshot,
     * one snapshot per table.
     */
    void shareTableSnapshots(ObjList<AbstractPartitionFrameCursorFactory> scans) {
        if (scans.size() > 1 || scans.size() == 1 && scans.getQuick(0).isSnapshotRequired()) {
            final IntObjHashMap<AbstractPartitionFrameCursorFactory.Snapshot> byTable = new IntObjHashMap<>();
            for (int i = 0; i < scans.size(); i++) {
                final int id = scans.getQuick(i).getTableToken().getTableId();
                final int index = byTable.keyIndex(id);
                if (index >= 0 && !scans.getQuick(i).isSnapshotRequired()) {
                    byTable.putAt(index, id, null);
                } else if (index >= 0 || byTable.valueAt(index) == null) {
                    final AbstractPartitionFrameCursorFactory.Snapshot snapshot = scans.getQuick(i).getTableToken().isLiveView()
                            ? new LiveViewRouting.Snapshot() : new AbstractPartitionFrameCursorFactory.Snapshot();
                    if (snapshots == null) {
                        snapshots = new ObjList<>();
                    }
                    snapshots.add(snapshot);
                    byTable.putAt(index, id, snapshot);
                }
            }
            for (int i = 0; i < scans.size(); i++) {
                final AbstractPartitionFrameCursorFactory scan = scans.getQuick(i);
                final AbstractPartitionFrameCursorFactory.Snapshot snapshot = byTable.get(scan.getTableToken().getTableId());
                if (snapshot != null) {
                    scan.setSnapshot(snapshot);
                }
            }
        }
    }

    /**
     * A consumer holds the execution while its cursor or its frames are open; the pool of a prepared plan hands out
     * only idle executions.
     */
    private void checkIdle() {
        if (cursor != null && cursor.executionContext != null || frames.isOpen) {
            throw new IllegalStateException("query cursor is already open");
        }
    }

    /**
     * The last step of the open: the output's, see {@link ResultBatch.Output#open}.
     */
    private void finishOpen(BatchOpen open) throws SqlException {
        output.open(open.getExecutionContext());
    }

    /**
     * Opens the execution under {@code view}: a new view for each cursor, the same one when its cursor rewinds. An open
     * that meets a wait returns the cursor with the open pending, which the consumer resumes, see
     * {@link RowView#pollResult}.
     */
    private RecordCursor open(SqlExecutionContext executionContext, RowView view) throws SqlException {
        cursor = view;
        reportedFailure.clear();
        try {
            if (walTargets != null) {
                for (int i = 0; i < walTargets.size(); i++) {
                    walTargets.getQuick(i).reset();
                }
            }
            final BatchOpen open = new BatchOpen(executionContext, segments);
            // only the waiting steps of the open suspend, under the open; the rest of it waits in place
            final TaskWait.Sink caller = TaskWait.enter(null);
            try {
                pipeline.beginOpen(open);
                open.then(this::finishOpen);
            } catch (Throwable th) {
                Misc.free(open, th);
                throw th;
            } finally {
                TaskWait.enter(caller);
            }
            pendingOpen = open.isPending() ? open : null;
            view.of(executionContext);
            return view;
        } catch (Throwable th) {
            release(th);
            throw th;
        }
    }

    private @Nullable Throwable release(@Nullable Throwable failure) {
        final BatchOpen open = pendingOpen;
        pendingOpen = null;
        final Throwable primary = output.release(Misc.freeBestEffort(failure, open));
        cursor.endBatch();
        segments.clear();
        return releaseSnapshots(pipeline.release(primary));
    }

    private @Nullable Throwable releaseFrameScan(@Nullable Throwable failure) {
        assert frameScan != null;
        try {
            frameScan.release();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        return releaseSnapshots(failure);
    }

    /**
     * The page frames of the execution's frame scan, which a reader takes in place of the execution's cursor. The
     * execution belongs to the reader until it closes them: the close releases the scan and returns the execution as a
     * cursor's close does.
     */
    public final class Frames implements QuietCloseable {
        private boolean isOpen;

        @Override
        public void close() {
            if (isOpen) {
                isOpen = false;
                CairoException.rethrowCleanupFailure(returnToPlan(false, releaseFrameScan(null)));
            }
        }

        /**
         * The frames in scan order, valid until {@link #close()}.
         */
        public PageFrameCursor getPageFrameCursor() {
            assert frameScan != null;
            return frameScan.getPageFrameCursor();
        }
    }

    private final class RowView implements NoRandomAccessRecordCursor, Consumer<BatchView>, ResultBatch.Source {
        private BatchView batch;
        private SqlExecutionCircuitBreaker circuitBreaker;
        private SqlExecutionContext executionContext;
        // the consumer's last poll of batches left with a wait on this execution
        private boolean isConsumerWaiting;
        // the last row of the current batch, which the cursor reads without a pull; -1 when the next row needs one: no
        // batch, the end of the rows or a failure
        private int lastRow = -1;
        private int row;

        @Override
        public void accept(BatchView batch) {
            this.batch = batch;
            output.of(batch);
            row = -1;
            lastRow = batch.getRowCount() - 1;
        }

        @Override
        public void close() {
            if (executionContext != null) {
                executionContext = null;
                output.clearSymbolTables();
                Throwable cleanup;
                try {
                    cleanup = release(null);
                } catch (Throwable th) {
                    cleanup = th;
                }
                CairoException.rethrowCleanupFailure(returnToPlan(reportedFailure.hasError(), cleanup));
            }
        }

        @Override
        public TableScan getProjectionScan() {
            resumeOpenInPlace();
            return pipeline.getFrameScan();
        }

        @Override
        public Record getRecord() {
            checkOpen();
            if (!output.hasRowFacade() && batch != null && row >= 0) {
                return output.at(row);
            }
            return output.getRecord();
        }

        @Override
        public ResultBatch.Output getResultOutput() {
            return output;
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            resumeOpenInPlace();
            return output.getSymbolTable(columnIndex);
        }

        /**
         * A row of the current batch needs no pull, so the cursor reads it without looking for an open to resume, a
         * failure to report or a task-wait sink, see {@link #pull()}.
         */
        @Override
        public boolean hasNext() {
            if (row < lastRow || pull()) {
                row++;
                if (output.hasRowFacade()) {
                    output.at(row);
                }
                return true;
            }
            return false;
        }

        @Override
        public boolean isOpenPending() {
            return pendingOpen != null;
        }

        @Override
        public boolean isUsingIndex() {
            resumeOpenInPlace();
            for (int i = 0, n = segments.size(); i < n; i++) {
                if (segments.getQuick(i).isUsingIndex()) {
                    return true;
                }
            }
            return false;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            resumeOpenInPlace();
            return output.newSymbolTable(columnIndex);
        }

        @Override
        public ResultBatch.Status pollResult(ResultBatch sink, @Nullable TaskWait.Sink waitSink) {
            return poll(sink, waitSink, true);
        }

        @Override
        public long preComputedStateSize() {
            return 0;
        }

        /**
         * A consumer that parks on its own wait on the execution waits for these producers: blocking them would leave
         * the wait to the periodic control check, so the block applies only to a consumer that has rows to send.
         */
        @Override
        public void setDeliveryBlocked(boolean blocked) {
            if (executionContext != null && (!blocked || !isConsumerWaiting)) {
                setSegmentsPaused(blocked, false);
            }
        }

        @Override
        public void setDeliveryPaused(boolean paused) {
            if (executionContext != null) {
                setSegmentsPaused(paused, !paused);
            }
        }

        @Override
        public ResultBatch.Status settleOpen(ResultBatch sink, @Nullable TaskWait.Sink waitSink) {
            return poll(sink, waitSink, false);
        }

        @Override
        public long size() {
            checkOpen();
            resumeOpenInPlace();
            return pipeline.reportedSize();
        }

        /**
         * Executes the query again: no operator rereads its input, so a second pass is a second execution, over a new
         * snapshot of the tables.
         */
        @Override
        public void toTop() {
            checkOpen();
            try {
                CairoException.rethrowCleanupFailure(release(null));
                open(executionContext, this);
            } catch (Throwable th) {
                throw fail(th);
            }
        }

        private static CairoException openFailure(SqlException e) {
            return CairoException.nonCritical().position(e.getPosition()).put(e.getFlyweightMessage());
        }

        /**
         * {@code rows}: the rows the consumer still reads, one for a cursor that reads row by row and may stop at any
         * row, all of them for a consumer of whole batches.
         */
        private boolean advanceResult(Consumer<BatchView> sink, long rows) {
            if (pipeline.advance(sink, rows)) {
                return true;
            }
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            return false;
        }

        private void checkOpen() {
            if (executionContext == null) {
                throw new IllegalStateException("query cursor is closed");
            }
        }

        private void endBatch() {
            batch = null;
            lastRow = -1;
        }

        private BatchExecution execution() {
            return BatchExecution.this;
        }

        /**
         * Records {@code th}, a failure of the open execution, which every later pull reports again, and returns it as
         * the consumer receives it, a SqlException as a CairoException; throws an Error after recording it.
         */
        private RuntimeException fail(Throwable th) {
            lastRow = -1;
            final Throwable failure = th instanceof SqlException e ? openFailure(e) : th;
            reportedFailure.setError(failure);
            if (failure instanceof Error error) {
                throw error;
            }
            return (RuntimeException) failure;
        }

        /**
         * Resumes a pending open first, outside {@code waitSink}, so that only the open's waiting steps pass their
         * waits to the consumer, then, {@code isAdvancing}, advances the execution under it.
         */
        private ResultBatch.Status poll(ResultBatch sink, @Nullable TaskWait.Sink waitSink, boolean isAdvancing) {
            checkOpen();
            isConsumerWaiting = false;
            if (reportedFailure.hasError()) {
                return sink.failed(reportedFailure.buildException());
            }
            try {
                resumeOpen(waitSink);
                if (!isAdvancing) {
                    return ResultBatch.Status.READY;
                }
                final boolean hasBatch;
                if (waitSink == null) {
                    hasBatch = advanceResult(sink, Long.MAX_VALUE);
                } else {
                    final TaskWait.Sink previous = TaskWait.enter(waitSink);
                    try {
                        hasBatch = advanceResult(sink, Long.MAX_VALUE);
                    } finally {
                        TaskWait.enter(previous);
                    }
                }
                return hasBatch ? ResultBatch.Status.READY : ResultBatch.Status.END;
            } catch (QueryPendingException e) {
                isConsumerWaiting = true;
                return ResultBatch.Status.PENDING;
            } catch (Throwable th) {
                return sink.failed(fail(th));
            }
        }

        /**
         * Pulls batches until one has a row the cursor has not read, and tells whether one has. Resumes a pending open
         * under the thread's task-wait sink, which a wait of the open passes to, and waits in place without one. A
         * waiting step of an open runs again from its start after a wait, so a reader inside another open reads in
         * place.
         */
        private boolean pull() {
            checkOpen();
            if (reportedFailure.hasError()) {
                reportedFailure.throwError();
            }
            final TaskWait.Sink outer = TaskWait.current();
            if (!(outer instanceof BatchOpen)) {
                return pull(outer);
            }
            TaskWait.enter(null);
            try {
                return pull(null);
            } finally {
                TaskWait.enter(outer);
            }
        }

        private boolean pull(@Nullable TaskWait.Sink sink) {
            try {
                resumeOpen(sink);
                while (row >= lastRow) {
                    if (!advanceResult(this, 1)) {
                        endBatch();
                        return false;
                    }
                }
                return true;
            } catch (QueryPendingException e) {
                throw e;
            } catch (Throwable th) {
                throw fail(th);
            }
        }

        /**
         * Resumes the pending open of the execution, see {@link BatchOpen#resume}.
         */
        private void resumeOpen(@Nullable TaskWait.Sink waitSink) throws SqlException {
            final BatchOpen open = pendingOpen;
            if (open != null) {
                try {
                    open.resume(waitSink);
                } finally {
                    if (!open.isPending()) {
                        pendingOpen = null;
                    }
                }
            }
        }

        /**
         * Completes a pending open in place, for a reader of the cursor that cannot park on its waits.
         */
        private void resumeOpenInPlace() {
            try {
                resumeOpen(null);
            } catch (Throwable th) {
                throw fail(th);
            }
        }

        private void setSegmentsPaused(boolean paused, boolean renewTimeout) {
            for (int i = 0, n = segments.size(); i < n; i++) {
                segments.getQuick(paused ? n - 1 - i : i).setDeliveryPaused(paused, renewTimeout);
            }
        }

        void of(SqlExecutionContext executionContext) {
            this.executionContext = executionContext;
            circuitBreaker = executionContext.getCircuitBreaker();
            endBatch();
        }
    }
}
